//! Real OS hardware audio output sink powered by `cpal` (CoreAudio / ALSA / WASAPI).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};

use crate::error::AudioError;
use crate::format::{PcmAdapter, PcmSpec, SpscRingBuffer};
use crate::sink::{AudioSink, SinkStream};

/// OS audio output sink backed by `cpal` (CoreAudio on macOS, ALSA on Linux, WASAPI on Windows).
#[derive(Debug, Clone, Default)]
pub struct CpalSink {
    device_name: Option<String>,
}

impl CpalSink {
    /// Open the system default audio output device.
    pub fn default_device() -> Self {
        Self { device_name: None }
    }

    /// Open a named audio output device (substring match).
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            device_name: Some(name.into()),
        }
    }
}

/// Tracks the hardware playout horizon and peak hardware delay reported by `cpal` callbacks.
struct CallbackClock {
    callback_end_ns: AtomicU64,
    hw_delay_ns: AtomicU64,
}

impl CallbackClock {
    fn new() -> Self {
        Self {
            callback_end_ns: AtomicU64::new(0),
            hw_delay_ns: AtomicU64::new(0),
        }
    }

    fn has_callback(&self) -> bool {
        self.callback_end_ns.load(Ordering::Acquire) != 0
    }

    /// Record a callback firing at `cb_now` (elapsed since stream open) with OS-reported
    /// `device_delay` and `frames` pulled from the ring buffer.
    ///
    /// Uses monotonic `fetch_max` so split SRC remainder callbacks (e.g. CoreAudio 48 kHz on a
    /// 44.1 kHz device) cannot move the playout horizon or hardware delay backwards.
    fn record_callback(
        &self,
        cb_now: Duration,
        device_delay: Duration,
        frames: usize,
        sample_rate: u32,
    ) {
        let buffer = Duration::from_secs_f64(frames as f64 / f64::from(sample_rate.max(1)));
        let total_hw = device_delay + buffer;
        let end_ns = (cb_now + total_hw).as_nanos().min(u128::from(u64::MAX)) as u64;
        self.callback_end_ns.fetch_max(end_ns, Ordering::AcqRel);
        let hw_ns = total_hw.as_nanos().min(u128::from(u64::MAX)) as u64;
        self.hw_delay_ns.fetch_max(hw_ns, Ordering::AcqRel);
    }

    fn output_delay_at(&self, now: Duration, queued_frames: usize, sample_rate: u32) -> Duration {
        let device_tail = Duration::from_nanos(self.callback_end_ns.load(Ordering::Acquire));
        device_tail.saturating_sub(now)
            + Duration::from_secs_f64(queued_frames as f64 / f64::from(sample_rate.max(1)))
    }

    fn hardware_delay(&self) -> Duration {
        Duration::from_nanos(self.hw_delay_ns.load(Ordering::Acquire))
    }
}

/// Target ~22 ms power-of-2 ALSA buffer size clamped to the driver's supported range.
///
/// `cpal`'s ALSA `BufferSize::Default` requests a 100 ms ring, which stacks on PipeWire/DSP
/// latency (~150 ms total). Used on Linux; kept unconditionally compiled for unit testing.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn linux_alsa_buffer_frames(sample_rate: u32, min: u32, max: u32) -> u32 {
    let target = (sample_rate / 48).max(256).next_power_of_two();
    target.clamp(min, max.max(min))
}

/// ~600 ms channel-aligned SPSC ring capacity so Songcast followers can buffer 250–500 ms
/// latency plus Wi-Fi bursts without blocking the worker thread.
fn ring_capacity_samples(out_rate: u32, out_channels: u16) -> usize {
    ((out_rate as usize * 3) / 5 * usize::from(out_channels)).max(4096)
}

/// Compute `(deadline, tail)` offsets for [`SinkStream::drain`] from the current `output_delay`.
fn drain_window(delay: Duration) -> (Duration, Duration) {
    let deadline = (delay + Duration::from_millis(250)).min(Duration::from_secs(2));
    let tail = delay.min(deadline);
    (deadline, tail)
}

fn negotiate_cpal_config(
    device: &cpal::Device,
    spec: PcmSpec,
) -> Result<(cpal::StreamConfig, cpal::SampleFormat), AudioError> {
    if let Ok(ranges) = device.supported_output_configs() {
        // Lexicographic priority:
        // 1. Prefer channel counts >= requested (avoid downmixing stereo to mono)
        // 2. Closest channel count to requested
        // 3. Closest sample rate to requested
        // 4. Highest precision sample format: F32 < I32 < I16 < U16
        type Score = (u8, u16, u32, u8);
        let mut best: Option<(Score, cpal::StreamConfig, cpal::SampleFormat)> = None;
        for range in ranges {
            let fmt = range.sample_format();
            let fmt_rank = match fmt {
                cpal::SampleFormat::F32 => 0,
                cpal::SampleFormat::I32 => 1,
                cpal::SampleFormat::I16 => 2,
                cpal::SampleFormat::U16 => 3,
                _ => continue,
            };
            let min_r = range.min_sample_rate().0;
            let max_r = range.max_sample_rate().0;
            let rate = spec.sample_rate.clamp(min_r, max_r);
            let ch = range.channels();
            let downmix_pen = u8::from(ch < spec.channels);
            let ch_diff = ch.abs_diff(spec.channels);
            let rate_diff = rate.abs_diff(spec.sample_rate);
            let score: Score = (downmix_pen, ch_diff, rate_diff, fmt_rank);
            #[cfg_attr(not(target_os = "linux"), allow(unused_mut))]
            let mut cfg: cpal::StreamConfig = range.with_sample_rate(cpal::SampleRate(rate)).into();
            #[cfg(target_os = "linux")]
            if let cpal::SupportedBufferSize::Range { min, max } = *range.buffer_size() {
                // build_stream falls back to Default if the driver rejects the fixed size.
                cfg.buffer_size = cpal::BufferSize::Fixed(linux_alsa_buffer_frames(rate, min, max));
            }
            if best.as_ref().is_none_or(|(b, _, _)| score < *b) {
                best = Some((score, cfg, fmt));
            }
        }
        if let Some((_, cfg, fmt)) = best {
            return Ok((cfg, fmt));
        }
    }

    let default = device
        .default_output_config()
        .map_err(|e| AudioError::Sink(e.to_string()))?;
    let fmt = default.sample_format();
    Ok((default.into(), fmt))
}

impl AudioSink for CpalSink {
    fn name(&self) -> &str {
        self.device_name.as_deref().unwrap_or("cpal:default")
    }

    fn open(&self, spec: PcmSpec) -> Result<Box<dyn SinkStream>, AudioError> {
        let host = cpal::default_host();
        let device = match &self.device_name {
            Some(wanted) => host
                .output_devices()
                .map_err(|e| AudioError::Sink(e.to_string()))?
                .find(|d| d.name().map(|n| n.contains(wanted)).unwrap_or(false))
                .ok_or_else(|| AudioError::Sink(format!("audio device not found: {wanted}")))?,
            None => host
                .default_output_device()
                .ok_or_else(|| AudioError::Sink("no default audio output device".into()))?,
        };

        let (config, sample_format) = negotiate_cpal_config(&device, spec)?;
        let out_rate = config.sample_rate.0;
        let out_channels = config.channels;

        let min_samples = ring_capacity_samples(out_rate, out_channels);
        let ring = Arc::new(SpscRingBuffer::new(min_samples, out_channels));
        let failed = Arc::new(AtomicBool::new(false));
        let epoch = Instant::now();
        let clock = Arc::new(CallbackClock::new());

        let build_for_config = |cfg: &cpal::StreamConfig| {
            let cb_ring = Arc::clone(&ring);
            let err_flag = Arc::clone(&failed);
            let err_fn = move |_err| {
                err_flag.store(true, Ordering::Release);
            };

            // Zero-allocation RT callback chunking (fixed stack buffer, channel-aligned).
            let ch = usize::from(out_channels.max(1));
            let stack_step = if ch <= 512 { (512 / ch) * ch } else { ch };

            let cb_clock = Arc::clone(&clock);
            let note_callback =
                move |cb_now: Duration, samples: usize, info: &cpal::OutputCallbackInfo| {
                    let ts = info.timestamp();
                    let device_delay = ts.playback.duration_since(&ts.callback).unwrap_or_default();
                    cb_clock.record_callback(cb_now, device_delay, samples / ch, out_rate);
                };
            match sample_format {
                cpal::SampleFormat::F32 => device.build_output_stream(
                    cfg,
                    move |out: &mut [f32], info| {
                        let cb_now = epoch.elapsed();
                        cb_ring.pop_into(out);
                        note_callback(cb_now, out.len(), info);
                        for s in out.iter_mut() {
                            if !s.is_finite() {
                                *s = 0.0;
                            }
                        }
                    },
                    err_fn,
                    None,
                ),
                cpal::SampleFormat::I16 => {
                    // Pre-allocated fallback only if an exotic device has >512 channels.
                    let mut scratch = if ch > 512 {
                        vec![0.0f32; ch]
                    } else {
                        Vec::new()
                    };
                    device.build_output_stream(
                        cfg,
                        move |out: &mut [i16], info| {
                            let cb_now = epoch.elapsed();
                            let mut stack_buf = [0.0f32; 512];
                            let buf: &mut [f32] = if ch <= 512 {
                                &mut stack_buf[..stack_step]
                            } else {
                                &mut scratch[..ch]
                            };
                            for chunk in out.chunks_mut(buf.len()) {
                                let len = chunk.len();
                                cb_ring.pop_into(&mut buf[..len]);
                                for (dst, &s) in chunk.iter_mut().zip(&buf[..len]) {
                                    let clean = if s.is_finite() {
                                        s.clamp(-1.0, 1.0)
                                    } else {
                                        0.0
                                    };
                                    *dst = (clean * 32_767.0) as i16;
                                }
                            }
                            note_callback(cb_now, out.len(), info);
                        },
                        err_fn,
                        None,
                    )
                }
                cpal::SampleFormat::I32 => {
                    let mut scratch = if ch > 512 {
                        vec![0.0f32; ch]
                    } else {
                        Vec::new()
                    };
                    device.build_output_stream(
                        cfg,
                        move |out: &mut [i32], info| {
                            let cb_now = epoch.elapsed();
                            let mut stack_buf = [0.0f32; 512];
                            let buf: &mut [f32] = if ch <= 512 {
                                &mut stack_buf[..stack_step]
                            } else {
                                &mut scratch[..ch]
                            };
                            for chunk in out.chunks_mut(buf.len()) {
                                let len = chunk.len();
                                cb_ring.pop_into(&mut buf[..len]);
                                for (dst, &s) in chunk.iter_mut().zip(&buf[..len]) {
                                    let clean = if s.is_finite() {
                                        s.clamp(-1.0, 1.0)
                                    } else {
                                        0.0
                                    };
                                    *dst = (clean * 2_147_483_647.0) as i32;
                                }
                            }
                            note_callback(cb_now, out.len(), info);
                        },
                        err_fn,
                        None,
                    )
                }
                cpal::SampleFormat::U16 => {
                    let mut scratch = if ch > 512 {
                        vec![0.0f32; ch]
                    } else {
                        Vec::new()
                    };
                    device.build_output_stream(
                        cfg,
                        move |out: &mut [u16], info| {
                            let cb_now = epoch.elapsed();
                            let mut stack_buf = [0.0f32; 512];
                            let buf: &mut [f32] = if ch <= 512 {
                                &mut stack_buf[..stack_step]
                            } else {
                                &mut scratch[..ch]
                            };
                            for chunk in out.chunks_mut(buf.len()) {
                                let len = chunk.len();
                                cb_ring.pop_into(&mut buf[..len]);
                                for (dst, &s) in chunk.iter_mut().zip(&buf[..len]) {
                                    let clean = if s.is_finite() {
                                        s.clamp(-1.0, 1.0)
                                    } else {
                                        0.0
                                    };
                                    *dst = ((clean * 0.5 + 0.5) * 65_535.0) as u16;
                                }
                            }
                            note_callback(cb_now, out.len(), info);
                        },
                        err_fn,
                        None,
                    )
                }
                other => {
                    return Err(AudioError::Sink(format!(
                        "unsupported cpal output sample format: {other:?}"
                    )));
                }
            }
            .map_err(|e| AudioError::Sink(e.to_string()))
        };

        let stream = match build_for_config(&config) {
            Ok(s) => s,
            Err(_) if !matches!(config.buffer_size, cpal::BufferSize::Default) => {
                let mut fallback = config.clone();
                fallback.buffer_size = cpal::BufferSize::Default;
                build_for_config(&fallback)?
            }
            Err(err) => return Err(err),
        };

        stream.play().map_err(|e| AudioError::Sink(e.to_string()))?;

        // The first callback establishes device latency (typically 20-45 ms on CoreAudio/PipeWire).
        // Without it a receiver can double-count a hardware period on startup. Don't hang open()
        // if a suspended device wakes slowly; FollowerOutput also tracks hardware_delay() live.
        let startup = Instant::now();
        while !clock.has_callback()
            && startup.elapsed() < Duration::from_millis(150)
            && !failed.load(Ordering::Acquire)
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(Box::new(CpalStream {
            spec,
            _stream: stream,
            epoch,
            clock,
            out_rate,
            out_channels,
            ring,
            failed,
            adapter: PcmAdapter::new(spec, out_rate, out_channels),
            adapted_buf: Vec::new(),
        }))
    }
}

struct CpalStream {
    spec: PcmSpec,
    _stream: cpal::Stream,
    epoch: Instant,
    clock: Arc<CallbackClock>,
    out_rate: u32,
    out_channels: u16,
    ring: Arc<SpscRingBuffer>,
    failed: Arc<AtomicBool>,
    adapter: PcmAdapter,
    adapted_buf: Vec<f32>,
}

impl SinkStream for CpalStream {
    fn spec(&self) -> PcmSpec {
        self.spec
    }

    fn output_delay(&self) -> Duration {
        let frames = self.ring.len() / usize::from(self.out_channels);
        self.clock
            .output_delay_at(self.epoch.elapsed(), frames, self.out_rate)
    }

    fn hardware_delay(&self) -> Duration {
        self.clock.hardware_delay()
    }

    fn write(&mut self, samples: &[f32]) -> Result<(), AudioError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(AudioError::Sink("audio output device error".into()));
        }

        let to_write = if self.adapter.is_passthrough() {
            let ch = usize::from(self.spec.channels.max(1));
            &samples[..(samples.len() / ch) * ch]
        } else {
            self.adapter.process(samples, &mut self.adapted_buf);
            &self.adapted_buf
        };

        let mut offset = 0;
        let mut last_progress = Instant::now();
        while offset < to_write.len() {
            if self.failed.load(Ordering::Acquire) {
                return Err(AudioError::Sink("audio output device disconnected".into()));
            }
            let written = self.ring.push(&to_write[offset..]);
            if written > 0 {
                offset += written;
                last_progress = Instant::now();
            } else {
                if last_progress.elapsed() > Duration::from_secs(2) {
                    return Err(AudioError::Sink("audio output device stalled".into()));
                }
                std::thread::sleep(Duration::from_millis(4));
            }
        }
        Ok(())
    }

    fn flush(&mut self) {
        self.ring.clear();
        self.adapter.reset();
    }

    fn drain(&mut self) {
        let now = Instant::now();
        let (deadline_offset, tail_offset) = drain_window(self.output_delay());
        let deadline = now + deadline_offset;
        let tail = now + tail_offset;
        while !self.ring.is_empty()
            && !self.failed.load(Ordering::Acquire)
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        // Empty ring means handed to CPAL, not yet played.
        if !self.failed.load(Ordering::Acquire) {
            std::thread::sleep(tail.saturating_duration_since(Instant::now()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn callback_clock_tracks_hardware_and_ring_delay_until_horizon_expires() {
        let clock = CallbackClock::new();
        assert!(!clock.has_callback());
        assert_eq!(clock.hardware_delay(), Duration::ZERO);
        assert_eq!(
            clock.output_delay_at(Duration::from_millis(10), 480, 48_000),
            Duration::from_millis(10)
        );

        // Callback fires at t=20ms with 12ms OS latency + 512 frames (~10.67ms) at 48 kHz.
        clock.record_callback(
            Duration::from_millis(20),
            Duration::from_millis(12),
            512,
            48_000,
        );
        assert!(clock.has_callback());
        let hw_ms = clock.hardware_delay().as_secs_f64() * 1000.0;
        assert!((hw_ms - 22.6667).abs() < 0.05, "hw_ms={hw_ms}");

        // 5 ms later with 2400 frames (50 ms) queued in the ring -> ~67.67 ms total delay.
        let delay_ms = clock
            .output_delay_at(Duration::from_millis(25), 2400, 48_000)
            .as_secs_f64()
            * 1000.0;
        assert!((delay_ms - 67.6667).abs() < 0.05, "delay_ms={delay_ms}");

        // Once wall clock passes the callback horizon, device tail saturates at zero.
        let expired = clock.output_delay_at(Duration::from_millis(100), 480, 48_000);
        assert_eq!(expired, Duration::from_millis(10));
    }

    #[test]
    fn callback_clock_ignores_split_remainder_callback_regressions() {
        let clock = CallbackClock::new();
        // Simulates macOS CoreAudio 48 kHz on a 44.1 kHz hardware clock:
        // 512-frame callback with 10.67 ms device latency followed immediately by a 45-frame
        // remainder callback with 1 ms device latency.
        clock.record_callback(
            Duration::from_millis(50),
            Duration::from_micros(10_667),
            512,
            48_000,
        );
        let before_delay = clock.output_delay_at(Duration::from_micros(50_200), 0, 48_000);
        let before_hw = clock.hardware_delay();

        clock.record_callback(
            Duration::from_micros(50_100),
            Duration::from_millis(1),
            45,
            48_000,
        );
        let after_delay = clock.output_delay_at(Duration::from_micros(50_200), 0, 48_000);
        let after_hw = clock.hardware_delay();

        assert_eq!(
            after_delay, before_delay,
            "remainder callback regressed playout horizon"
        );
        assert_eq!(
            after_hw, before_hw,
            "remainder callback shrank hardware_delay"
        );
    }

    #[test]
    fn linux_alsa_buffer_frames_targets_22ms_power_of_two_within_driver_bounds() {
        assert_eq!(linux_alsa_buffer_frames(44_100, 64, 16_384), 1024);
        assert_eq!(linux_alsa_buffer_frames(48_000, 64, 16_384), 1024);
        assert_eq!(linux_alsa_buffer_frames(96_000, 64, 16_384), 2048);
        assert_eq!(linux_alsa_buffer_frames(192_000, 64, 16_384), 4096);
        // Low sample rates floor at 256 frames before driver clamping.
        assert_eq!(linux_alsa_buffer_frames(8_000, 64, 16_384), 256);
        // Driver min/max constraints always win.
        assert_eq!(linux_alsa_buffer_frames(48_000, 2048, 8192), 2048);
        assert_eq!(linux_alsa_buffer_frames(48_000, 128, 512), 512);
    }

    #[test]
    fn ring_capacity_and_drain_window_cover_songcast_buffers() {
        // 48 kHz stereo -> 600 ms = 28_800 frames = 57_600 samples.
        assert_eq!(ring_capacity_samples(48_000, 2), 57_600);
        assert_eq!(ring_capacity_samples(44_100, 2), 52_920);
        // Low rate/channel floor.
        assert_eq!(ring_capacity_samples(1_000, 1), 4096);

        let (deadline, tail) = drain_window(Duration::from_millis(450));
        assert_eq!(tail, Duration::from_millis(450));
        assert_eq!(deadline, Duration::from_millis(700));

        // Pathological delay is bounded at 2 s.
        let (capped_deadline, capped_tail) = drain_window(Duration::from_secs(5));
        assert_eq!(capped_deadline, Duration::from_secs(2));
        assert_eq!(capped_tail, Duration::from_secs(2));
    }

    #[test]
    fn cpal_sink_constructors_report_expected_names() {
        assert_eq!(CpalSink::default_device().name(), "cpal:default");
        assert_eq!(CpalSink::default().name(), "cpal:default");
        assert_eq!(CpalSink::named("DAC").name(), "DAC");
    }
}
