//! Songcast follower PCM phase correction at the device queue boundary.

use super::MAX_SONGCAST_PREBUFFER;
use openhome_audio::{AudioError, GainRamp, PcmAdapter, PcmSpec, SinkStream, pcm_be_into_f32};
use openhome_songcast::{OhmAudio, clock::media_latency_duration};
use std::time::{Duration, Instant};

// The sender clock estimate alone cannot see drift between the two audio devices.
// Pull the DAC queue toward the packet deadline over ~10 seconds (1 ms => 100 ppm).
// Use the phase controller rather than rate feedback for expired deadlines.
fn follower_rate_ppm(skew: f64, queued: Duration, lead: Duration) -> f64 {
    if queued.is_zero() || lead.is_zero() {
        return skew;
    }
    skew + (queued.as_secs_f64() - lead.as_secs_f64()) * 100_000.0
}

// ohPipeline PhaseAdjuster drops excess PCM and inserts at most 2 ms of
// silence per adjustment. Re-arm on persistent phase steps during playback:
// pulling the oscillator alone takes eight minutes to undo a 240 ms stall.
#[derive(Default)]
struct FollowerPhase {
    started: bool,
    evidence: i8,
    fade_remaining: usize,
}

impl FollowerPhase {
    /// Compare first-sample presentation times, not saturated time-until-deadline:
    /// an empty device can still be hundreds of milliseconds late.
    fn adjust(
        &mut self,
        present: Instant,
        deadline: Instant,
        frames: usize,
        rate: u32,
    ) -> (usize, usize) {
        let late = present >= deadline;
        let error = present.max(deadline) - present.min(deadline);
        let direction = if late { 1 } else { -1 };
        if self.started {
            // Four consecutive out-of-band packets reject isolated jitter. Once
            // correcting, finish the step instead of leaving a threshold-sized bias.
            if self.evidence.signum() != direction {
                self.evidence = 0;
            }
            let threshold_ms = if self.evidence.abs() == 4 { 2 } else { 10 };
            if error < Duration::from_millis(threshold_ms) {
                self.evidence = 0;
                return (0, 0);
            }
            self.evidence = (self.evidence + direction).clamp(-4, 4);
            if self.evidence.abs() < 4 {
                return (0, 0);
            }
        }
        let pad_limit = if self.started {
            Duration::from_millis(2)
        } else {
            MAX_SONGCAST_PREBUFFER
        };
        self.started = true;
        let to_frames = |d: Duration| (d.as_secs_f64() * f64::from(rate)).round() as usize;
        if late {
            let trim = frames.min(to_frames(error));
            if trim > 0 {
                self.evidence = 4;
                self.fade_remaining = (rate / 500).max(1) as usize;
            }
            (trim, 0)
        } else {
            (0, to_frames(error.min(pad_limit)))
        }
    }

    fn fade_after_trim(&mut self, pcm: &mut [f32], spec: PcmSpec) {
        let length = (spec.sample_rate / 500).max(1) as usize;
        for frame in pcm
            .chunks_exact_mut(usize::from(spec.channels))
            .take(self.fade_remaining)
        {
            self.fade_remaining -= 1;
            let gain = 1.0 - self.fade_remaining as f32 / length as f32;
            for sample in frame {
                *sample *= gain;
            }
        }
    }
}

#[derive(Default)]
pub(super) struct FollowerOutput {
    phase: FollowerPhase,
    adapter: Option<PcmAdapter>,
    scratch: Vec<f32>,
    device_floor: Duration,
}

impl FollowerOutput {
    pub(super) fn new(device_floor: Duration) -> Self {
        Self {
            device_floor,
            ..Default::default()
        }
    }

    pub(super) fn reset(&mut self) {
        self.phase = FollowerPhase::default();
        if let Some(adapter) = self.adapter.as_mut() {
            adapter.reset();
        }
    }

    pub(super) fn write(
        &mut self,
        sink: &mut dyn SinkStream,
        frame: &OhmAudio,
        deadline: Instant,
        skew_ppm: f64,
        pcm_scratch: &mut Vec<f32>,
        gain_ramp: &mut GainRamp,
    ) -> Result<(), AudioError> {
        let spec = sink.spec();
        let channels = usize::from(spec.channels);
        // An empty device may already take longer than the advertised pipeline,
        // or its first callback may fire after open() on a suspended sink.
        // Target best-effort playout in that case instead of discarding packets forever.
        self.device_floor = self.device_floor.max(sink.hardware_delay());
        let rate_for_latency = if frame.sample_rate > 0 {
            frame.sample_rate
        } else {
            spec.sample_rate
        };
        let latency = media_latency_duration(frame.media_latency, rate_for_latency);
        let deadline = deadline + self.device_floor.saturating_sub(latency);
        let queued = sink.output_delay();
        let now = Instant::now();
        let rate_ppm = follower_rate_ppm(skew_ppm, queued, deadline.saturating_duration_since(now));
        pcm_be_into_f32(&frame.audio, frame.bit_depth, pcm_scratch);
        let (trim, pad) = self.phase.adjust(
            now + queued,
            deadline,
            pcm_scratch.len() / channels,
            spec.sample_rate,
        );
        if trim > 0
            && let Some(adapter) = self.adapter.as_mut()
        {
            adapter.reset();
        }
        let pcm = &mut pcm_scratch[trim * channels..];
        if pcm.is_empty() {
            return Ok(());
        }
        self.phase.fade_after_trim(pcm, spec);
        if pad > 0 {
            self.scratch.clear();
            self.scratch.resize(pad * channels, 0.0);
            sink.write(&self.scratch)?;
        }
        let out_samples = if rate_ppm.is_finite() && rate_ppm.abs() >= 2.0 {
            let adapter = self
                .adapter
                .get_or_insert_with(|| PcmAdapter::new(spec, spec.sample_rate, spec.channels));
            adapter.set_rate_adjust_ppm(rate_ppm);
            adapter.process(pcm, &mut self.scratch);
            self.scratch.as_mut_slice()
        } else {
            if let Some(adapter) = self.adapter.as_mut() {
                adapter.reset();
            }
            pcm
        };
        gain_ramp.apply(out_samples, spec.channels, spec.sample_rate);
        sink.write(out_samples)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follower_queue_steering_consumes_late_audio_faster() {
        let lead = Duration::from_millis(100);
        let ms = Duration::from_millis(1);
        assert!((follower_rate_ppm(12.0, lead + ms, lead) - 112.0).abs() < 0.001);
        assert!((follower_rate_ppm(12.0, lead - ms, lead) + 88.0).abs() < 0.001);
        assert_eq!(follower_rate_ppm(12.0, lead, Duration::ZERO), 12.0);
        assert_eq!(follower_rate_ppm(12.0, Duration::ZERO, lead), 12.0);
    }

    #[test]
    fn startup_pad_and_jitter_do_not_arm_an_opposite_phase_correction() {
        let mut phase = FollowerPhase::default();
        let now = Instant::now();
        let error = Duration::from_millis(50);
        let deadline = now + error;
        assert_eq!(phase.adjust(now, deadline, 240, 48000), (0, 2400));
        for _ in 0..3 {
            assert_eq!(phase.adjust(now + error, now, 240, 48000), (0, 0));
        }
        for _ in 0..3 {
            assert_eq!(phase.adjust(now, deadline, 240, 48000), (0, 0));
        }
        // Sustained early output: insert at most 2 ms, not another startup pad.
        assert_eq!(phase.adjust(now, deadline, 240, 48000), (0, 96));
        assert_eq!(phase.adjust(deadline, deadline, 240, 48000), (0, 0));
    }

    #[test]
    fn late_join_trims_whole_frames_and_fades_across_packets() {
        let mut phase = FollowerPhase::default();
        let now = Instant::now();
        assert_eq!(
            phase.adjust(now + Duration::from_millis(1), now, 120, 48000),
            (48, 0)
        );
        let spec = PcmSpec::new(48000, 2, 16);
        let mut pcm = [1.0; 128];
        phase.fade_after_trim(&mut pcm, spec);
        assert!(pcm[0] < 0.02 && pcm[0] == pcm[1]);
        let end = pcm[127];
        pcm.fill(1.0);
        phase.fade_after_trim(&mut pcm, spec);
        assert!(pcm[0] > end && pcm[0] < 1.0);
        assert_eq!(pcm[63], 1.0);
    }

    #[test]
    fn steady_follower_recovers_a_quarter_second_stall_without_resync() {
        let mut phase = FollowerPhase::default();
        let origin = Instant::now();
        let mut present = origin;
        let mut deadline = origin;
        for packet in 0..140 {
            if packet == 50 {
                present += Duration::from_millis(240);
            }
            let (trim, pad) = phase.adjust(present, deadline, 240, 48000);
            present += Duration::from_secs_f64((240 + pad - trim) as f64 / 48000.0);
            deadline += Duration::from_millis(5);
        }
        assert!(
            present.max(deadline) - present.min(deadline) < Duration::from_millis(10),
            "phase error {:?}",
            present.max(deadline) - present.min(deadline)
        );
    }

    #[test]
    fn late_waking_high_latency_device_does_not_discard_stream() {
        struct LateWakeSink {
            spec: PcmSpec,
            woke: bool,
            written_samples: usize,
        }
        impl SinkStream for LateWakeSink {
            fn spec(&self) -> PcmSpec {
                self.spec
            }
            fn output_delay(&self) -> Duration {
                if self.woke {
                    Duration::from_millis(150)
                } else {
                    Duration::ZERO
                }
            }
            fn hardware_delay(&self) -> Duration {
                self.output_delay()
            }
            fn write(&mut self, samples: &[f32]) -> Result<(), AudioError> {
                self.written_samples += samples.len();
                Ok(())
            }
        }

        let spec = PcmSpec::new(48_000, 2, 16);
        // open() returned before the first audio callback fired (device_floor = 0).
        let mut sink = LateWakeSink {
            spec,
            woke: false,
            written_samples: 0,
        };
        let mut out = FollowerOutput::new(sink.output_delay());
        let mut scratch = Vec::new();
        let mut gain = GainRamp::new(1.0, 1.0);
        let frame = OhmAudio {
            flags: openhome_songcast::AudioFlags(0),
            samples: 240,
            frame: 0,
            network_timestamp: 0,
            media_latency: openhome_songcast::latency_ms_to_ticks(100, 48_000),
            media_timestamp: 0,
            sample_start: 0,
            samples_total: 0,
            sample_rate: 48_000,
            bit_rate: 1_536_000,
            volume_offset: 0,
            bit_depth: 16,
            channels: 2,
            codec: "PCM".into(),
            audio: vec![0x20; 240 * 4],
        };
        // First packet arrives before callback wakes, then the device wakes at 150 ms.
        let now = Instant::now();
        out.write(
            &mut sink,
            &frame,
            now + Duration::from_millis(95),
            0.0,
            &mut scratch,
            &mut gain,
        )
        .unwrap();
        sink.woke = true;
        sink.written_samples = 0;
        for i in 1..=20u64 {
            let t = Instant::now();
            out.write(
                &mut sink,
                &frame,
                t + Duration::from_millis(95),
                0.0,
                &mut scratch,
                &mut gain,
            )
            .unwrap();
            let _ = i;
        }
        // Without dynamic hardware_delay tracking, FollowerPhase sees 55 ms late on every
        // 5 ms packet and trims all 240 frames to empty after the 4-packet hysteresis window.
        assert!(
            sink.written_samples >= 240 * 2 * 16,
            "expected sustained PCM writes after late wake, only got {} samples",
            sink.written_samples
        );
    }
}
