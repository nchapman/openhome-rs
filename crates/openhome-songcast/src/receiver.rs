//! Async Songcast OHM/OHU receiver (`SongcastReceiver`).
//!
//! Connects to an `ohm://`, `ohu://`, or `ohz://` URI, manages `Join`/`Listen`/`Leave`
//! keepalives, requests missing frames via `OhmMessage::Resend` using [`ReorderBuffer`],
//! estimates synchronized playout times via [`ClockSync`], and streams [`ReceiverEvent`]s
//! to an audio playback engine.

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::clock::{ClockSync, media_latency_duration};
use crate::error::SongcastError;
use crate::ohm::{OhmAudio, OhmMessage, OhmMetatext, OhmTrack};
use crate::reorder::{
    DEFAULT_MAX_BACKLOG_FRAMES, MAX_RESEND_FRAMES_PER_REQ, PushOutcome, ReorderBuffer,
};
use crate::sender::MAX_SLAVES;
use crate::uri::SongcastUri;
use crate::zone::{bind_udp_v4, resolve_zone_on};

const RECEIVER_EVENT_CHANNEL_CAPACITY: usize = 256;

/// Default `Join` retry interval (`ohSongcast`: `kTimerJoinTimeoutMs = 300ms`).
pub const DEFAULT_JOIN_INTERVAL: Duration = Duration::from_millis(300);

/// Default `Listen` keepalive interval (`ohSongcast`: primary `~1.25–2.5s`).
pub const DEFAULT_LISTEN_INTERVAL: Duration = Duration::from_millis(2_000);

/// Default `Resend` poll interval when gaps exist (`ohSongcast`: `kSubsequentRepairTimeoutMs = 30ms`).
pub const DEFAULT_REPAIR_INTERVAL: Duration = Duration::from_millis(30);

/// Configuration for [`SongcastReceiver`].
#[derive(Debug, Clone)]
pub struct ReceiverConfig {
    /// Local IPv4 interface for multicast membership (default `0.0.0.0`).
    pub interface: Ipv4Addr,
    /// Outbound TTL for `Join`/`Listen`/`Resend` (default `2`, matching `ohPipeline`).
    pub ttl: u32,
    /// Timeout when resolving `ohz://` zone URIs (default `2s`).
    pub zone_resolve_timeout: Duration,
    /// `Join` retry interval before Track+Metatext are received (default `300ms`).
    pub join_interval: Duration,
    /// `Listen` keepalive interval once joined (default `2s`).
    pub listen_interval: Duration,
    /// Interval between `OhmMessage::Resend` retries while repairing a gap (default `30ms`).
    pub repair_interval: Duration,
    /// Maximum out-of-order audio frames buffered before resyncing (default `200`).
    pub max_backlog_frames: usize,
}

impl Default for ReceiverConfig {
    fn default() -> Self {
        Self {
            interface: Ipv4Addr::UNSPECIFIED,
            ttl: 2,
            zone_resolve_timeout: Duration::from_secs(2),
            join_interval: DEFAULT_JOIN_INTERVAL,
            listen_interval: DEFAULT_LISTEN_INTERVAL,
            repair_interval: DEFAULT_REPAIR_INTERVAL,
            max_backlog_frames: DEFAULT_MAX_BACKLOG_FRAMES,
        }
    }
}

/// Events emitted by [`SongcastReceiver`].
#[derive(Debug, Clone)]
pub enum ReceiverEvent {
    /// Contiguous, ordered audio frame with estimated local playout instant and clock skew.
    Audio {
        frame: OhmAudio,
        playout_at: Instant,
        skew_ppm: f64,
    },
    /// Track URI + DIDL-Lite metadata update.
    Track(OhmTrack),
    /// Live metatext update.
    Metatext(OhmMetatext),
    /// Stream discontinuity / backlog overflow resynced to a new frame sequence.
    Resynced,
}

/// Async Songcast receiver.
pub struct SongcastReceiver {
    resolved_uri: SongcastUri,
    events_rx: mpsc::Receiver<ReceiverEvent>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for SongcastReceiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SongcastReceiver")
            .field("resolved_uri", &self.resolved_uri)
            .finish()
    }
}

impl Drop for SongcastReceiver {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

impl SongcastReceiver {
    /// Connect to a Songcast URI (`ohm://`, `ohu://`, or `ohz://`).
    ///
    /// If `uri` is `SongcastUri::Zone`, resolves it via OHZ before opening the OHM/OHU socket.
    pub async fn connect(uri: &SongcastUri, config: ReceiverConfig) -> Result<Self, SongcastError> {
        let resolved_uri = match uri {
            SongcastUri::Zone { endpoint, zone } => {
                resolve_zone_on(
                    *endpoint,
                    zone,
                    config.interface,
                    config.zone_resolve_timeout,
                )
                .await?
            }
            other => other.clone(),
        };

        let (remote_endpoint, is_multicast, bind_addr) = match resolved_uri {
            SongcastUri::Multicast(mc) => (mc, true, mc),
            SongcastUri::Unicast(uc) => (uc, false, SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
            SongcastUri::Null | SongcastUri::Zone { .. } => {
                return Err(SongcastError::InvalidUri(resolved_uri.to_string()));
            }
        };

        let socket = bind_udp_v4(bind_addr, config.interface, config.ttl)?;
        let (events_tx, events_rx) = mpsc::channel(RECEIVER_EVENT_CHANNEL_CAPACITY);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let task = tokio::spawn(async move {
            let join_bytes = OhmMessage::Join.encode().unwrap();
            let listen_bytes = OhmMessage::Listen.encode().unwrap();
            let leave_bytes = OhmMessage::Leave.encode().unwrap();

            let dest = SocketAddr::V4(remote_endpoint);
            let _ = socket.send_to(&join_bytes, dest).await;

            let mut joined_track = false;
            let mut joined_metatext = false;
            let mut last_track_seq: Option<u32> = None;
            let mut last_meta_seq: Option<u32> = None;
            let mut reorder = ReorderBuffer::new(config.max_backlog_frames);
            let mut timing = ReceiverTiming::new(48_000);
            // Unicast primary relays Audio/Track/Metatext to slaves (ohSongcast Broadcast()).
            let mut slaves: Vec<SocketAddrV4> = Vec::new();

            let mut join_tick = tokio::time::interval(config.join_interval);
            join_tick.reset();
            let mut listen_tick = tokio::time::interval(config.listen_interval);
            listen_tick.reset();
            let mut repair_tick = tokio::time::interval(config.repair_interval);
            repair_tick.reset();

            let mut buf = [0u8; 16 * 1024];

            loop {
                let fully_joined = joined_track && joined_metatext;
                tokio::select! {
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = join_tick.tick(), if !fully_joined => {
                        let _ = socket.send_to(&join_bytes, dest).await;
                    }
                    _ = listen_tick.tick(), if fully_joined => {
                        let _ = socket.send_to(&listen_bytes, dest).await;
                    }
                    _ = repair_tick.tick(), if reorder.has_gaps() => {
                        let missing = reorder.missing_frames(MAX_RESEND_FRAMES_PER_REQ);
                        if !missing.is_empty()
                            && let Ok(bytes) = OhmMessage::Resend(missing).encode()
                        {
                            let _ = socket.send_to(&bytes, dest).await;
                        }
                    }
                    recv = socket.recv_from(&mut buf) => {
                        let Ok((len, peer)) = recv else { continue };
                        let arrival = Instant::now();
                        let Ok(msg) = OhmMessage::decode(&buf[..len]) else { continue };

                        match msg {
                            OhmMessage::Slave(mut list) if !is_multicast && peer == dest => {
                                // Only accept Slave relay lists from the unicast sender itself,
                                // bounded to MAX_SLAVES to prevent UDP reflection/amplification.
                                list.truncate(MAX_SLAVES);
                                slaves = list;
                            }
                            OhmMessage::Track(track) => {
                                if !is_multicast && !slaves.is_empty() {
                                    for &slave in &slaves {
                                        let _ = socket.send_to(&buf[..len], SocketAddr::V4(slave)).await;
                                    }
                                }
                                joined_track = true;
                                if last_track_seq != Some(track.sequence) {
                                    last_track_seq = Some(track.sequence);
                                    let _ = events_tx.try_send(ReceiverEvent::Track(track));
                                }
                            }
                            OhmMessage::Metatext(mt) => {
                                if !is_multicast && !slaves.is_empty() {
                                    for &slave in &slaves {
                                        let _ = socket.send_to(&buf[..len], SocketAddr::V4(slave)).await;
                                    }
                                }
                                joined_metatext = true;
                                if last_meta_seq != Some(mt.sequence) {
                                    last_meta_seq = Some(mt.sequence);
                                    let _ = events_tx.try_send(ReceiverEvent::Metatext(mt));
                                }
                            }
                            OhmMessage::Audio(audio) => {
                                if !is_multicast && !slaves.is_empty() {
                                    for &slave in &slaves {
                                        let _ = socket.send_to(&buf[..len], SocketAddr::V4(slave)).await;
                                    }
                                }
                                let had_gaps = reorder.has_gaps();
                                match reorder.push(audio) {
                                    PushOutcome::Ready(frames) => {
                                        let freshly_in_order = frames.len() == 1;
                                        for frame in frames {
                                            emit_audio(
                                                frame,
                                                arrival,
                                                freshly_in_order,
                                                &mut timing,
                                                &events_tx,
                                            );
                                        }
                                    }
                                    PushOutcome::GapDetected => {
                                        // Trigger one immediate resend on first gap detection;
                                        // subsequent retries are paced by repair_tick so an
                                        // out-of-order Wi-Fi burst cannot cause a resend storm.
                                        if !had_gaps {
                                            let missing =
                                                reorder.missing_frames(MAX_RESEND_FRAMES_PER_REQ);
                                            if !missing.is_empty()
                                                && let Ok(bytes) =
                                                    OhmMessage::Resend(missing).encode()
                                            {
                                                let _ = socket.send_to(&bytes, dest).await;
                                                repair_tick.reset();
                                            }
                                        }
                                    }
                                    PushOutcome::Duplicate => {}
                                    PushOutcome::Resynced(frame) => {
                                        timing.reset(frame.sample_rate);
                                        let _ = events_tx.try_send(ReceiverEvent::Resynced);
                                        emit_audio(
                                            frame,
                                            arrival,
                                            true,
                                            &mut timing,
                                            &events_tx,
                                        );
                                    }
                                }
                            }
                            OhmMessage::Listen if is_multicast => {
                                // Master/slave suppression: another multicast receiver just sent Listen.
                                listen_tick.reset();
                            }
                            OhmMessage::Resend(_) if is_multicast && reorder.has_gaps() => {
                                // ResendSeen suppression: defer our own resend timer when a peer requests resend.
                                repair_tick.reset();
                            }
                            _ => {}
                        }
                    }
                }
            }

            if !is_multicast {
                let _ = socket.send_to(&leave_bytes, dest).await;
            }
        });

        Ok(Self {
            resolved_uri,
            events_rx,
            shutdown_tx,
            task: Some(task),
        })
    }

    /// Return the resolved stream URI (`ohm://...` or `ohu://...`).
    pub fn resolved_uri(&self) -> &SongcastUri {
        &self.resolved_uri
    }

    /// Receive the next [`ReceiverEvent`] (returns `None` after shutdown).
    pub async fn recv(&mut self) -> Option<ReceiverEvent> {
        self.events_rx.recv().await
    }

    /// Non-blocking poll for the next queued [`ReceiverEvent`].
    pub fn try_recv(&mut self) -> Result<ReceiverEvent, mpsc::error::TryRecvError> {
        self.events_rx.try_recv()
    }

    /// Stop the receiver and (in unicast mode) send `OhmMessage::Leave`.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

struct ReceiverTiming {
    clock: ClockSync,
    rate: u32,
    last_playout: Option<Instant>,
    next_send_time: Option<Instant>,
}

impl ReceiverTiming {
    fn new(rate: u32) -> Self {
        Self {
            clock: ClockSync::new(rate),
            rate,
            last_playout: None,
            next_send_time: None,
        }
    }

    fn reset(&mut self, rate: u32) {
        if rate > 0 {
            self.rate = rate;
        }
        self.clock.reset(self.rate);
        self.last_playout = None;
        self.next_send_time = None;
    }

    fn schedule(&mut self, frame: &OhmAudio, arrival: Instant, freshly_in_order: bool) -> Instant {
        if frame.sample_rate > 0 && frame.sample_rate != self.rate {
            self.reset(frame.sample_rate);
        }
        let send_time = if !freshly_in_order || frame.flags.is_resent() {
            // A repair and the backlog it releases share one late arrival. Continue
            // from the preceding ordered frame, without sampling the sender clock.
            self.next_send_time.unwrap_or(arrival)
        } else if frame.flags.is_timestamped() {
            self.clock
                .observe_send_time(frame.network_timestamp, arrival)
        } else {
            arrival
        };
        // ohSongcast/OhmSender.cpp:291-315 sends latency even with timestamp=0
        // and TIMESTAMPED clear. ohPipeline/Av/Songcast/ProtocolOhBase.cpp:489-497
        // converts MediaLatency using the current rate independently of that flag.
        let target = send_time + media_latency_duration(frame.media_latency, self.rate);
        // A smaller advertised delay must not move a frame ahead of its predecessor.
        let playout = self.last_playout.map_or(target, |last| last.max(target));
        self.last_playout = Some(playout);
        self.next_send_time = Some(
            send_time
                + Duration::from_nanos(
                    u64::from(frame.samples) * 1_000_000_000 / u64::from(self.rate),
                ),
        );
        playout
    }
}

fn emit_audio(
    frame: OhmAudio,
    arrival: Instant,
    freshly_in_order: bool,
    timing: &mut ReceiverTiming,
    events_tx: &mpsc::Sender<ReceiverEvent>,
) {
    let is_halt = frame.flags.is_halt();
    let playout_at = timing.schedule(&frame, arrival, freshly_in_order);
    let skew_ppm = timing.clock.skew_ppm();
    let _ = events_tx.try_send(ReceiverEvent::Audio {
        frame,
        playout_at,
        skew_ppm,
    });
    // Reset ClockSync after a HALT frame so long pauses (>174s) cannot wrap timestamps negative.
    if is_halt {
        timing.reset(timing.rate);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ohm::AudioFlags;

    fn untimestamped(rate: u32, latency: u32) -> OhmAudio {
        OhmAudio {
            flags: AudioFlags(0),
            samples: (rate / 100) as u16,
            frame: 0,
            network_timestamp: 0,
            media_latency: latency,
            media_timestamp: 0,
            sample_start: 0,
            samples_total: 0,
            sample_rate: rate,
            bit_rate: rate * 16,
            volume_offset: 0,
            bit_depth: 16,
            channels: 1,
            codec: "PCM".into(),
            audio: vec![0; (rate / 100 * 2) as usize],
        }
    }

    #[test]
    fn untimestamped_sender_latency_and_repair() {
        let now = Instant::now();
        let mut timing = ReceiverTiming::new(48_000);
        let (tx, mut rx) = mpsc::channel(1);
        for (sample_rate, latency, delay_ms) in [(44_100, 1_128_960, 100), (48_000, 921_600, 75)] {
            for (i, arrival_ms, expected_ms) in [
                (0, 0, delay_ms),
                (1, 60, delay_ms + 10),
                (2, 60, delay_ms + 20),
            ] {
                let mut frame = untimestamped(sample_rate, latency);
                frame.frame = i;
                if i == 1 {
                    frame.flags = AudioFlags(AudioFlags::RESENT);
                }
                emit_audio(
                    frame,
                    now + Duration::from_millis(arrival_ms),
                    i == 0,
                    &mut timing,
                    &tx,
                );
                let ReceiverEvent::Audio {
                    playout_at,
                    skew_ppm,
                    ..
                } = rx.try_recv().unwrap()
                else {
                    panic!("expected audio")
                };
                assert_eq!(playout_at, now + Duration::from_millis(expected_ms));
                assert_eq!(skew_ppm, 0.0);
            }
        }
        assert_eq!(timing.clock.observations(), 0);
    }

    #[test]
    fn latency_reduction_preserves_order_until_halt() {
        let mut timing = ReceiverTiming::new(48_000);
        let now = Instant::now();
        let first = untimestamped(48_000, 2_457_600); // 200 ms
        let first_at = timing.schedule(&first, now, true);
        assert_eq!(first_at, now + Duration::from_millis(200));

        let (tx, mut rx) = mpsc::channel(1);
        let mut halt = untimestamped(48_000, 0); // project default: 100 ms
        halt.flags = AudioFlags(AudioFlags::HALT);
        emit_audio(
            halt,
            now + Duration::from_millis(10),
            true,
            &mut timing,
            &tx,
        );
        assert!(
            matches!(rx.try_recv(), Ok(ReceiverEvent::Audio { playout_at, .. }) if playout_at == first_at)
        );

        // Even a resend starting a new stream must not inherit the old repair cursor or floor.
        let mut restart = untimestamped(48_000, 0);
        restart.flags = AudioFlags(AudioFlags::RESENT);
        assert_eq!(
            timing.schedule(&restart, now + Duration::from_millis(30), true),
            now + Duration::from_millis(130)
        );
    }

    #[tokio::test]
    async fn out_of_order_burst_sends_single_immediate_resend_not_storm() {
        let fake_sender = tokio::net::UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let sender_addr = fake_sender.local_addr().unwrap();
        let uri = SongcastUri::Unicast(match sender_addr {
            SocketAddr::V4(v4) => v4,
            SocketAddr::V6(_) => unreachable!(),
        });
        let receiver = SongcastReceiver::connect(
            &uri,
            ReceiverConfig {
                // Keep periodic repair_tick well outside our burst test window so we only
                // observe immediate GapDetected resends.
                repair_interval: Duration::from_secs(5),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // Wait for initial Join packet so we know the receiver's UDP address.
        let mut buf = [0u8; 2048];
        let (_, peer) =
            tokio::time::timeout(Duration::from_secs(1), fake_sender.recv_from(&mut buf))
                .await
                .unwrap()
                .unwrap();

        let make_frame = |frame: u32| {
            let mut a = untimestamped(48_000, 0);
            a.frame = frame;
            OhmMessage::Audio(a).encode().unwrap()
        };

        // Frame 0 establishes the sequence, then skip frame 1 and send a burst of 20 frames.
        fake_sender.send_to(&make_frame(0), peer).await.unwrap();
        for f in 2..22 {
            fake_sender.send_to(&make_frame(f), peer).await.unwrap();
        }

        // Count Resend requests received within 100 ms: must be exactly 1, not 20.
        let mut resends = 0usize;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
        while let Ok(Ok((n, _))) =
            tokio::time::timeout_at(deadline, fake_sender.recv_from(&mut buf)).await
        {
            if let Ok(OhmMessage::Resend(missing)) = OhmMessage::decode(&buf[..n]) {
                assert_eq!(missing, vec![1]);
                resends += 1;
            }
        }
        assert_eq!(
            resends, 1,
            "expected 1 immediate resend for a 20-frame gap burst, got {resends}"
        );
        receiver.shutdown().await;
    }
}
