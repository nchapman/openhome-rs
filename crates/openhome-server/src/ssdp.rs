//! Async SSDP responder and `ssdp:alive` / `ssdp:byebye` announcer.
//!
//! Timing mirrors Linn `ohNet` (`OpenHome/Net/Device/Upnp/DviSsdpNotifier.cpp`):
//! `ssdp:alive` advertisements go out as a short jittered startup burst, responses to one
//! `M-SEARCH` are spread across the requester's `MX` window, and at most a couple of
//! concurrent response bursts are tracked per remote peer.

use std::hash::{BuildHasher, RandomState};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use openhome_core::ssdp::{
    MAX_MX_SECS, MIN_MX_SECS, SSDP_ADDR_V4, SsdpIdentity, SsdpMessage, SsdpSearch,
    decode_ssdp_packet, encode_notify_alive_with_identity, encode_notify_byebye_with_identity,
    encode_search_response_with_identity, format_usn, search_target_matches,
};
use openhome_core::urn::{DEVICE_SOURCE_1, SSDP_ALL, UPNP_ROOT_DEVICE};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};

use crate::error::ServerError;

/// Number of passes in the `ssdp:alive` startup burst.
const ALIVE_BURST_PASSES: u32 = 2;

/// Per-message jitter window while spreading an `ssdp:alive` announcement (ohNet:
/// `iAnnounceIntervalAlive = 40 ms`).
const ALIVE_MSG_INTERVAL: Duration = Duration::from_millis(40);

/// Per-message jitter window for `ssdp:byebye` (ohNet: `iAnnounceIntervalByeBye = 10 ms`).
const BYEBYE_MSG_INTERVAL: Duration = Duration::from_millis(10);

/// Gap between passes of the startup `ssdp:alive` burst.
const ALIVE_BURST_GAP: Duration = Duration::from_millis(500);

/// Maximum number of concurrent `M-SEARCH` response bursts tracked per remote peer
/// (ohNet: `kMaxMsearchResponses = 2`).
const MAX_MSEARCH_RESPONSES_PER_PEER: usize = 2;

/// Configuration for the server's SSDP responder & announcer.
#[derive(Debug, Clone)]
pub struct SsdpConfig {
    /// Whether SSDP discovery is enabled.
    pub enabled: bool,
    /// Multicast (or test unicast) socket address to bind and announce to.
    pub multicast_addr: SocketAddrV4,
    /// Local IPv4 interface address for multicast membership (`0.0.0.0` = default).
    pub interface: Ipv4Addr,
    /// `CACHE-CONTROL: max-age=<secs>` value in SSDP messages.
    pub max_age_secs: u32,
    /// Interval between periodic `ssdp:alive` refreshes.
    pub announce_interval: Duration,
    /// `BOOTID.UPNP.ORG` value advertised in `ssdp:alive` / `ssdp:byebye` and `M-SEARCH`
    /// responses. Defaults to a time-based value. Supply a persisted counter for strict
    /// monotonicity across process restarts in the same second.
    pub boot_id: Option<u64>,
    /// `CONFIGID.UPNP.ORG` value advertised in `ssdp:alive` / `ssdp:byebye` and `M-SEARCH`
    /// responses. Defaults to a fingerprint of the device description and service definitions.
    pub config_id: Option<u64>,
}

impl Default for SsdpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            multicast_addr: SSDP_ADDR_V4,
            interface: Ipv4Addr::UNSPECIFIED,
            max_age_secs: 1800,
            announce_interval: Duration::from_secs(600),
            boot_id: None,
            config_id: None,
        }
    }
}

impl SsdpConfig {
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }
}

pub(crate) struct SsdpRunner {
    socket: UdpSocket,
    announce_dest: SocketAddr,
    host_header: String,
    location: String,
    udn: String,
    targets: Vec<String>,
    server_header: String,
    max_age_secs: u32,
    announce_interval: Duration,
    identity: SsdpIdentity,
    interface: Ipv4Addr,
}

impl SsdpRunner {
    pub fn bind(
        config: &SsdpConfig,
        location: String,
        udn: String,
        service_urns: Vec<&'static str>,
        server_header: String,
    ) -> Result<(Self, SocketAddr), ServerError> {
        let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        sock.set_reuse_address(true)?;
        #[cfg(all(unix, not(target_os = "solaris"), not(target_os = "illumos")))]
        {
            // ohNet ignores SO_REUSEPORT failures; mirror that so an unsupported option
            // never prevents discovery from starting.
            let _ = sock.set_reuse_port(true);
        }

        let bind_addr = if config.multicast_addr.ip().is_multicast() {
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, config.multicast_addr.port())
        } else {
            config.multicast_addr
        };
        sock.bind(&SocketAddr::V4(bind_addr).into())?;

        let interface =
            if config.multicast_addr.ip().is_multicast() && config.interface.is_unspecified() {
                default_outbound_ipv4().unwrap_or(Ipv4Addr::UNSPECIFIED)
            } else {
                config.interface
            };
        if config.multicast_addr.ip().is_multicast() {
            sock.join_multicast_v4(config.multicast_addr.ip(), &interface)?;
            let _ = sock.set_multicast_loop_v4(true);
            let _ = sock.set_multicast_ttl_v4(2);
            if !interface.is_unspecified() {
                let _ = sock.set_multicast_if_v4(&interface);
            }
        }
        sock.set_nonblocking(true)?;

        let std_sock: std::net::UdpSocket = sock.into();
        let local_addr = std_sock.local_addr()?;
        let socket = UdpSocket::from_std(std_sock)?;

        let announce_dest = if config.multicast_addr.ip().is_multicast() {
            SocketAddr::V4(config.multicast_addr)
        } else {
            local_addr
        };

        let mut targets = Vec::with_capacity(3 + service_urns.len());
        targets.push(UPNP_ROOT_DEVICE.to_string());
        targets.push(udn.clone());
        targets.push(DEVICE_SOURCE_1.to_string());
        for urn in service_urns {
            targets.push(urn.to_string());
        }

        let host_header = announce_dest.to_string();

        Ok((
            Self {
                socket,
                announce_dest,
                host_header,
                location,
                udn,
                targets,
                server_header,
                max_age_secs: config.max_age_secs,
                announce_interval: config.announce_interval,
                identity: SsdpIdentity {
                    boot_id: config.boot_id,
                    config_id: config.config_id,
                },
                interface,
            },
            local_addr,
        ))
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        // Both workers are scoped to this select: drop all timers and pending responses
        // before sending the first byebye, including when the shutdown sender disappears.
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => {},
            _ = self.announce(), if self.announce_dest.ip().is_multicast() => {},
            _ = self.respond() => {},
        }
        self.send_byebye_all().await;
    }

    async fn respond(&self) {
        let mut pending = Vec::<Burst>::new();
        let mut buf = [0; 4096];
        loop {
            let next = pending
                .iter()
                .enumerate()
                .min_by_key(|(_, b)| b.due)
                .map(|(i, b)| (i, b.due));
            tokio::select! {
                i = async {
                    match next {
                        Some((i, due)) => {
                            if due > Instant::now() { sleep_until(due).await; }
                            i
                        }
                        None => std::future::pending().await,
                    }
                } => {
                    self.send_response(&pending[i]).await;
                    if !pending[i].advance() { pending.swap_remove(i); }
                }
                recv = self.socket.recv_from(&mut buf) => {
                    if let Ok((len, peer)) = recv
                        && let Ok(SsdpMessage::MSearch(search)) = decode_ssdp_packet(&buf[..len]) {
                        self.schedule(&mut pending, search, peer, Instant::now());
                    }
                }
            }
        }
    }

    async fn send_response(&self, burst: &Burst) {
        let target = if burst.st == SSDP_ALL {
            &self.targets[burst.index]
        } else {
            &burst.st
        };
        let response = encode_search_response_with_identity(
            &self.location,
            target,
            &format_usn(&self.udn, target),
            &self.server_header,
            self.max_age_secs,
            self.identity,
        );
        let _ = self.socket.send_to(response.as_bytes(), burst.peer).await;
    }

    async fn announce(&self) {
        for _ in 1..ALIVE_BURST_PASSES {
            self.send_alive_pass().await;
            tokio::time::sleep(ALIVE_BURST_GAP).await;
        }
        loop {
            self.send_alive_pass().await;
            let interval = self.announce_interval.max(Duration::from_millis(1));
            tokio::time::sleep(interval - jitter(interval / 4)).await;
        }
    }

    async fn send_alive_pass(&self) {
        for (i, target) in self.targets.iter().enumerate() {
            if i > 0 {
                tokio::time::sleep(jitter(ALIVE_MSG_INTERVAL)).await;
            }
            let usn = format_usn(&self.udn, target);
            let msg = encode_notify_alive_with_identity(
                &self.host_header,
                &self.location,
                target,
                &usn,
                &self.server_header,
                self.max_age_secs,
                self.identity,
            );
            let _ = self
                .socket
                .send_to(msg.as_bytes(), self.announce_dest)
                .await;
        }
    }

    async fn send_byebye_all(&self) {
        if !self.announce_dest.ip().is_multicast() {
            return;
        }
        for (i, target) in self.targets.iter().enumerate() {
            if i > 0 {
                tokio::time::sleep(jitter(BYEBYE_MSG_INTERVAL)).await;
            }
            let usn = format_usn(&self.udn, target);
            let msg =
                encode_notify_byebye_with_identity(&self.host_header, target, &usn, self.identity);
            let _ = self
                .socket
                .send_to(msg.as_bytes(), self.announce_dest)
                .await;
        }
    }

    fn schedule(
        &self,
        pending: &mut Vec<Burst>,
        search: SsdpSearch,
        peer: SocketAddr,
        now: Instant,
    ) {
        if pending.len() >= MAX_MSEARCH_BURSTS
            || pending.iter().filter(|b| b.peer.ip() == peer.ip()).count()
                >= MAX_MSEARCH_RESPONSES_PER_PEER
        {
            return;
        }
        let Some(man) = search.man.as_deref() else {
            return;
        };
        if !man
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .trim_matches('"')
            .eq_ignore_ascii_case("ssdp:discover")
        {
            return;
        }
        let count = if search.st == SSDP_ALL {
            self.targets.len()
        } else if self
            .targets
            .iter()
            .any(|t| search_target_matches(&search.st, t))
        {
            1
        } else {
            return;
        };

        let Some(window) = self.response_window(&search) else {
            return;
        };
        let slot = window / u32::try_from(count).unwrap_or(u32::MAX);
        pending.push(Burst {
            peer,
            st: search.st,
            count,
            index: 0,
            slot,
            slot_start: now,
            due: now + jitter(slot),
        });
    }

    fn response_window(&self, search: &SsdpSearch) -> Option<Duration> {
        if !self.announce_dest.ip().is_multicast() {
            // Configured unicast listeners also support legacy clients' multicast HOST.
            Some(Duration::ZERO)
        } else {
            let host = search.host.as_deref()?;
            if host == self.host_header || host.parse().ok() == Some(self.announce_dest.ip()) {
                Some(Duration::from_secs(
                    search
                        .mx
                        .unwrap_or(MIN_MX_SECS)
                        .clamp(MIN_MX_SECS, MAX_MX_SECS)
                        .into(),
                ))
            } else if !self.interface.is_unspecified()
                && host.parse::<SocketAddrV4>().ok()
                    == Some(SocketAddrV4::new(self.interface, self.announce_dest.port()))
            {
                Some(Duration::ZERO)
            } else {
                None
            }
        }
    }
}

// Bound total retained requests even when senders rotate their source addresses.
const MAX_MSEARCH_BURSTS: usize = 64;

struct Burst {
    peer: SocketAddr,
    st: String,
    count: usize,
    index: usize,
    slot: Duration,
    slot_start: Instant,
    due: Instant,
}

impl Burst {
    // One random deadline per equal-sized slice of MX. Base each deadline on admission,
    // not on the previous send time, so scheduler delays don't accumulate.
    fn advance(&mut self) -> bool {
        self.index += 1;
        if self.index == self.count {
            return false;
        }
        self.slot_start += self.slot;
        self.due = self.slot_start + jitter(self.slot);
        true
    }
}

fn jitter(window: Duration) -> Duration {
    let nanos = u64::try_from(window.as_nanos()).unwrap_or(u64::MAX);
    Duration::from_nanos(
        RandomState::new()
            .hash_one(0u8)
            .checked_rem(nanos)
            .unwrap_or(0),
    )
}

fn default_outbound_ipv4() -> Option<Ipv4Addr> {
    let sock = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("192.0.2.1:80").ok()?;
    match sock.local_addr().ok()?.ip() {
        std::net::IpAddr::V4(ip) if !ip.is_unspecified() => Some(ip),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openhome_core::ssdp::encode_msearch;

    fn runner() -> (SsdpRunner, SocketAddr) {
        SsdpRunner::bind(
            &SsdpConfig {
                multicast_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0),
                ..SsdpConfig::default()
            },
            "http://localhost/device".into(),
            "uuid:test".into(),
            vec!["urn:test:service:Example:2"],
            "test".into(),
        )
        .unwrap()
    }

    fn all_search() -> SsdpSearch {
        SsdpSearch {
            host: Some(SSDP_ADDR_V4.ip().to_string()),
            st: SSDP_ALL.into(),
            mx: Some(u32::MAX),
            man: Some("\"ssdp:discover\"".into()),
        }
    }

    #[tokio::test]
    async fn startup_announces_each_target_twice_with_device_identity() {
        let (mut runner, _) = runner();
        let receiver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        runner.announce_dest = receiver.local_addr().unwrap();
        runner.identity = SsdpIdentity {
            boot_id: Some(42),
            config_id: Some(7),
        };
        let expected: Vec<_> = runner
            .targets
            .iter()
            .cycle()
            .take(runner.targets.len() * 2)
            .cloned()
            .collect();
        let receive = async {
            let mut buf = [0; 4096];
            for target in expected {
                let len = receiver.recv(&mut buf).await.unwrap();
                let SsdpMessage::NotifyAlive(alive) = decode_ssdp_packet(&buf[..len]).unwrap()
                else {
                    panic!("expected alive");
                };
                assert_eq!(alive.identity, runner.identity);
                assert_eq!(alive.nt, target);
            }
        };
        tokio::select! {
            _ = runner.announce() => panic!("unexpected announcer exit"),
            result = tokio::time::timeout(Duration::from_secs(3), receive) => result.unwrap(),
        }
    }

    #[tokio::test]
    async fn multicast_host_and_mx_determine_response_slots() {
        let (mut runner, peer) = runner();
        runner.announce_dest = SSDP_ADDR_V4.into();
        runner.host_header = SSDP_ADDR_V4.to_string();
        runner.interface = Ipv4Addr::LOCALHOST;
        let mut search = all_search();
        let now = Instant::now();
        let mut pending = Vec::new();
        runner.schedule(&mut pending, search.clone(), peer, now);
        let mut burst = pending.pop().unwrap();
        let count = runner.targets.len() as u32;
        let slot = Duration::from_secs(MAX_MX_SECS.into()) / count;
        for i in 0..count {
            assert!((now + slot * i..now + slot * (i + 1)).contains(&burst.due));
            assert_eq!(burst.advance(), i + 1 < count);
        }
        search.host = Some(SSDP_ADDR_V4.to_string());
        search.mx = None;
        assert_eq!(
            runner.response_window(&search),
            Some(Duration::from_secs(MIN_MX_SECS.into()))
        );
        search.host = Some(format!("127.0.0.1:{}", SSDP_ADDR_V4.port()));
        assert_eq!(runner.response_window(&search), Some(Duration::ZERO));
        for host in [None, Some("239.255.255.250:1234"), Some("1.2.3.4")] {
            search.host = host.map(str::to_string);
            assert_eq!(runner.response_window(&search), None);
        }
    }

    #[tokio::test]
    async fn pending_searches_bounded_across_ports_and_hosts() {
        let (runner, peer) = runner();
        let now = Instant::now();
        let mut pending = Vec::new();
        for port in 1..=5 {
            runner.schedule(
                &mut pending,
                all_search(),
                SocketAddr::new(peer.ip(), port),
                now,
            );
        }
        assert_eq!(pending.len(), MAX_MSEARCH_RESPONSES_PER_PEER);
        for ip in 1..=100 {
            runner.schedule(
                &mut pending,
                all_search(),
                SocketAddr::from(([192, 0, 2, ip], 1900)),
                now,
            );
        }
        assert_eq!(pending.len(), MAX_MSEARCH_BURSTS);
        pending.swap_remove(0);
        runner.schedule(&mut pending, all_search(), peer, now);
        assert_eq!(pending.last().unwrap().peer, peer);
        assert_eq!(pending.len(), MAX_MSEARCH_BURSTS);
    }

    #[tokio::test]
    async fn dropping_responder_cancels_pending_burst() {
        let (mut runner, dest) = runner();
        // Exercise the multicast MX policy over a private loopback socket, without
        // depending on an OS multicast route or advertising on the test host's LAN.
        runner.announce_dest = SSDP_ADDR_V4.into();
        runner.host_header = SSDP_ADDR_V4.to_string();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        client
            .send_to(
                encode_msearch(&runner.host_header, SSDP_ALL, 1).as_bytes(),
                dest,
            )
            .await
            .unwrap();
        let mut buf = [0; 4096];
        tokio::select! {
            _ = runner.respond() => panic!("unexpected responder exit"),
            first = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf)) => {
                let (len, _) = first.unwrap().unwrap();
                assert!(matches!(decode_ssdp_packet(&buf[..len]), Ok(SsdpMessage::Response(_))));
            }
        }
        // The select has dropped respond(), exactly as shutdown does. No later timer
        // can write to this peer, even though the runner's socket is still live.
        while client.try_recv_from(&mut buf).is_ok() {}
        assert!(
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn directed_search_replies_with_requested_version() {
        let (runner, dest) = runner();
        let (stop, shutdown) = watch::channel(false);
        let task = tokio::spawn(runner.run(shutdown));
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let st = "urn:test:service:Example:1";
        client
            .send_to(encode_msearch(&dest.to_string(), st, 5).as_bytes(), dest)
            .await
            .unwrap();
        let mut buf = [0; 4096];
        let (n, _) = tokio::time::timeout(Duration::from_millis(300), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let SsdpMessage::Response(response) = decode_ssdp_packet(&buf[..n]).unwrap() else {
            panic!("expected response")
        };
        assert_eq!(response.st, st);
        assert_eq!(response.usn, format!("uuid:test::{st}"));
        stop.send(true).unwrap();
        task.await.unwrap();
    }
}
