//! Pure SSDP (Simple Service Discovery Protocol) wire formatting and parsing.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddrV4};

use crate::error::Error;
use crate::urn::SSDP_ALL;

/// Standard SSDP IPv4 multicast address (`239.255.255.250`).
pub const SSDP_MULTICAST_V4: Ipv4Addr = Ipv4Addr::new(239, 255, 255, 250);
/// Standard SSDP UDP port (`1900`).
pub const SSDP_PORT: u16 = 1900;
/// Standard SSDP multicast socket address (`239.255.255.250:1900`).
pub const SSDP_ADDR_V4: SocketAddrV4 = SocketAddrV4::new(SSDP_MULTICAST_V4, SSDP_PORT);

/// Minimum `MX` value accepted in an `M-SEARCH` (UPnP DA 1.1 allows `1..=5`).
pub const MIN_MX_SECS: u32 = 1;
/// Maximum `MX` value accepted in an `M-SEARCH` (UPnP DA 1.1 allows `1..=5`).
pub const MAX_MX_SECS: u32 = 5;

/// `BOOTID.UPNP.ORG` header name.
pub const HEADER_BOOT_ID: &str = "BOOTID.UPNP.ORG";
/// `CONFIGID.UPNP.ORG` header name.
pub const HEADER_CONFIG_ID: &str = "CONFIGID.UPNP.ORG";

/// Largest positive 31-bit `BOOTID.UPNP.ORG`.
pub const MAX_BOOT_ID: u64 = (1 << 31) - 1;
/// Largest unsigned 24-bit `CONFIGID.UPNP.ORG` (zero is valid).
pub const MAX_CONFIG_ID: u64 = (1 << 24) - 1;

/// Parsed SSDP `M-SEARCH` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SsdpSearch {
    /// Original `HOST` header, for destination validation by the responder.
    pub host: Option<String>,
    pub st: String,
    pub mx: Option<u32>,
    pub man: Option<String>,
}

/// Parsed SSDP `NOTIFY` advertisement (`ssdp:alive` or `ssdp:byebye`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SsdpNotify {
    pub nt: String,
    pub nts: String,
    pub usn: String,
    pub location: Option<String>,
    pub server: Option<String>,
    pub max_age: Option<u32>,
    pub identity: SsdpIdentity,
}

/// Parsed SSDP `HTTP/1.1 200 OK` response to `M-SEARCH`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SsdpResponse {
    pub st: String,
    pub usn: String,
    pub location: String,
    pub server: Option<String>,
    pub max_age: Option<u32>,
    pub identity: SsdpIdentity,
}

/// Decoded SSDP UDP message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SsdpMessage {
    MSearch(SsdpSearch),
    NotifyAlive(SsdpNotify),
    NotifyByeBye(SsdpNotify),
    Response(SsdpResponse),
}

/// Encode an SSDP `M-SEARCH` request datagram.
pub fn encode_msearch(host: &str, st: &str, mx_secs: u32) -> String {
    format!(
        "M-SEARCH * HTTP/1.1\r\n\
         HOST: {host}\r\n\
         MAN: \"ssdp:discover\"\r\n\
         MX: {mx_secs}\r\n\
         ST: {st}\r\n\
         \r\n"
    )
}

/// Device identity headers shared by `ssdp:alive`, `ssdp:byebye`, and `M-SEARCH` responses.
///
/// Both values are optional; `BOOTID.UPNP.ORG` and `CONFIGID.UPNP.ORG` are emitted
/// only for values in their respective wire ranges. Invalid optional headers are ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SsdpIdentity {
    /// `BOOTID.UPNP.ORG`: monotonically increasing on each device (re)start.
    pub boot_id: Option<u64>,
    /// `CONFIGID.UPNP.ORG`: changes whenever the device description or its services change.
    pub config_id: Option<u64>,
}

impl SsdpIdentity {
    fn in_range(self) -> Self {
        Self {
            boot_id: self.boot_id.filter(|id| (1..=MAX_BOOT_ID).contains(id)),
            config_id: self.config_id.filter(|id| *id <= MAX_CONFIG_ID),
        }
    }

    /// Emit the `BOOTID.UPNP.ORG` / `CONFIGID.UPNP.ORG` header lines.
    fn write(&self, out: &mut String) {
        let identity = self.in_range();
        if let Some(boot_id) = identity.boot_id {
            out.push_str(&format!("{HEADER_BOOT_ID}: {boot_id}\r\n"));
        }
        if let Some(config_id) = identity.config_id {
            out.push_str(&format!("{HEADER_CONFIG_ID}: {config_id}\r\n"));
        }
    }

    fn read(headers: &HashMap<String, String>) -> Self {
        let decimal = |key: &str| {
            headers
                .get(key)
                .filter(|v| v.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|v| v.parse().ok())
        };
        Self {
            boot_id: decimal("bootid.upnp.org"),
            config_id: decimal("configid.upnp.org"),
        }
        .in_range()
    }
}

/// Encode an SSDP `NOTIFY` `ssdp:alive` advertisement datagram.
pub fn encode_notify_alive(
    host: &str,
    location: &str,
    nt: &str,
    usn: &str,
    server: &str,
    max_age_secs: u32,
) -> String {
    encode_notify_alive_with_identity(
        host,
        location,
        nt,
        usn,
        server,
        max_age_secs,
        SsdpIdentity::default(),
    )
}

/// Encode an `ssdp:alive` advertisement with `BOOTID.UPNP.ORG` / `CONFIGID.UPNP.ORG` headers.
pub fn encode_notify_alive_with_identity(
    host: &str,
    location: &str,
    nt: &str,
    usn: &str,
    server: &str,
    max_age_secs: u32,
    identity: SsdpIdentity,
) -> String {
    let mut out = format!(
        "NOTIFY * HTTP/1.1\r\n\
         HOST: {host}\r\n"
    );
    identity.write(&mut out);
    out.push_str(&format!(
        "CACHE-CONTROL: max-age={max_age_secs}\r\n\
         LOCATION: {location}\r\n\
         NT: {nt}\r\n\
         NTS: ssdp:alive\r\n\
         SERVER: {server}\r\n\
         USN: {usn}\r\n\
         \r\n"
    ));
    out
}

/// Encode an SSDP `NOTIFY` `ssdp:byebye` advertisement datagram.
pub fn encode_notify_byebye(host: &str, nt: &str, usn: &str) -> String {
    encode_notify_byebye_with_identity(host, nt, usn, SsdpIdentity::default())
}

/// Encode an `ssdp:byebye` advertisement with `BOOTID.UPNP.ORG` / `CONFIGID.UPNP.ORG` headers.
pub fn encode_notify_byebye_with_identity(
    host: &str,
    nt: &str,
    usn: &str,
    identity: SsdpIdentity,
) -> String {
    let mut out = format!(
        "NOTIFY * HTTP/1.1\r\n\
         HOST: {host}\r\n"
    );
    identity.write(&mut out);
    out.push_str(&format!(
        "NT: {nt}\r\n\
         NTS: ssdp:byebye\r\n\
         USN: {usn}\r\n\
         \r\n"
    ));
    out
}

/// Encode an SSDP `HTTP/1.1 200 OK` unicast response to an `M-SEARCH` request.
pub fn encode_search_response(
    location: &str,
    st: &str,
    usn: &str,
    server: &str,
    max_age_secs: u32,
) -> String {
    encode_search_response_with_identity(
        location,
        st,
        usn,
        server,
        max_age_secs,
        SsdpIdentity::default(),
    )
}

/// Encode an `M-SEARCH` response with `BOOTID.UPNP.ORG` / `CONFIGID.UPNP.ORG` headers.
pub fn encode_search_response_with_identity(
    location: &str,
    st: &str,
    usn: &str,
    server: &str,
    max_age_secs: u32,
    identity: SsdpIdentity,
) -> String {
    let date = rfc1123_utc_now();
    let mut out = format!(
        "HTTP/1.1 200 OK\r\n\
         CACHE-CONTROL: max-age={max_age_secs}\r\n\
         DATE: {date}\r\n\
         EXT:\r\n\
         LOCATION: {location}\r\n\
         SERVER: {server}\r\n"
    );
    identity.write(&mut out);
    out.push_str(&format!(
        "ST: {st}\r\n\
         USN: {usn}\r\n\
         \r\n"
    ));
    out
}

/// Format the current UTC wall-clock time as an HTTP/1.1 RFC 1123 date string.
fn rfc1123_utc_now() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format_rfc1123_utc(secs)
}

fn format_rfc1123_utc(unix_secs: u64) -> String {
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days_since_epoch = (unix_secs / 86_400) as i64;
    let rem = unix_secs % 86_400;
    let hour = rem / 3_600;
    let min = (rem % 3_600) / 60;
    let sec = rem % 60;
    let dow = DAYS[(days_since_epoch.rem_euclid(7)) as usize];

    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    let mon = MONTHS[(month - 1) as usize];

    format!("{dow}, {day:02} {mon} {year:04} {hour:02}:{min:02}:{sec:02} GMT")
}

/// Format the SSDP USN for a given UDN and target (`nt`/`st`).
///
/// Per UPnP Device Architecture 1.1:
/// - When target equals the UDN (`uuid:...`), USN is `uuid:...`.
/// - Otherwise USN is `uuid:...::<target>`.
pub fn format_usn(udn: &str, target: &str) -> String {
    if target == udn {
        udn.to_string()
    } else {
        format!("{udn}::{target}")
    }
}

/// Extract the device UDN prefix from an SSDP `USN` header value.
pub fn udn_from_usn(usn: &str) -> &str {
    usn.split_once("::").map_or(usn, |(udn, _)| udn)
}

/// Return true if an `M-SEARCH` `ST` header matches a given advertised target.
///
/// Matching follows UPnP Device Architecture 1.1 §1.3.2 and ohNet's device-side rules
/// (`DviProtocolUpnp::Msearch`):
/// - `ssdp:all` matches every target.
/// - `upnp:rootdevice` and bare `uuid:` targets match exactly.
/// - `urn:<domain>:device|service:<type>:<version>` matches when the advertised version
///   is greater than or equal to the requested version (a `Source:1` search must still find
///   a device advertising `Source:2`).
pub fn search_target_matches(st: &str, advertised_target: &str) -> bool {
    if st == SSDP_ALL {
        return true;
    }
    let Some((st_domain, st_kind, st_type, st_version)) = split_domain_urn(st) else {
        return !st.starts_with("urn:") && st == advertised_target;
    };
    let Some((adv_domain, adv_kind, adv_type, adv_version)) = split_domain_urn(advertised_target)
    else {
        return false;
    };
    st_domain == adv_domain
        && st_kind == adv_kind
        && st_type == adv_type
        && adv_version >= st_version
}

/// Split `urn:<domain>:<kind>:<type>:<version>` into its four components.
/// Returns `None` for anything that is not a well-formed device/service URN.
fn split_domain_urn(urn: &str) -> Option<(&str, &str, &str, u32)> {
    let mut parts = urn.split(':');
    let scheme = parts.next()?;
    if scheme != "urn" {
        return None;
    }
    let domain = parts.next()?;
    let kind = parts.next()?;
    let type_ = parts.next()?;
    let digits = parts.next()?;
    let version = digits.parse::<u32>().ok()?;
    if domain.is_empty()
        || !matches!(kind, "device" | "service")
        || type_.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || version == 0
        || parts.next().is_some()
    {
        return None;
    }
    Some((domain, kind, type_, version))
}

/// Decode a raw SSDP UDP packet payload.
pub fn decode_ssdp_packet(packet: &[u8]) -> Result<SsdpMessage, Error> {
    let text = std::str::from_utf8(packet).map_err(|e| Error::InvalidValue {
        field: "ssdp",
        value: e.to_string(),
    })?;
    let mut lines = text.lines();
    let first_line = lines
        .next()
        .ok_or_else(|| Error::InvalidValue {
            field: "ssdp",
            value: "empty packet".into(),
        })?
        .trim();

    let mut headers: HashMap<String, String> = HashMap::new();
    for line in lines {
        let line = line.trim();
        if line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let max_age = headers
        .get("cache-control")
        .and_then(|cc| parse_max_age(cc));

    if first_line.starts_with("M-SEARCH ") {
        let st = headers.remove("st").ok_or_else(|| Error::InvalidValue {
            field: "ST",
            value: String::new(),
        })?;
        let mx = headers.get("mx").and_then(|v| v.parse::<u32>().ok());
        let man = headers.remove("man");
        Ok(SsdpMessage::MSearch(SsdpSearch {
            host: headers.remove("host"),
            st,
            mx,
            man,
        }))
    } else if first_line.starts_with("NOTIFY ") {
        let nt = headers.remove("nt").ok_or_else(|| Error::InvalidValue {
            field: "NT",
            value: String::new(),
        })?;
        let nts = headers.remove("nts").ok_or_else(|| Error::InvalidValue {
            field: "NTS",
            value: String::new(),
        })?;
        let usn = headers.remove("usn").ok_or_else(|| Error::InvalidValue {
            field: "USN",
            value: String::new(),
        })?;
        let notify = SsdpNotify {
            nt,
            nts: nts.clone(),
            usn,
            location: headers.remove("location"),
            server: headers.remove("server"),
            max_age,
            identity: SsdpIdentity::read(&headers),
        };
        match nts.to_ascii_lowercase().as_str() {
            "ssdp:alive" => Ok(SsdpMessage::NotifyAlive(notify)),
            "ssdp:byebye" => Ok(SsdpMessage::NotifyByeBye(notify)),
            other => Err(Error::InvalidValue {
                field: "NTS",
                value: other.to_string(),
            }),
        }
    } else if first_line.starts_with("HTTP/1.1 200") || first_line.starts_with("HTTP/1.0 200") {
        let st = headers.remove("st").ok_or_else(|| Error::InvalidValue {
            field: "ST",
            value: String::new(),
        })?;
        let usn = headers.remove("usn").ok_or_else(|| Error::InvalidValue {
            field: "USN",
            value: String::new(),
        })?;
        let location = headers
            .remove("location")
            .ok_or_else(|| Error::InvalidValue {
                field: "LOCATION",
                value: String::new(),
            })?;
        Ok(SsdpMessage::Response(SsdpResponse {
            st,
            usn,
            location,
            server: headers.remove("server"),
            max_age,
            identity: SsdpIdentity::read(&headers),
        }))
    } else {
        Err(Error::InvalidValue {
            field: "ssdp",
            value: first_line.to_string(),
        })
    }
}

fn parse_max_age(cache_control: &str) -> Option<u32> {
    for part in cache_control.split(',') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=')
            && k.trim().eq_ignore_ascii_case("max-age")
        {
            return v.trim().parse::<u32>().ok();
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::urn::{DEVICE_SOURCE_1, SERVICE_PLAYLIST_1, SERVICE_PRODUCT_1, SERVICE_PRODUCT_2};

    #[test]
    fn msearch_notify_and_response_roundtrip() {
        let msearch = encode_msearch("239.255.255.250:1900", DEVICE_SOURCE_1, 3);
        assert_eq!(
            decode_ssdp_packet(msearch.as_bytes()).unwrap(),
            SsdpMessage::MSearch(SsdpSearch {
                st: DEVICE_SOURCE_1.into(),
                host: Some("239.255.255.250:1900".into()),
                mx: Some(3),
                man: Some("\"ssdp:discover\"".into()),
            })
        );

        let udn = "uuid:1234";
        let usn = format_usn(udn, DEVICE_SOURCE_1);
        assert_eq!(udn_from_usn(&usn), udn);
        assert_eq!(format_usn(udn, udn), udn);

        let alive = encode_notify_alive(
            "239.255.255.250:1900",
            "http://192.168.1.2:49152/description.xml",
            DEVICE_SOURCE_1,
            &usn,
            "OpenHome-RS/0.1 UPnP/1.1",
            1800,
        );
        assert_eq!(
            decode_ssdp_packet(alive.as_bytes()).unwrap(),
            SsdpMessage::NotifyAlive(SsdpNotify {
                nt: DEVICE_SOURCE_1.into(),
                nts: "ssdp:alive".into(),
                usn: usn.clone(),
                location: Some("http://192.168.1.2:49152/description.xml".into()),
                server: Some("OpenHome-RS/0.1 UPnP/1.1".into()),
                max_age: Some(1800),
                identity: SsdpIdentity::default(),
            })
        );

        let byebye = encode_notify_byebye("239.255.255.250:1900", DEVICE_SOURCE_1, &usn);
        assert!(matches!(
            decode_ssdp_packet(byebye.as_bytes()).unwrap(),
            SsdpMessage::NotifyByeBye(_)
        ));

        let resp = encode_search_response(
            "http://192.168.1.2:49152/description.xml",
            DEVICE_SOURCE_1,
            &usn,
            "OpenHome-RS/0.1 UPnP/1.1",
            1800,
        );
        assert_eq!(
            decode_ssdp_packet(resp.as_bytes()).unwrap(),
            SsdpMessage::Response(SsdpResponse {
                st: DEVICE_SOURCE_1.into(),
                usn,
                location: "http://192.168.1.2:49152/description.xml".into(),
                server: Some("OpenHome-RS/0.1 UPnP/1.1".into()),
                max_age: Some(1800),
                identity: SsdpIdentity::default(),
            })
        );

        assert!(search_target_matches(SSDP_ALL, DEVICE_SOURCE_1));
        assert!(search_target_matches(DEVICE_SOURCE_1, DEVICE_SOURCE_1));
        assert!(!search_target_matches("upnp:rootdevice", DEVICE_SOURCE_1));
    }

    #[test]
    fn search_target_version_matching_follows_upnp_da_1_1() {
        // A search for an older version must find a device advertising a newer version.
        assert!(search_target_matches(SERVICE_PRODUCT_1, SERVICE_PRODUCT_2));
        assert!(!search_target_matches(SERVICE_PRODUCT_2, SERVICE_PRODUCT_1));
        assert!(search_target_matches(
            "urn:av-openhome-org:device:Source:1",
            DEVICE_SOURCE_1
        ));
        // Different type or kind never matches, even with a compatible version.
        assert!(!search_target_matches(
            SERVICE_PRODUCT_1,
            SERVICE_PLAYLIST_1
        ));
        assert!(!search_target_matches(DEVICE_SOURCE_1, SERVICE_PRODUCT_1));
        // Non-URN targets fall back to exact matching.
        assert!(search_target_matches("upnp:rootdevice", "upnp:rootdevice"));
        assert!(!search_target_matches(
            "urn:av-openhome-org:device:Source",
            DEVICE_SOURCE_1
        ));
    }

    #[test]
    fn only_positive_device_and_service_versions_are_compatible() {
        for invalid in [
            "urn:a:device:t:0",
            "urn:a:device:t:+1",
            "urn:a:other:t:1",
            "urn::device:t:1",
            "urn:a:device::1",
            "urn:a:service:t:1:2",
        ] {
            assert!(!search_target_matches(invalid, invalid), "{invalid}");
        }
        assert!(!search_target_matches(
            "urn:a:service:t:0",
            "urn:a:service:t:2"
        ));
        assert!(search_target_matches(
            "urn:a:device:t:2",
            "urn:a:device:t:10"
        ));
    }

    #[test]
    fn identity_headers_roundtrip_and_remain_optional() {
        let identity = SsdpIdentity {
            boot_id: Some(42),
            config_id: Some(7),
        };
        let alive = encode_notify_alive_with_identity(
            "239.255.255.250:1900",
            "http://192.168.1.2:49152/description.xml",
            DEVICE_SOURCE_1,
            &format!("uuid:1234::{DEVICE_SOURCE_1}"),
            "OpenHome-RS/0.1 UPnP/1.1",
            1800,
            identity,
        );
        assert_eq!(
            decode_ssdp_packet(alive.as_bytes()).unwrap(),
            SsdpMessage::NotifyAlive(SsdpNotify {
                nt: DEVICE_SOURCE_1.into(),
                nts: "ssdp:alive".into(),
                usn: format!("uuid:1234::{DEVICE_SOURCE_1}"),
                location: Some("http://192.168.1.2:49152/description.xml".into()),
                server: Some("OpenHome-RS/0.1 UPnP/1.1".into()),
                max_age: Some(1800),
                identity,
            })
        );
        assert!(alive.contains("BOOTID.UPNP.ORG: 42\r\n"));
        assert!(alive.contains("CONFIGID.UPNP.ORG: 7\r\n"));

        let resp = encode_search_response_with_identity(
            "http://192.168.1.2:49152/description.xml",
            DEVICE_SOURCE_1,
            "uuid:1234",
            "OpenHome-RS/0.1 UPnP/1.1",
            1800,
            identity,
        );
        let SsdpMessage::Response(response) = decode_ssdp_packet(resp.as_bytes()).unwrap() else {
            panic!("expected M-SEARCH response");
        };
        assert_eq!(response.identity, identity);
        let bye =
            encode_notify_byebye_with_identity("localhost", DEVICE_SOURCE_1, "uuid:1", identity);
        let SsdpMessage::NotifyByeBye(notify) = decode_ssdp_packet(bye.as_bytes()).unwrap() else {
            panic!("expected byebye");
        };
        assert_eq!(notify.identity, identity);

        // Wrappers without identity must not emit the headers, keeping the wire format
        // identical to the pre-identity encoder.
        let plain = encode_notify_byebye("239.255.255.250:1900", DEVICE_SOURCE_1, "uuid:1");
        assert!(!plain.contains("BOOTID"));
        assert!(!plain.contains("CONFIGID"));
        assert!(matches!(
            decode_ssdp_packet(plain.as_bytes()).unwrap(),
            SsdpMessage::NotifyByeBye(SsdpNotify {
                identity: SsdpIdentity {
                    boot_id: None,
                    config_id: None
                },
                ..
            })
        ));
    }

    #[test]
    fn identity_header_ranges_are_checked_independently() {
        let decode = |boot, config| {
            let packet = format!(
                "HTTP/1.1 200 OK\r\nST: t\r\nUSN: u\r\nLOCATION: l\r\nBootId.UPNP.org: {boot}\r\nConfigId.UPNP.org: {config}\r\n\r\n"
            );
            let SsdpMessage::Response(r) = decode_ssdp_packet(packet.as_bytes()).unwrap() else {
                panic!()
            };
            (r.identity.boot_id, r.identity.config_id)
        };
        assert_eq!(decode("0", "0"), (None, Some(0)));
        assert_eq!(
            decode("2147483647", "16777215"),
            (Some(MAX_BOOT_ID), Some(MAX_CONFIG_ID))
        );
        assert_eq!(decode("2147483648", "16777216"), (None, None));
        assert_eq!(decode("1", "+7"), (Some(1), None));
        let invalid = SsdpIdentity {
            boot_id: Some(0),
            config_id: Some(MAX_CONFIG_ID + 1),
        };
        let packet = encode_notify_byebye_with_identity("localhost", "t", "u", invalid);
        assert!(!packet.contains(HEADER_BOOT_ID));
        assert!(!packet.contains(HEADER_CONFIG_ID));
    }

    #[test]
    fn ssdp_handles_lf_only_lowercase_headers_and_rejects_malformed() {
        let lf_packet = "HTTP/1.1 200 OK\n\
                         cache-control: public, MAX-AGE = 90\n\
                         location: http://10.0.0.5:8080/desc.xml\n\
                         st: urn:av-openhome-org:device:Source:1\n\
                         usn: uuid:999::urn:av-openhome-org:device:Source:1\n\n";
        let msg = decode_ssdp_packet(lf_packet.as_bytes()).unwrap();
        assert_eq!(
            msg,
            SsdpMessage::Response(SsdpResponse {
                st: DEVICE_SOURCE_1.into(),
                usn: "uuid:999::urn:av-openhome-org:device:Source:1".into(),
                location: "http://10.0.0.5:8080/desc.xml".into(),
                server: None,
                max_age: Some(90),
                identity: SsdpIdentity::default(),
            })
        );

        assert_eq!(format_rfc1123_utc(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(
            format_rfc1123_utc(1_700_000_000),
            "Tue, 14 Nov 2023 22:13:20 GMT"
        );
        let resp = encode_search_response(
            "http://10.0.0.5:8080/desc.xml",
            DEVICE_SOURCE_1,
            "uuid:999::urn:av-openhome-org:device:Source:1",
            "Test/1.0",
            1800,
        );
        assert!(resp.contains("DATE: ") && resp.contains(" GMT\r\n"));

        assert!(decode_ssdp_packet(b"").is_err());
        assert!(decode_ssdp_packet(&[0xff, 0xfe]).is_err());
        assert!(decode_ssdp_packet(b"BOGUS * HTTP/1.1\r\n\r\n").is_err());
        assert!(decode_ssdp_packet(b"M-SEARCH * HTTP/1.1\r\n\r\n").is_err());
        assert!(
            decode_ssdp_packet(b"NOTIFY * HTTP/1.1\r\nNT: x\r\nNTS: ssdp:weird\r\nUSN: u\r\n\r\n")
                .is_err()
        );
    }
}
