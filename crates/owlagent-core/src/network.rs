use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use serde::{Deserialize, Serialize};

/// Host ceiling for direct connections. A separate policy controls proxy-owned routing.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrivateNetworkAccess {
    #[default]
    Deny,
    AllowLocal,
}

/// A direct address failed policy. The same address is not eligible for retry.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("direct connection address denied")]
pub struct AddressDenied;

impl PrivateNetworkAccess {
    /// Check one parsed address, including any embedded IPv4 address.
    ///
    /// # Errors
    /// Denies cloud metadata addresses in both modes and non-public unicast in `Deny`.
    pub fn check(self, ip: IpAddr) -> Result<(), AddressDenied> {
        let allowed_v4 = |ip| !metadata_v4(ip) && (self == Self::AllowLocal || public_v4(ip));
        let allowed = match ip {
            IpAddr::V4(ip) => allowed_v4(ip),
            IpAddr::V6(ip) => {
                !METADATA_V6.contains(&ip)
                    && (self == Self::AllowLocal || public_v6(ip))
                    && embedded_v4(ip, allowed_v4)
            }
        };
        if allowed { Ok(()) } else { Err(AddressDenied) }
    }

    /// Check the full DNS answer before any address is eligible for dialing.
    ///
    /// # Errors
    /// Returns `AddressDenied` when any address violates this ceiling.
    pub fn check_resolved(self, addresses: &[SocketAddr]) -> Result<(), AddressDenied> {
        addresses
            .iter()
            .try_for_each(|address| self.check(address.ip()))
    }
}

fn metadata_v4(ip: Ipv4Addr) -> bool {
    matches!(
        ip.octets(),
        [169, 254, 169, 254]
            | [169, 254, 170, 2 | 23]
            | [168, 63, 129, 16]
            | [100, 100, 100, 200]
            | [192, 0, 0, 192]
            | [169, 254, 42, 42]
            | [169, 254, 0, 23]
    )
}

const METADATA_V6: [Ipv6Addr; 4] = [
    Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254),
    Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x23),
    Ipv6Addr::new(0xfd20, 0xce, 0, 0, 0, 0, 0, 0x254),
    Ipv6Addr::new(0xfd00, 0x42, 0, 0, 0, 0, 0, 0x42),
];

fn public_v4(ip: Ipv4Addr) -> bool {
    !matches!(ip.octets(),
        [0 | 10 | 127 | 224..=255, ..]
        | [100, 64..=127, ..]
        | [169, 254, ..]
        | [172, 16..=31, ..]
        | [192, 0, 0, 0..=8 | 11..=255]
        | [192, 0, 2, _]
        | [192, 88, 99, _]
        | [192, 168, ..]
        | [198, 18 | 19, ..]
        | [198, 51, 100, _]
        | [203, 0, 113, _])
}

fn public_v6(ip: Ipv6Addr) -> bool {
    match ip.segments() {
        // Within 2001::/23 only specific assignments are globally reachable.
        segments @ [0x2001, 0..=0x1ff, ..] => matches!(
            segments,
            [0x2001, 1, 0, 0, 0, 0, 0, 1..=3]
                | [0x2001, 3 | 0x20..=0x3f, ..]
                | [0x2001, 4, 0x112, ..]
        ),
        [0x2001, 0xdb8, ..] | [0x2002, ..] | [0x3fff, 0..=0xfff, ..] => false,
        // IPv4-mapped IPv6 and the well-known NAT64 prefix depend on the embedded IPv4.
        [0, 0, 0, 0, 0, 0xffff, _, _]
        | [0x64, 0xff9b, 0, 0, 0, 0, _, _]
        | [0x2000..=0x3fff, ..] => true,
        _ => false,
    }
}

fn embedded_v4(ip: Ipv6Addr, allow: impl Fn(Ipv4Addr) -> bool) -> bool {
    let b = ip.octets();
    let last = || allow(Ipv4Addr::new(b[12], b[13], b[14], b[15]));
    match ip.segments() {
        [0x64, 0xff9b, 1, ..] => {
            // RFC 6052 reserves octet 8 in shorter-prefix address formats.
            last()
                && allow(Ipv4Addr::new(b[6], b[7], b[9], b[10]))
                && allow(Ipv4Addr::new(b[7], b[9], b[10], b[11]))
                && allow(Ipv4Addr::new(b[9], b[10], b[11], b[12]))
        }
        [0x2002, ..] => allow(Ipv4Addr::new(b[2], b[3], b[4], b[5])),
        [0x2001, 0, ..] => {
            allow(Ipv4Addr::new(b[4], b[5], b[6], b[7]))
                && allow(Ipv4Addr::new(!b[12], !b[13], !b[14], !b[15]))
        }
        [0, 0, 0, 0, 0, 0 | 0xffff, _, _]
        | [0x64, 0xff9b, 0, 0, 0, 0, _, _]
        | [_, _, _, _, 0 | 0x0200, 0x5efe, _, _] => last(),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deny_accepts_only_public_unicast() {
        for ip in [
            "127.0.0.1",
            "192.168.2.3",
            "169.254.0.1",
            "239.1.2.3",
            "100.64.0.1",
            "0.0.0.0",
            "192.0.2.1",
            "240.0.0.1",
            "ff02::1",
            "fe80::1",
            "2001:db8::1",
            "::ffff:127.0.0.1",
            "::192.168.0.2",
            "64:ff9b::a00:1",
            "64:ff9b:1:a00:0:100::",
            "2002:c0a8:102::",
            "2001:1:2:3:0:5efe:c0a8:102",
            "2001:0:808:808:0:0:80ff:fffe",
        ] {
            let address = ip.parse().unwrap();
            assert_eq!(
                PrivateNetworkAccess::Deny.check(address),
                Err(AddressDenied),
                "{ip}"
            );
            assert_eq!(
                PrivateNetworkAccess::AllowLocal.check(address),
                Ok(()),
                "{ip}"
            );
        }
        for ip in [
            "8.8.8.8",
            "1.1.1.1",
            "2606:4700:4700::1111",
            "::ffff:8.8.8.8",
            "64:ff9b::8.8.8.8",
        ] {
            assert_eq!(
                PrivateNetworkAccess::Deny.check(ip.parse().unwrap()),
                Ok(()),
                "{ip}"
            );
        }
        let mixed = [
            "8.8.8.8:443".parse().unwrap(),
            "127.0.0.1:443".parse().unwrap(),
        ];
        assert_eq!(
            PrivateNetworkAccess::Deny.check_resolved(&mixed),
            Err(AddressDenied)
        );
    }

    #[test]
    fn metadata_is_denied_even_when_local_access_is_enabled() {
        for ip in [
            "169.254.169.254",
            "169.254.170.2",
            "169.254.170.23",
            "168.63.129.16",
            "100.100.100.200",
            "192.0.0.192",
            "169.254.42.42",
            "169.254.0.23",
            "fd00:ec2::254",
            "fd00:ec2::23",
            "fd20:ce::254",
            "fd00:42::42",
            "::ffff:169.254.170.23",
            "::169.254.169.254",
            "64:ff9b:1::169.254.169.254",
            "2002:a9fe:a9fe::",
            "2001:0:a9fe:a9fe::",
            "2001:1::5efe:a9fe:a9fe",
        ] {
            for access in [PrivateNetworkAccess::Deny, PrivateNetworkAccess::AllowLocal] {
                assert_eq!(
                    access.check(ip.parse().unwrap()),
                    Err(AddressDenied),
                    "{ip}"
                );
            }
        }
    }
}
