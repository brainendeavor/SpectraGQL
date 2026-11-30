use std::net::IpAddr;
use anyhow::{Result, bail};

/// A pre-compiled IPv4 or IPv6 CIDR rule for zero-allocation bitwise matching on the hot path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CidrRule {
    V4 { network: u32, mask: u32 },
    V6 { network: u128, mask: u128 },
}

impl CidrRule {
    /// Parses a single IP address ("127.0.0.1", "::1") or CIDR range ("10.0.0.0/8", "fd00::/8").
    pub fn parse(entry: &str) -> Result<Self> {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            bail!("CIDR entry cannot be empty");
        }

        if let Some((net_str, prefix_str)) = trimmed.split_once('/') {
            let prefix_len: u32 = prefix_str
                .trim()
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid CIDR prefix length in '{}'", trimmed))?;

            let addr: IpAddr = net_str
                .trim()
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid IP address in CIDR '{}'", trimmed))?;

            match addr {
                IpAddr::V4(v4) => {
                    if prefix_len > 32 {
                        bail!("IPv4 CIDR prefix length {} exceeds 32 in '{}'", prefix_len, trimmed);
                    }
                    let mask = if prefix_len == 0 {
                        0u32
                    } else {
                        !0u32 << (32 - prefix_len)
                    };
                    let network = u32::from(v4) & mask;
                    Ok(Self::V4 { network, mask })
                }
                IpAddr::V6(v6) => {
                    if prefix_len > 128 {
                        bail!("IPv6 CIDR prefix length {} exceeds 128 in '{}'", prefix_len, trimmed);
                    }
                    let mask = if prefix_len == 0 {
                        0u128
                    } else {
                        !0u128 << (128 - prefix_len)
                    };
                    let network = u128::from(v6) & mask;
                    Ok(Self::V6 { network, mask })
                }
            }
        } else {
            let addr: IpAddr = trimmed
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid IP address '{}'", trimmed))?;
            match addr {
                IpAddr::V4(v4) => Ok(Self::V4 {
                    network: u32::from(v4),
                    mask: !0u32,
                }),
                IpAddr::V6(v6) => Ok(Self::V6 {
                    network: u128::from(v6),
                    mask: !0u128,
                }),
            }
        }
    }

    #[inline]
    pub fn matches(&self, ip: &IpAddr) -> bool {
        match (*self, *ip) {
            (Self::V4 { network, mask }, IpAddr::V4(v4)) => (u32::from(v4) & mask) == network,
            (Self::V6 { network, mask }, IpAddr::V6(v6)) => (u128::from(v6) & mask) == network,
            // Support IPv4-mapped IPv6 addresses (e.g. ::ffff:10.0.0.1) against IPv4 CIDRs
            (Self::V4 { network, mask }, IpAddr::V6(v6)) => {
                if let Some(mapped) = v6.to_ipv4_mapped() {
                    (u32::from(mapped) & mask) == network
                } else {
                    false
                }
            }
            _ => false,
        }
    }
}

/// Pre-compiled CIDR allowlist evaluated via bitwise integer masks with zero hot-path allocations.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CidrAllowlist {
    rules: Vec<CidrRule>,
}

impl CidrAllowlist {
    /// Compiles a list of IP/CIDR strings into a `CidrAllowlist`. Fails fast on invalid entries.
    pub fn compile(entries: &[String]) -> Result<Self> {
        let mut rules = Vec::with_capacity(entries.len());
        for entry in entries {
            let trimmed = entry.trim();
            if trimmed.is_empty() {
                continue;
            }
            rules.push(CidrRule::parse(trimmed)?);
        }
        Ok(Self { rules })
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.rules.len()
    }

    /// Returns `true` if `ip` matches any compiled rule.
    #[inline]
    pub fn matches(&self, ip: &IpAddr) -> bool {
        self.rules.iter().any(|rule| rule.matches(ip))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cidr_allowlist_ipv4_and_ipv6() {
        let list = CidrAllowlist::compile(&[
            "127.0.0.1".to_string(),
            "10.0.0.0/8".to_string(),
            "192.168.1.0/24".to_string(),
            "::1".to_string(),
            "fd00::/8".to_string(),
        ])
        .expect("CIDR list should compile");

        assert_eq!(list.len(), 5);
        assert!(list.matches(&"127.0.0.1".parse().unwrap()));
        assert!(!list.matches(&"127.0.0.2".parse().unwrap()));
        assert!(list.matches(&"10.42.99.1".parse().unwrap()));
        assert!(list.matches(&"192.168.1.254".parse().unwrap()));
        assert!(!list.matches(&"192.168.2.1".parse().unwrap()));
        assert!(list.matches(&"::1".parse().unwrap()));
        assert!(list.matches(&"fd12:3456::1".parse().unwrap()));
        assert!(!list.matches(&"fe80::1".parse().unwrap()));

        // IPv4-mapped IPv6 matches IPv4 CIDR
        assert!(list.matches(&"::ffff:10.1.2.3".parse().unwrap()));
        assert!(!list.matches(&"::ffff:203.0.113.5".parse().unwrap()));
    }

    #[test]
    fn test_cidr_wildcards_and_errors() {
        let any_v4 = CidrAllowlist::compile(&["0.0.0.0/0".to_string()]).unwrap();
        assert!(any_v4.matches(&"203.0.113.99".parse().unwrap()));

        let any_v6 = CidrAllowlist::compile(&["::/0".to_string()]).unwrap();
        assert!(any_v6.matches(&"2001:db8::1".parse().unwrap()));

        assert!(CidrAllowlist::compile(&["10.0.0.0/33".to_string()]).is_err());
        assert!(CidrAllowlist::compile(&["fd00::/129".to_string()]).is_err());
        assert!(CidrAllowlist::compile(&["not-an-ip/24".to_string()]).is_err());
        assert!(CidrAllowlist::compile(&["10.0.0.0/abc".to_string()]).is_err());
    }
}
