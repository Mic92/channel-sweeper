//! Retention policy (PLAN.md §1): rolling window for all channels plus the
//! final bump of every versioned release, forever.

use crate::channels::Bump;
use std::collections::{HashMap, HashSet};

/// `nixos/24.05`, `nixos/24.05-small`, `nixpkgs/24.05-darwin` — but not
/// `nixos/unstable`, `nixpkgs`.
pub fn is_release_channel(channel: &str) -> bool {
    channel
        .strip_prefix("nixos/")
        .or_else(|| channel.strip_prefix("nixpkgs/"))
        .is_some_and(|v| v.starts_with(|c: char| c.is_ascii_digit()))
}

/// Returns the keys of bumps to keep as roots.
pub fn kept(bumps: &[Bump], now: i64, window_secs: i64) -> HashSet<String> {
    let mut keep: HashSet<String> = bumps
        .iter()
        .filter(|b| b.mtime >= now - window_secs)
        .map(|b| b.key.clone())
        .collect();
    let mut last: HashMap<&str, &Bump> = HashMap::new();
    for b in bumps {
        if is_release_channel(&b.channel) {
            let e = last.entry(&b.channel).or_insert(b);
            if b.mtime > e.mtime {
                *e = b;
            }
        }
    }
    keep.extend(last.into_values().map(|b| b.key.clone()));
    keep
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bump(channel: &str, release: &str, mtime: i64) -> Bump {
        Bump {
            channel: channel.into(),
            release: release.into(),
            key: format!("{channel}/{release}/store-paths.xz"),
            mtime,
        }
    }

    const YEAR: i64 = 365 * 24 * 3600;

    #[test]
    fn keeps_window_and_final_bumps() {
        let now = 100 * YEAR;
        let bumps = vec![
            bump("nixos/13.10", "nixos-13.10.100", now - 50 * YEAR),
            bump("nixos/13.10", "nixos-13.10.200", now - 49 * YEAR),
            bump("nixos/unstable", "nixos-14.02pre", now - 49 * YEAR),
            bump("nixos/unstable", "nixos-26.05pre1", now - 1),
            bump("nixpkgs", "nixpkgs-26.05pre2", now - YEAR),
            bump("nixos/25.05", "nixos-25.05.100", now - YEAR / 2),
            bump("nixos/25.05", "nixos-25.05.200", now - YEAR / 4),
        ];
        let k = kept(&bumps, now, 2 * YEAR);
        // final bump of ancient release kept, non-final dropped
        assert!(k.contains("nixos/13.10/nixos-13.10.200/store-paths.xz"));
        assert!(!k.contains("nixos/13.10/nixos-13.10.100/store-paths.xz"));
        // old unstable ages out, recent unstable kept
        assert!(!k.contains("nixos/unstable/nixos-14.02pre/store-paths.xz"));
        assert!(k.contains("nixos/unstable/nixos-26.05pre1/store-paths.xz"));
        assert!(k.contains("nixpkgs/nixpkgs-26.05pre2/store-paths.xz"));
        // in-window release: all bumps kept
        assert_eq!(
            k.iter().filter(|k| k.starts_with("nixos/25.05/")).count(),
            2
        );
    }

    #[test]
    fn release_channel_detection() {
        assert!(is_release_channel("nixos/24.05"));
        assert!(is_release_channel("nixos/24.05-small"));
        assert!(!is_release_channel("nixos/unstable"));
        assert!(!is_release_channel("nixos/unstable-small"));
        assert!(!is_release_channel("nixpkgs"));
        assert!(is_release_channel("nixpkgs/24.05-darwin"));
    }
}
