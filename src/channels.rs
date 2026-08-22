//! Phase 1: enumerate channel bumps on releases.nixos.org and ingest
//! store-paths.xz outpath lists as roots.

use crate::db::{Db, RootRec};
use crate::nixbase32::{decode_hash, HASH_CHARS};
use anyhow::{bail, Context, Result};
use chrono::DateTime;
use reqwest::Client;
use std::io::Read;
use xz2::read::XzDecoder;

#[derive(Debug, Clone, PartialEq)]
pub struct Bump {
    /// e.g. `nixos/24.05`, `nixos/unstable`, `nixpkgs`
    pub channel: String,
    /// e.g. `nixos-24.05.1234.abcdef`
    pub release: String,
    /// full S3 key of store-paths.xz
    pub key: String,
    /// unix epoch of LastModified
    pub mtime: i64,
}

/// `nixos/24.05/nixos-24.05.1234.abcdef/store-paths.xz` -> Bump
pub fn classify(key: &str, mtime: i64) -> Option<Bump> {
    let rest = key.strip_suffix("/store-paths.xz")?;
    let (channel, release) = rest.rsplit_once('/')?;
    if !(channel.starts_with("nixos/") || channel == "nixpkgs") {
        return None;
    }
    Some(Bump {
        channel: channel.into(),
        release: release.into(),
        key: key.into(),
        mtime,
    })
}

fn xml_field<'a>(chunk: &'a str, tag: &str) -> Option<&'a str> {
    let start = chunk.find(&format!("<{tag}>"))? + tag.len() + 2;
    let end = chunk[start..].find(&format!("</{tag}>"))? + start;
    Some(&chunk[start..end])
}

pub struct ListPage {
    pub entries: Vec<(String, i64)>,
    pub next_token: Option<String>,
}

/// Parses one ListObjectsV2 XML page into (key, mtime) entries.
pub fn parse_list_page(xml: &str) -> Result<ListPage> {
    let mut out = Vec::new();
    for chunk in xml.split("<Contents>").skip(1) {
        let key = xml_field(chunk, "Key").context("missing <Key>")?;
        let lm = xml_field(chunk, "LastModified").context("missing <LastModified>")?;
        let mtime = DateTime::parse_from_rfc3339(lm)
            .with_context(|| format!("bad LastModified {lm}"))?
            .timestamp();
        out.push((key.to_string(), mtime));
    }
    Ok(ListPage {
        entries: out,
        next_token: xml_field(xml, "NextContinuationToken").map(String::from),
    })
}

/// Lists all store-paths.xz bumps via the public S3 list API.
pub async fn list_bumps(client: &Client, base: &str) -> Result<Vec<Bump>> {
    let mut bumps = Vec::new();
    for prefix in ["nixos/", "nixpkgs/"] {
        let mut token: Option<String> = None;
        loop {
            let mut url = format!("{base}/?list-type=2&prefix={prefix}");
            if let Some(t) = &token {
                url.push_str("&continuation-token=");
                url.push_str(&urlencode(t));
            }
            let body = client
                .get(&url)
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            let page = parse_list_page(&body)?;
            bumps.extend(page.entries.iter().filter_map(|(k, m)| classify(k, *m)));
            token = page.next_token;
            if token.is_none() {
                break;
            }
        }
    }
    Ok(bumps)
}

fn urlencode(s: &str) -> String {
    s.bytes()
        .flat_map(|b| {
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                vec![b as char]
            } else {
                format!("%{b:02X}").chars().collect()
            }
        })
        .collect()
}

/// Downloads and ingests one bump's store-paths.xz; returns outpath count.
pub async fn ingest_bump(db: &Db, client: &Client, base: &str, bump: &Bump) -> Result<usize> {
    let root_key = format!("channel/{}/{}", bump.channel, bump.release);
    if let Some(r) = db.root(&root_key)? {
        if r.done {
            return Ok(r.ids.len());
        }
    }
    let url = format!("{base}/{}", bump.key);
    let compressed = client
        .get(&url)
        .send()
        .await?
        .error_for_status()
        .with_context(|| format!("fetching {url}"))?
        .bytes()
        .await?;
    let mut text = String::new();
    XzDecoder::new(compressed.as_ref())
        .read_to_string(&mut text)
        .with_context(|| format!("decompressing {url}"))?;
    let mut ids = Vec::new();
    for line in text.lines().filter(|l| !l.is_empty()) {
        let hash = line
            .strip_prefix("/nix/store/")
            .and_then(|p| p.as_bytes().get(..HASH_CHARS))
            .and_then(decode_hash);
        match hash {
            Some(h) => ids.push(db.intern(&h)?),
            None => bail!("bad store path {line:?} in {url}"),
        }
    }
    ids.sort_unstable();
    ids.dedup();
    db.put_root(
        &root_key,
        &RootRec {
            done: true,
            mtime: bump.mtime,
            ids,
        },
    )?;
    Ok(db.root(&root_key)?.unwrap().ids.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_keys() {
        let b = classify("nixos/24.05/nixos-24.05.1234.abcdef/store-paths.xz", 5).unwrap();
        assert_eq!(b.channel, "nixos/24.05");
        assert_eq!(b.release, "nixos-24.05.1234.abcdef");
        assert!(classify("nixos/24.05/nixos-24.05.1234/src-url", 5).is_none());
        assert!(classify("foo/bar/store-paths.xz", 5).is_none());
        let b = classify("nixpkgs/nixpkgs-26.05pre2/store-paths.xz", 5).unwrap();
        assert_eq!(b.channel, "nixpkgs");
    }

    #[test]
    fn parses_list_xml() {
        let xml = "<ListBucketResult><Contents><Key>nixos/24.05/r1/store-paths.xz</Key>\
                   <LastModified>2024-05-31T12:00:00.000Z</LastModified></Contents>\
                   <NextContinuationToken>abc+/=</NextContinuationToken></ListBucketResult>";
        let page = parse_list_page(xml).unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].0, "nixos/24.05/r1/store-paths.xz");
        assert_eq!(page.entries[0].1, 1717156800);
        assert_eq!(page.next_token.as_deref(), Some("abc+/="));
    }
}
