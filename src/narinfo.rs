use crate::nixbase32::{decode_hash, HASH_BYTES, HASH_CHARS};

#[derive(Debug, Default, PartialEq)]
pub struct NarInfo {
    pub store_hash: [u8; HASH_BYTES],
    pub url: String,
    pub references: Vec<[u8; HASH_BYTES]>,
    pub deriver: Option<[u8; HASH_BYTES]>,
    pub nar_size: u64,
    pub file_size: u64,
}

fn path_hash(p: &str) -> Option<[u8; HASH_BYTES]> {
    let p = p.strip_prefix("/nix/store/").unwrap_or(p);
    decode_hash(p.as_bytes().get(..HASH_CHARS)?)
}

pub fn parse(input: &str) -> Option<NarInfo> {
    let mut info = NarInfo::default();
    let mut have_path = false;
    for line in input.lines() {
        let (key, value) = match line.split_once(": ") {
            Some(kv) => kv,
            None => continue,
        };
        match key {
            "StorePath" => {
                info.store_hash = path_hash(value)?;
                have_path = true;
            }
            "URL" => info.url = value.to_string(),
            "References" => {
                for r in value.split_ascii_whitespace() {
                    info.references.push(path_hash(r)?);
                }
            }
            "Deriver" => info.deriver = path_hash(value),
            "NarSize" => info.nar_size = value.parse().ok()?,
            "FileSize" => info.file_size = value.parse().ok()?,
            _ => {}
        }
    }
    if !have_path || info.url.is_empty() {
        return None;
    }
    info.references.retain(|r| *r != info.store_hash);
    Some(info)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nixbase32::encode_hash;

    pub const SAMPLE: &str = "\
StorePath: /nix/store/y197hbjm609zzahjqf9kml96l0vfqz9k-hello-2.12.2
URL: nar/1f2mkli9jvyy8kvh75zc1v14bwlwxp6l38rvj7cyjy9ll2ll95dr.nar.zst
Compression: zstd
FileHash: sha256:1f2mkli9jvyy8kvh75zc1v14bwlwxp6l38rvj7cyjy9ll2ll95dr
FileSize: 57433
NarHash: sha256:1p9lhb2vzmnmjy59mfy9x1cnnsp0zqvvzlrgnfsdlyni6cbxxjt5
NarSize: 226504
References: mlvsyhbrbvi6f6q1jm05qmvdbzdi1nvl-glibc-2.40-66 y197hbjm609zzahjqf9kml96l0vfqz9k-hello-2.12.2
Deriver: 91c5cwyv7bkkqbrpsmm2v3ckmr2gaq0k-hello-2.12.2.drv
Sig: cache.nixos.org-1:xxxx
";

    #[test]
    fn parses_sample() {
        let info = parse(SAMPLE).unwrap();
        assert_eq!(
            encode_hash(&info.store_hash),
            "y197hbjm609zzahjqf9kml96l0vfqz9k"
        );
        assert_eq!(info.references.len(), 1);
        assert_eq!(
            encode_hash(&info.references[0]),
            "mlvsyhbrbvi6f6q1jm05qmvdbzdi1nvl"
        );
        assert_eq!(
            encode_hash(&info.deriver.unwrap()),
            "91c5cwyv7bkkqbrpsmm2v3ckmr2gaq0k"
        );
        assert_eq!(info.nar_size, 226504);
        assert_eq!(info.file_size, 57433);
        assert!(info.url.ends_with(".nar.zst"));
    }

    #[test]
    fn rejects_garbage() {
        assert!(parse("hello world").is_none());
        assert!(parse("StorePath: /nix/store/tooshort-x\nURL: nar/x\n").is_none());
    }
}
