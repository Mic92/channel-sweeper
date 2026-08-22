use anyhow::{Context, Result};
use std::io::Read;
use std::path::Path;

/// Reads a text file, transparently decompressing zstd.
pub fn read_text(path: &Path) -> Result<String> {
    let raw = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    match raw.get(..4) {
        Some([0x28, 0xb5, 0x2f, 0xfd]) => {
            let mut text = String::new();
            zstd::Decoder::new(&raw[..])?
                .read_to_string(&mut text)
                .with_context(|| format!("decompressing {}", path.display()))?;
            Ok(text)
        }
        _ => String::from_utf8(raw).with_context(|| format!("{} is not utf-8", path.display())),
    }
}

pub fn urlencode(s: &str, extra_safe: &[u8]) -> String {
    s.bytes()
        .flat_map(|b| {
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) || extra_safe.contains(&b) {
                vec![b as char]
            } else {
                format!("%{b:02X}").chars().collect()
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes() {
        assert_eq!(urlencode("a+b/c", b"/"), "a%2Bb/c");
        assert_eq!(urlencode("a+b/c", b""), "a%2Bb%2Fc");
    }
}
