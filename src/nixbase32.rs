//! Nix's base32 alphabet/bit-order (see nix/src/libutil/hash.cc).

const ALPHABET: &[u8; 32] = b"0123456789abcdfghijklmnpqrsvwxyz";

const INVALID: u8 = 255;
const fn reverse_table() -> [u8; 256] {
    let mut t = [INVALID; 256];
    let mut i = 0;
    while i < 32 {
        t[ALPHABET[i] as usize] = i as u8;
        i += 1;
    }
    t
}
static REVERSE: [u8; 256] = reverse_table();

pub const HASH_CHARS: usize = 32;
pub const HASH_BYTES: usize = 20;

pub fn decode(s: &[u8], out: &mut [u8]) -> Option<()> {
    if s.len() != (out.len() * 8).div_ceil(5) {
        return None;
    }
    out.fill(0);
    for n in 0..s.len() {
        let digit = REVERSE[s[s.len() - n - 1] as usize];
        if digit == INVALID {
            return None;
        }
        let b = n * 5;
        let i = b / 8;
        let j = b % 8;
        out[i] |= digit << j;
        if j > 3 {
            let carry = digit >> (8 - j);
            if i + 1 < out.len() {
                out[i + 1] |= carry;
            } else if carry != 0 {
                return None;
            }
        }
    }
    Some(())
}

pub fn decode_hash(s: &[u8]) -> Option<[u8; HASH_BYTES]> {
    if s.len() != HASH_CHARS {
        return None;
    }
    let mut out = [0u8; HASH_BYTES];
    decode(s, &mut out)?;
    Some(out)
}

pub const SHA256_CHARS: usize = 52;

pub fn decode_sha256(s: &[u8]) -> Option<[u8; 32]> {
    if s.len() != SHA256_CHARS {
        return None;
    }
    let mut out = [0u8; 32];
    decode(s, &mut out)?;
    Some(out)
}

pub fn encode(hash: &[u8]) -> String {
    let chars = (hash.len() * 8).div_ceil(5);
    let mut s = String::with_capacity(chars);
    for n in (0..chars).rev() {
        let b = n * 5;
        let i = b / 8;
        let j = b % 8;
        let c = hash.get(i).map_or(0, |&x| x >> j) as u16
            | hash.get(i + 1).map_or(0, |&x| (x as u16) << (8 - j));
        s.push(ALPHABET[(c & 0x1f) as usize] as char);
    }
    s
}

pub fn encode_hash(hash: &[u8; HASH_BYTES]) -> String {
    encode(hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_known_hash() {
        let h = b"y197hbjm609zzahjqf9kml96l0vfqz9k";
        let decoded = decode_hash(h).unwrap();
        assert_eq!(encode_hash(&decoded).as_bytes(), h);
    }

    #[test]
    fn rejects_bad_input() {
        assert!(decode_hash(b"short").is_none());
        assert!(decode_hash(b"e197hbjm609zzahjqf9kml96l0vfqz9k").is_none());
    }

    #[test]
    fn all_zero() {
        let decoded = decode_hash(b"00000000000000000000000000000000").unwrap();
        assert_eq!(decoded, [0u8; 20]);
    }

    #[test]
    fn decodes_sha256_filehash() {
        let h = b"1f2mkli9jvyy8kvh75zc1v14bwlwxp6l38rvj7cyjy9ll2ll95dr";
        assert!(decode_sha256(h).is_some());
        assert!(decode_sha256(b"tooshort").is_none());
    }

    #[test]
    fn max_value_roundtrips() {
        let h = b"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz";
        assert_eq!(encode_hash(&decode_hash(h).unwrap()).as_bytes(), h);
    }
}
