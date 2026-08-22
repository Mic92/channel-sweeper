//! LEB128 varint + delta encoding for sorted u64 id lists.

pub fn write_u64(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

pub fn read_u64(input: &[u8], pos: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    let mut shift = 0;
    loop {
        let b = *input.get(*pos)?;
        *pos += 1;
        v |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Some(v);
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
}

pub fn encode_sorted(ids: &[u64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(ids.len() * 2);
    let mut prev = 0;
    for &id in ids {
        debug_assert!(id >= prev);
        write_u64(&mut out, id - prev);
        prev = id;
    }
    out
}

pub fn decode_sorted(data: &[u8]) -> Option<Vec<u64>> {
    let mut out = Vec::new();
    let mut pos = 0;
    let mut prev = 0;
    while pos < data.len() {
        prev += read_u64(data, &mut pos)?;
        out.push(prev);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let ids = vec![0, 1, 127, 128, 300_000_000, 300_000_050, u64::MAX];
        let enc = encode_sorted(&ids);
        assert_eq!(decode_sorted(&enc).unwrap(), ids);
        assert!(enc.len() < ids.len() * 10);
    }

    #[test]
    fn empty() {
        assert_eq!(
            decode_sorted(&encode_sorted(&[])).unwrap(),
            Vec::<u64>::new()
        );
    }
}
