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
