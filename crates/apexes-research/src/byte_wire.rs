//! Fast, deliberately narrow decoder for the canonical trailing JSON byte
//! arrays emitted by the historical artifact and receipt writers. Any spelling
//! outside this subset is delegated to the existing serde compatibility path.

const MAX_HEADER: usize = 2 * 1024 * 1024;

/// Return the exact empty-array skeleton and decoded bytes, but only for the
/// canonical numeric array grammar. The caller must independently compare the
/// skeleton with its typed canonical serialization before trusting this result.
/// Never interpret a marker inside an escaped string as structural JSON.
pub(crate) fn split_tail(
    wire: &[u8],
    marker: &[u8],
    max_bytes: usize,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let body = wire.strip_suffix(b"]}")?;
    let scan = &body[..body.len().min(MAX_HEADER)];
    let position = scan.windows(marker.len()).position(|w| w == marker)?;
    let end = position.checked_add(marker.len())?;
    let tail = body.get(end..)?;
    let bytes = decode_array(tail, max_bytes)?;
    let mut skeleton = Vec::with_capacity(end + 2);
    skeleton.extend_from_slice(&body[..end]);
    skeleton.extend_from_slice(b"]}");
    Some((skeleton, bytes))
}

fn decode_array(mut tail: &[u8], max_bytes: usize) -> Option<Vec<u8>> {
    // The grammar uses one to three digits per byte and a single comma.
    // Reserve a conservative lower bound; never reserve more than the limit.
    if tail.len() > max_bytes.saturating_mul(4) {
        return None;
    }
    let mut bytes = Vec::with_capacity((tail.len() / 4 + 1).min(max_bytes));
    if tail.is_empty() {
        return Some(bytes);
    }
    loop {
        if bytes.len() == max_bytes {
            return None;
        }
        let (&first, rest) = tail.split_first()?;
        if !first.is_ascii_digit() {
            return None;
        }
        let mut value = u16::from(first - b'0');
        tail = rest;
        if let Some(&second) = tail.first().filter(|b| b.is_ascii_digit()) {
            if first == b'0' {
                return None;
            }
            value = value * 10 + u16::from(second - b'0');
            tail = &tail[1..];
            if let Some(&third) = tail.first().filter(|b| b.is_ascii_digit()) {
                value = value * 10 + u16::from(third - b'0');
                tail = &tail[1..];
            }
        }
        bytes.push(u8::try_from(value).ok()?);
        match tail.split_first() {
            None => return Some(bytes),
            Some((b',', rest)) if !rest.is_empty() => tail = rest,
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_byte_values_and_boundaries_match_serde() {
        for bytes in [
            vec![],
            vec![0],
            vec![9, 10, 99, 100, 255],
            (0..=255).collect(),
            (0..=255).rev().cycle().take(65539).collect(),
        ] {
            let encoded = serde_json::to_vec(&bytes).unwrap();
            let tail = &encoded[1..encoded.len() - 1];
            assert_eq!(decode_array(tail, bytes.len()), Some(bytes.clone()));
            if !bytes.is_empty() {
                assert_eq!(decode_array(tail, bytes.len() - 1), None);
            }
        }
    }

    #[test]
    fn canonical_subset_refuses_ambiguous_and_invalid_numbers() {
        for tail in [
            "00", "01", "000", "256", "999", "1000", "-0", "-1", "+1", "1.0", "1e0", "1E+0",
            "true", "null", "[]", "{}", "\"1\"", " 1", "1 ", "1, 2", "1 ,2", "1,", ",1", "1,,2",
            "1\n", "1,2,256", "255,000", "１", "1\0", "1\r",
        ] {
            assert_eq!(decode_array(tail.as_bytes(), 100), None, "{tail:?}");
        }
    }

    #[test]
    fn tail_split_requires_exact_suffix_and_bounded_prefix() {
        let marker = b"\"content\":[";
        let (header, bytes) = split_tail(br#"{"content":[0,255]}"#, marker, 2).unwrap();
        assert_eq!(header, br#"{"content":[]}"#);
        assert_eq!(bytes, [0, 255]);
        for input in [
            br#"{"content":[0,255]} "#.as_slice(),
            br#"{"content":[0,255],"extra":true}"#,
            br#"{"content":[0,255]"#,
            br#"{"content":[0,255]}{}"#,
            br#"{"other":[0,255]}"#,
        ] {
            assert!(split_tail(input, marker, 10).is_none());
        }
        let mut large = vec![b'x'; MAX_HEADER];
        large.extend_from_slice(br#""content":[1]}"#);
        assert!(split_tail(&large, marker, 10).is_none());
    }

    #[test]
    fn deterministic_mixed_inputs_match_oracle() {
        let mut state = 0x123456789abcdef0u64;
        for count in [1, 2, 3, 4, 15, 16, 17, 255, 256, 257, 4097, 131071] {
            let bytes: Vec<u8> = (0..count)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state as u8
                })
                .collect();
            let encoded = serde_json::to_vec(&bytes).unwrap();
            let interior = &encoded[1..encoded.len() - 1];
            assert_eq!(decode_array(interior, count), Some(bytes));
            assert_eq!(decode_array(interior, count - 1), None);
        }
    }
}
