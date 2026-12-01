//! Bound canonical JSON output during serialization, rather than after
//! allocating a potentially oversized evidence document.
use serde::Serialize;
use std::io::{self, Write};

pub(crate) enum EncodeError {
    Capacity,
    Encoding,
}

struct Limited {
    bytes: Vec<u8>,
    maximum: usize,
    exceeded: bool,
}

impl Write for Limited {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.maximum.saturating_sub(self.bytes.len()) {
            self.exceeded = true;
            return Err(io::Error::other("evidence encoding capacity"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn encode<T: Serialize + ?Sized>(
    value: &T,
    maximum: usize,
) -> Result<Vec<u8>, EncodeError> {
    let mut writer = Limited {
        bytes: Vec::new(),
        maximum,
        exceeded: false,
    };
    serde_json::to_writer(&mut writer, value).map_err(|_| {
        if writer.exceeded {
            EncodeError::Capacity
        } else {
            EncodeError::Encoding
        }
    })?;
    Ok(writer.bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_capacity_and_canonical_bytes() {
        let value = vec!["escaped\ntext", "日本語", "more"];
        let expected = serde_json::to_vec(&value).unwrap();
        assert!(matches!(
            encode(&value, expected.len() - 1),
            Err(EncodeError::Capacity)
        ));
        assert!(matches!(encode(&value, 0), Err(EncodeError::Capacity)));
        assert_eq!(encode(&value, expected.len()).ok(), Some(expected));
    }

    #[test]
    fn oversized_chunk_does_not_enter_buffer() {
        let mut writer = Limited {
            bytes: vec![1, 2],
            maximum: 4,
            exceeded: false,
        };
        assert!(writer.write(&[3, 4, 5]).is_err());
        assert_eq!(writer.bytes, vec![1, 2]);
        assert!(writer.exceeded);
    }
}
