//! Exact compact JSON byte admission without allocating the encoded payload.
use crate::checkpoint::CheckpointError;
use serde::Serialize;
use std::io::{self, Write};

struct Counter {
    remaining: usize,
    exceeded: bool,
}

impl Write for Counter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Some(remaining) = self.remaining.checked_sub(bytes.len()) {
            self.remaining = remaining;
            Ok(bytes.len())
        } else {
            self.exceeded = true;
            Err(io::Error::other("checkpoint byte budget exceeded"))
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn encoded_len(value: &impl Serialize, limit: usize) -> Result<usize, CheckpointError> {
    let mut counter = Counter {
        remaining: limit,
        exceeded: false,
    };
    serde_json::to_writer(&mut counter, value).map_err(|_| {
        if counter.exceeded {
            CheckpointError::TooLarge
        } else {
            CheckpointError::Payload
        }
    })?;
    Ok(limit - counter.remaining)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_compact_json_lengths_include_escaping_and_utf8() {
        for value in [
            serde_json::json!({}),
            serde_json::json!(["", "a", "😀", "\\", "\n", "\u{0000}", "\""]),
            serde_json::json!({"negative":-1,"zero":0,"large":u64::MAX}),
        ] {
            let size = serde_json::to_vec(&value).unwrap().len();
            assert_eq!(encoded_len(&value, size).unwrap(), size);
            assert_eq!(
                encoded_len(&value, size - 1),
                Err(CheckpointError::TooLarge)
            );
            assert_eq!(encoded_len(&value, size + 1).unwrap(), size);
        }
    }

    #[test]
    fn serialization_error_distinct_from_capacity() {
        struct Refusal;
        impl Serialize for Refusal {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("fixture refused"))
            }
        }
        assert_eq!(encoded_len(&Refusal, 1), Err(CheckpointError::Payload));
    }
}
