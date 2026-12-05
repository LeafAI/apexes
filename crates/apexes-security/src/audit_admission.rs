//! Bounded JSONL append admission. Validates the final record only on
//! reopen; it is not a full audit review or protection from hostile writers.

use crate::MAX_ACTOR_NAME_LEN;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
};

/// Include the terminating LF in the limit. Compatible with offline audit review.
pub const MAX_AUDIT_RECORD_BYTES: usize = 4096;
const MAX_ACTION_LEN: usize = 256;

fn text(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

#[derive(Serialize)]
struct Record<'a> {
    ts: String,
    actor: &'a str,
    action: &'a str,
    detail: &'a Value,
}

struct BoundedLine(Vec<u8>);

impl Write for BoundedLine {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > (MAX_AUDIT_RECORD_BYTES - 1).saturating_sub(self.0.len()) {
            return Err(io::Error::other("audit record exceeds byte budget"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn encode(actor: &str, action: &str, detail: &Value) -> io::Result<Vec<u8>> {
    if !text(actor, MAX_ACTOR_NAME_LEN) || !text(action, MAX_ACTION_LEN) {
        return Err(io::Error::other("invalid audit actor or action"));
    }
    // Avoid serializing deeply nested direct caller values recursively.
    // The budget also avoids walking enormous containers before encoding.
    let mut todo = vec![(detail, 0)];
    let mut count = 0;
    while let Some((value, depth)) = todo.pop() {
        count += 1;
        if depth > 32 || count > MAX_AUDIT_RECORD_BYTES {
            return Err(io::Error::other("audit detail exceeds structure budget"));
        }
        match value {
            Value::Array(items) => {
                if items.len() > MAX_AUDIT_RECORD_BYTES.saturating_sub(todo.len()) {
                    return Err(io::Error::other("audit detail exceeds structure budget"));
                }
                todo.extend(items.iter().map(|item| (item, depth + 1)));
            }
            Value::Object(items) => {
                if items.len() > MAX_AUDIT_RECORD_BYTES.saturating_sub(todo.len()) {
                    return Err(io::Error::other("audit detail exceeds structure budget"));
                }
                todo.extend(items.values().map(|item| (item, depth + 1)));
            }
            _ => {}
        }
    }
    let mut line = BoundedLine(Vec::new());
    serde_json::to_writer(
        &mut line,
        &Record {
            ts: Utc::now().to_rfc3339(),
            actor,
            action,
            detail,
        },
    )
    .map_err(|_| io::Error::other("audit record encoding or byte budget exceeded"))?;
    line.0.push(b'\n');
    Ok(line.0)
}

// Raw detail is required even when it is null. Do not silently coerce an
// incomplete record into a valid record; the role-specific offline reviewers
// still enforce detail schemas, duplicate keys and their own full-file limits.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tail<'a> {
    ts: &'a str,
    actor: String,
    action: String,
    #[serde(borrow)]
    detail: &'a RawValue,
}

fn check_record(bytes: &[u8]) -> io::Result<()> {
    let invalid = || io::Error::other("audit tail requires reconciliation");
    if !bytes.starts_with(b"{")
        || !bytes.ends_with(b"}")
        || bytes.len() >= MAX_AUDIT_RECORD_BYTES
        || bytes.contains(&b'\r')
    {
        return Err(invalid());
    }
    let tail: Tail<'_> = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    if !text(&tail.actor, MAX_ACTOR_NAME_LEN)
        || !text(&tail.action, MAX_ACTION_LEN)
        || DateTime::parse_from_rfc3339(tail.ts).is_err()
    {
        return Err(invalid());
    }
    // Parse the bounded nested value too (RawValue by itself only checks
    // token syntax, not the normal parser recursion and numeric bounds).
    let _: Value = serde_json::from_str(tail.detail.get()).map_err(|_| invalid())?;
    Ok(())
}

pub(crate) fn require_length(file: &File, expected: u64) -> io::Result<()> {
    if file.metadata()?.len() != expected {
        return Err(io::Error::other("audit length changed outside writer"));
    }
    Ok(())
}

/// Read at most one bounded final line plus the preceding LF. Earlier
/// records must be independently reviewed; this is deliberately O(1) in
/// log length. Require a final newline, rather than truncating torn bytes.
pub(crate) fn validate_tail(mut file: &File) -> io::Result<u64> {
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(0);
    }
    let size = len.min(MAX_AUDIT_RECORD_BYTES as u64 + 1) as usize;
    let mut tail = vec![0; size];
    file.seek(SeekFrom::Start(len - size as u64))?;
    file.read_exact(&mut tail)?;
    let Some(body) = tail.strip_suffix(b"\n") else {
        return Err(io::Error::other(
            "unterminated audit tail requires reconciliation",
        ));
    };
    let last = match body.iter().rposition(|b| *b == b'\n') {
        Some(index) => &body[index + 1..],
        None if len == size as u64 => body,
        None => return Err(io::Error::other("audit tail exceeds byte budget")),
    };
    check_record(last)?;
    require_length(file, len)?;
    Ok(len)
}
