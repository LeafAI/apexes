//! Bind-time admission for a directly published durable event stream.
//!
//! Broker configuration is a point-in-time observation. These checks do not
//! establish exclusive ownership, prevent later reconfiguration, or prove
//! historical completeness.
use crate::durable::DurableScope;
use async_nats::jetstream::stream::{Config, DiscardPolicy, RetentionPolicy, StorageType};
use std::time::Duration;

/// Match a concrete producer subject against a NATS subscription pattern.
/// A terminal '>' consumes one or more tokens, '*' consumes exactly one.
/// Refuse malformed patterns, even if a prefix would otherwise match.
fn subject_matches(pattern: &str, subject: &str) -> bool {
    let mut actual = subject.split('.');
    let mut parts = pattern.split('.').peekable();
    while let Some(part) = parts.next() {
        if part.is_empty() || part.chars().any(char::is_whitespace) {
            return false;
        }
        if part == ">" {
            return parts.peek().is_none() && actual.next().is_some();
        }
        if part != "*" && part.contains(['*', '>']) {
            return false;
        }
        let Some(token) = actual.next() else {
            return false;
        };
        if part != "*" && part != token {
            return false;
        }
    }
    actual.next().is_none()
}

pub(super) fn validate_stream(config: &Config, scope: &DurableScope) -> Result<(), String> {
    if config.name != scope.stream()
        || config.storage != StorageType::File
        || config.retention != RetentionPolicy::Limits
        || config.discard != DiscardPolicy::New
        || config.no_ack
        || config.max_messages <= 0
        || config.max_bytes <= 0
        || config.max_age.is_zero()
    {
        return Err("incompatible durable stream configuration".into());
    }
    // A finite subject limit can evict the oldest message of that subject
    // independently of the stream-level discard-new setting.
    if config.max_messages_per_subject > 0 && !config.discard_new_per_subject {
        return Err("durable stream permits per-subject eviction".into());
    }
    // Directly published producer bytes must not be rewritten, imported
    // from another stream, or destructively replaced via a rollup header.
    if config.allow_rollup
        || config.mirror.is_some()
        || config
            .sources
            .as_ref()
            .is_some_and(|sources| !sources.is_empty())
        || config.subject_transform.is_some()
    {
        return Err("incompatible durable stream ingestion policy".into());
    }
    let subject = scope.subject();
    if !config
        .subjects
        .iter()
        .any(|pattern| subject_matches(pattern, &subject))
    {
        return Err("durable stream does not cover producer subject".into());
    }
    Ok(())
}

/// A pull request uses timeout minus one second for broker expiry. A smaller
/// finite configured maximum cannot accept that request. Zero is unlimited.
pub(super) fn compatible_pull_expiry(max_expires: Duration, timeout: Duration) -> bool {
    timeout
        .checked_sub(Duration::from_secs(1))
        .is_some_and(|requested| max_expires.is_zero() || requested <= max_expires)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::Venue;

    fn scope() -> DurableScope {
        DurableScope::new(
            "MARKET".into(),
            "feed-a".into(),
            Venue::Binance,
            "BTCUSDT".into(),
        )
        .unwrap()
    }

    fn config() -> Config {
        Config {
            name: "MARKET".into(),
            subjects: vec!["apexes.market.v1.feed-a".into()],
            storage: StorageType::File,
            discard: DiscardPolicy::New,
            retention: RetentionPolicy::Limits,
            max_messages: 100,
            max_bytes: 1024 * 1024,
            max_age: Duration::from_secs(60),
            max_messages_per_subject: -1,
            ..Default::default()
        }
    }

    #[test]
    fn literal_and_wildcard_match_table() {
        let subject = "apexes.market.v1.feed-a";
        for pattern in [
            subject,
            "apexes.market.v1.*",
            "apexes.market.*.feed-a",
            "apexes.*.v1.*",
            "*.*.*.*",
            ">",
            "apexes.>",
            "apexes.market.>",
            "apexes.market.v1.>",
            "*.market.>",
        ] {
            assert!(subject_matches(pattern, subject), "{pattern}");
        }
        for pattern in [
            "",
            "apexes",
            "apexes.market.v1",
            "apexes.market.v1.feed-b",
            "apexes.market.v1.feed-a.>",
            "apexes.market.v1.*.>",
            "apexes.market.v1.*.*",
            "apexes.market.v1.feed-*",
            "apexes.market.>.feed-a",
            "apexes.market.>.>",
            "apexes.market..feed-a",
            "apexes.market.v1.feed-a.",
            ".apexes.market.v1.feed-a",
            "apexes. market.v1.feed-a",
            "APEXES.market.v1.feed-a",
            "apexes.market.v2.>",
        ] {
            assert!(!subject_matches(pattern, subject), "{pattern}");
        }
    }

    #[test]
    fn coverage_is_not_limited_to_a_dedicated_single_subject() {
        let scope = scope();
        for subjects in [
            vec!["apexes.market.v1.feed-a", "apexes.market.v1.feed-b"],
            vec!["apexes.market.v1.*", "unrelated.>"],
            vec!["apexes.market.>", "other"],
        ] {
            let mut config = config();
            config.subjects = subjects.into_iter().map(str::to_owned).collect();
            assert!(validate_stream(&config, &scope).is_ok());
        }
        for subjects in [
            vec![],
            vec!["apexes.market.v1.feed-b"],
            vec!["apexes.market.v2.>"],
        ] {
            let mut config = config();
            config.subjects = subjects.into_iter().map(str::to_owned).collect();
            assert!(validate_stream(&config, &scope).is_err());
        }
    }

    #[test]
    fn original_stream_contract_remains_required() {
        let scope = scope();
        assert!(validate_stream(&config(), &scope).is_ok());
        let mutations: [fn(&mut Config); 8] = [
            |c| c.name = "OTHER".into(),
            |c| c.storage = StorageType::Memory,
            |c| c.retention = RetentionPolicy::WorkQueue,
            |c| c.retention = RetentionPolicy::Interest,
            |c| c.discard = DiscardPolicy::Old,
            |c| c.no_ack = true,
            |c| c.max_messages = -1,
            |c| c.max_bytes = -1,
        ];
        for mutate in mutations {
            let mut config = config();
            mutate(&mut config);
            assert!(validate_stream(&config, &scope).is_err());
        }
        let mut c = config();
        c.max_age = Duration::ZERO;
        assert!(validate_stream(&c, &scope).is_err());
    }

    #[test]
    fn per_subject_capacity_requires_explicit_new_refusal() {
        let scope = scope();
        for cap in [-1, 0, 1, 10, i64::MAX] {
            for discard in [false, true] {
                let mut c = config();
                c.max_messages_per_subject = cap;
                c.discard_new_per_subject = discard;
                assert_eq!(validate_stream(&c, &scope).is_ok(), cap <= 0 || discard);
            }
        }
    }

    #[test]
    fn destructive_and_indirect_ingestion_refused() {
        use async_nats::jetstream::stream::{Source, SubjectTransform};
        let scope = scope();
        let mut c = config();
        c.allow_rollup = true;
        assert!(validate_stream(&c, &scope).is_err());
        c.allow_rollup = false;
        c.mirror = Some(Source {
            name: "OTHER".into(),
            ..Default::default()
        });
        assert!(validate_stream(&c, &scope).is_err());
        c.mirror = None;
        c.sources = Some(vec![Source {
            name: "OTHER".into(),
            ..Default::default()
        }]);
        assert!(validate_stream(&c, &scope).is_err());
        c.sources = Some(vec![]);
        assert!(validate_stream(&c, &scope).is_ok());
        c.subject_transform = Some(SubjectTransform {
            source: "other.*".into(),
            destination: "apexes.market.v1.{{wildcard(1)}}".into(),
        });
        assert!(validate_stream(&c, &scope).is_err());
    }

    #[test]
    fn pull_expiry_bound_exact_or_unlimited() {
        for seconds in 2..=30 {
            let timeout = Duration::from_secs(seconds);
            let boundary = timeout - Duration::from_secs(1);
            assert!(compatible_pull_expiry(Duration::ZERO, timeout));
            assert!(compatible_pull_expiry(boundary, timeout));
            assert!(compatible_pull_expiry(
                boundary + Duration::from_nanos(1),
                timeout
            ));
            assert!(!compatible_pull_expiry(
                boundary - Duration::from_nanos(1),
                timeout
            ));
        }
        assert!(!compatible_pull_expiry(Duration::ZERO, Duration::ZERO));
    }
}
