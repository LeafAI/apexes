use super::*;
use apexes_core::{MarketEvent, TradeEvent, Venue};
use rust_decimal_macros::dec;

fn prepared() -> PreparedEvent {
    crate::durable::DurableScope::new(
        "MARKET".into(),
        "feed".into(),
        Venue::Binance,
        "BTCUSDT".into(),
    )
    .unwrap()
    .prepare(
        1,
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(0.1),
            side: None,
            trade_id: Some("one".into()),
            timestamp: chrono::DateTime::from_timestamp(1700000000, 0).unwrap(),
        }),
    )
    .unwrap()
}

fn headers(p: &PreparedEvent) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(header::NATS_MESSAGE_ID, p.message_id());
    h.insert(header::NATS_EXPECTED_STREAM, p.expected_stream());
    h
}

#[test]
fn exact_selection_requires_stream_coordinates_and_bytes() {
    let p = prepared();
    let h = headers(&p);
    let subject = p.subject();
    assert!(verify_retained_message(&p, 99, 99, &subject, &h, p.payload()).is_ok());
    for (selected, actual, subject, bytes) in [
        (0, 0, subject.as_str(), p.payload()),
        (99, 100, subject.as_str(), p.payload()),
        (99, 99, "apexes.market.v1.other", p.payload()),
        (99, 99, subject.as_str(), b"{}".as_slice()),
    ] {
        assert!(verify_retained_message(&p, selected, actual, subject, &h, bytes).is_err());
    }
    let mut noncanonical = p.payload().to_vec();
    noncanonical.push(b' ');
    assert!(verify_retained_message(&p, 99, 99, &subject, &h, &noncanonical).is_err());
}

#[test]
fn exact_identity_headers_are_required_and_single_valued() {
    let p = prepared();
    for name in [header::NATS_MESSAGE_ID, header::NATS_EXPECTED_STREAM] {
        let mut missing = HeaderMap::new();
        if name == header::NATS_MESSAGE_ID {
            missing.insert(header::NATS_EXPECTED_STREAM, p.expected_stream());
        } else {
            missing.insert(header::NATS_MESSAGE_ID, p.message_id());
        }
        assert!(verify_retained_message(&p, 99, 99, &p.subject(), &missing, p.payload()).is_err());
        let mut wrong = headers(&p);
        wrong.insert(name.clone(), "other");
        assert!(verify_retained_message(&p, 99, 99, &p.subject(), &wrong, p.payload()).is_err());
        let mut duplicate = headers(&p);
        let expected = duplicate.get(name.clone()).unwrap().as_str().to_owned();
        duplicate.append(name, expected);
        assert!(
            verify_retained_message(&p, 99, 99, &p.subject(), &duplicate, p.payload()).is_err()
        );
    }
}
