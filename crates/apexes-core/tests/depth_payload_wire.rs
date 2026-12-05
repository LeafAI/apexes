//! Cross-language offline reviewer fixture for the existing collector wire format.
use apexes_core::MarketEvent;

#[test]
fn depth_payload_v1_fixture_is_exact_serde_output() {
    let raw =
        include_str!("../../../scripts/fixtures/depth-payload-v1.json").trim_end_matches('\n');
    let events: Vec<MarketEvent> = serde_json::from_str(raw).unwrap();
    assert_eq!(events.len(), 4);
    assert_eq!(serde_json::to_string(&events).unwrap(), raw);
    for event in &events {
        let MarketEvent::Depth(depth) = event else {
            panic!("fixture contains non-depth event");
        };
        depth.validate_source_range().unwrap();
    }
}
