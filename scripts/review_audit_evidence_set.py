#!/usr/bin/env python3
"""Review a separately selected, fixed-layout engine and gateway audit set.

The two observation streams remain separate. This is not a cross-service
request correlation, production configuration attestation or release gate.
"""
import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import sys

import review_engine_audit as engine
import review_gateway_audit as common
import review_gateway_audit_policy as gateway

MANIFEST = "audit-set.json"
MAX_MANIFEST_BYTES = 4096
FILES = {
    "engine.jsonl": common.MAX_BYTES,
    "engine-roles.json": engine.MAX_POLICY_BYTES,
    "gateway.jsonl": common.MAX_BYTES,
    "gateway-policy.json": gateway.MAX_POLICY_BYTES,
}
require = common.require


def parse_manifest(raw, selected):
    gateway.valid_digest(selected)
    require(type(raw) is bytes and 0 < len(raw) <= MAX_MANIFEST_BYTES,
            "invalid evidence manifest size")
    require(hashlib.sha256(raw).hexdigest() == selected, "manifest digest mismatch")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=common.unique,
                       parse_float=common.invalid_number, parse_constant=common.invalid_number)
    require(type(value) is dict and set(value) == {"schema_version", "kind", "sha256"},
            "unexpected evidence manifest fields")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == "selected_engine_gateway_audit_set",
            "unsupported evidence manifest")
    digests = value["sha256"]
    require(type(digests) is dict and set(digests) == set(FILES),
            "expected four fixed evidence files")
    for digest in digests.values():
        gateway.valid_digest(digest)
    return digests


def engine_coverage(result):
    """Observed role/command coverage only, not a claim of policy compliance."""
    coverage = {}
    for role in engine.ROLES:
        rows = result["by_expected_role"][role]
        connections = rows["connection_observations_by_recorded_role"]
        attempts = rows["pre_effect_commands"]
        denials = rows["role_denied_commands"]
        expected = attempts if role == "operator" else denials
        coverage[role] = {
            "matching_connection_observed": connections[role] > 0,
            "command_kinds_with_expected_observation": [
                kind for kind in engine.COMMANDS if expected[kind] > 0],
            "command_kinds_without_expected_observation": [
                kind for kind in engine.COMMANDS if expected[kind] == 0],
        }
    return coverage


def gateway_coverage(result):
    coverage = {}
    for route in common.ROUTES:
        rows = result["expected_route_observations"][route]
        # A denied request on a bearer-only route is a legitimate observation.
        # Keep it separate from a successful authentication observation.
        coverage[route] = {
            "expected_mode": rows["expected_mode"],
            "access_observed": rows["access_records"] > 0,
            "authorization_observed": result["routes"][route]["authorized"] > 0,
            "denial_observed": result["routes"][route]["denied"] > 0,
            "matching_mode_observed": rows["outcomes"]["matches_expected_mode"] > 0,
        }
    return coverage


def report(selected, digests, engine_result, gateway_result):
    require(engine_result["audit_sha256"] == digests["engine.jsonl"]
            and engine_result["role_manifest_sha256"] == digests["engine-roles.json"]
            and gateway_result["audit_sha256"] == digests["gateway.jsonl"]
            and gateway_result["policy_manifest_sha256"] == digests["gateway-policy.json"],
            "component review selection mismatch")
    return {
        "schema_version": 1,
        "kind": "selected_engine_gateway_audit_set_review",
        "manifest_sha256": selected,
        "selected_sha256": digests,
        "engine": engine_result,
        "gateway": gateway_result,
        "observed_coverage": {
            "engine_roles": engine_coverage(engine_result),
            "gateway_routes": gateway_coverage(gateway_result),
        },
        # Engine categories may overlap. Do not sum them into a row count,
        # or subtract gateway sessions/requests from engine actions.
        "discrepancy_observed": {
            "engine": any(engine_result["discrepancies"].values()),
            "gateway": gateway_result["policy_discrepancies"]["total_records"] > 0,
        },
        "selected_bytes_verified": True,
        "both_component_schemas_reviewed": True,
        "runtime_configuration_verified": False,
        "cross_service_request_correlation_verified": False,
        "command_application_verified": False,
        "audit_completeness_verified": False,
        "independently_attested": False,
        "deployment_authorized": False,
    }


def verify(root, selected, *, engine_review=None, gateway_review=None):
    root = Path(root).absolute()
    with ExitStack() as stack:
        manifest = stack.enter_context(gateway.selected_input(root / MANIFEST,
                                                               MAX_MANIFEST_BYTES, selected))
        raw = bytearray()
        manifest.read(raw.extend)
        digests = parse_manifest(bytes(raw), selected)
        # Pin the entire fixed closure before either policy or log is parsed.
        inputs = {name: stack.enter_context(gateway.selected_input(root / name, limit, digests[name]))
                  for name, limit in FILES.items()}
        closure = (manifest, *inputs.values())
        require(len({item.before[:2] for item in closure}) == len(closure),
                "same selected input")
        require(all(item.parent_before == manifest.parent_before for item in closure),
                "selected evidence directories differ")
        engine_result = (engine_review or engine.review_prepared)(
            inputs["engine.jsonl"], inputs["engine-roles.json"])
        gateway_result = (gateway_review or gateway.review_prepared)(
            inputs["gateway.jsonl"], inputs["gateway-policy.json"])
        result = report(selected, digests, engine_result, gateway_result)
        gateway.verify_inputs(closure)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True, help="independently retained audit-set.json digest")
    args = parser.parse_args()
    try:
        result = verify(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("Selected audit evidence set review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
