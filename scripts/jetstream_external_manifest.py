"""Pure, offline contract for synthetic external JetStream topology."""
import ipaddress
import re

NODES = ("node-0", "node-1", "node-2")
NETWORKS = tuple(ipaddress.ip_network(net) for net in
                 ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))


def validate_manifest(value):
    if not isinstance(value, dict) or set(value) != {"version", "run", "nodes"}:
        raise ValueError("invalid qualification manifest fields")
    if type(value["version"]) is not int or value["version"] != 1:
        raise ValueError("unsupported qualification manifest")
    if not isinstance(value["run"], str) or not re.fullmatch("[0-9a-f]{32}", value["run"]):
        raise ValueError("invalid run identifier")
    nodes = value["nodes"]
    if not isinstance(nodes, dict) or set(nodes) != set(NODES):
        raise ValueError("exactly three named brokers required")
    addresses = []
    for name in NODES:
        raw = nodes[name]
        if not isinstance(raw, str):
            raise ValueError("broker address must be a private IPv4 literal")
        address = ipaddress.IPv4Address(raw)
        if str(address) != raw or not any(address in net for net in NETWORKS):
            raise ValueError("broker must use an explicit RFC1918 IPv4 address")
        addresses.append(address)
    if len(set(addresses)) != 3:
        raise ValueError("duplicate broker address")
    return value



def validate_identities(value):
    if type(value) is not dict or set(value) != set(NODES):
        raise ValueError("exactly three broker identities required")
    for identity in value.values():
        validate_identity(identity)
    if len(set(value.values())) != len(NODES):
        raise ValueError("broker identities must be distinct")
    return value


def validate_identity(value):
    if type(value) is not str or not re.fullmatch(r"N[A-Z2-7]{55}", value):
        raise ValueError("invalid NATS server identity")
    return value


def validate_transition(before, after, restarted):
    validate_identities(before)
    validate_identities(after)
    if type(restarted) is not str or restarted not in NODES:
        raise ValueError("unknown restarted broker")
    if after[restarted] in before.values():
        raise ValueError("restarted broker must have a fresh identity")
    if any(before[node] != after[node] for node in NODES if node != restarted):
        raise ValueError("surviving broker identity changed")
    return after
