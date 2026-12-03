#!/usr/bin/env python3
"""Bracket the public Spot observation test with independent, unauthenticated NTP.

This is sampled clock-consistency evidence, not authenticated UTC traceability,
a continuous clock guarantee, or authority to start trading.
"""
import argparse
import hashlib
import ipaddress
import os
import stat
import json
import socket
import struct
import subprocess
import time
from pathlib import Path
from production_release_gate import identity, read_regular, unique_pairs

NANO = 1_000_000_000
ERA = 1 << 32
EPOCH = 2_208_988_800
MAX_RTT_NS = NANO
MAX_WALL_STEP_NS = 50_000_000
MAX_ERROR_NS = 500_000_000
MAX_RECEIPT_BYTES = 16 * 1024
MAX_NTP_PACKET_BYTES = 512
PROBE = [
    "cargo", "test", "-p", "apexes-market-data", "--test",
    "public_observation_clock", "--locked",
    "public_spot_trade_and_closed_bar_clock_consistency", "--",
    "--ignored", "--nocapture", "--test-threads=1",
]


TRADE_CAPTURE_PROBE = [
    "cargo", "test", "-p", "apexes-market-data", "--lib", "--locked",
    "public_testnet_retains_complete_two_symbol_interval", "--",
    "--ignored", "--nocapture", "--test-threads=1",
]


def encode(ns):
    seconds, frac = divmod(ns, NANO)
    return struct.pack("!II", (seconds + EPOCH) % ERA, frac * ERA // NANO)


def decode(stamp, near_ns):
    seconds, frac = struct.unpack("!II", stamp)
    near = near_ns // NANO + EPOCH
    full = seconds + ((near - seconds + ERA // 2) // ERA) * ERA
    return (full - EPOCH) * NANO + frac * NANO // ERA


def wall_check(start, end, elapsed):
    if elapsed < 0 or end < start or abs(end - start - elapsed) > MAX_WALL_STEP_NS:
        raise ValueError("local wall and monotonic clocks disagree")


def validate(packet, request_stamp, start, end, elapsed):
    wall_check(start, end, elapsed)
    if elapsed > MAX_RTT_NS:
        raise ValueError("NTP round trip too long")
    if not 48 <= len(packet) <= MAX_NTP_PACKET_BYTES:
        raise ValueError("NTP reply size outside bounds")
    header, stratum = packet[:2]
    if header >> 6 == 3 or (header >> 3) & 7 not in (3, 4) or header & 7 != 4:
        raise ValueError("unsynchronized or invalid NTP server reply")
    if not 1 <= stratum <= 15 or packet[24:32] != request_stamp:
        raise ValueError("invalid stratum or unmatched originate timestamp")
    if any(packet[i:i + 8] == bytes(8) for i in (16, 32, 40)):
        raise ValueError("missing NTP timestamp")
    received = decode(packet[32:40], end)
    sent = decode(packet[40:48], end)
    if sent < received or decode(packet[16:24], end) > sent:
        raise ValueError("invalid server timestamp ordering")
    # Nonnegative path delay bounds the offset without assuming symmetry.
    # Widen by advertised root distance and local clock sampling tolerance.
    root_delay, dispersion = struct.unpack("!iI", packet[4:12])
    if root_delay < 0:
        raise ValueError("negative advertised root delay")
    uncertainty = (root_delay * NANO + 131071) // 131072
    uncertainty += (dispersion * NANO + 65535) // 65536 + MAX_WALL_STEP_NS
    lower = sent - end
    upper = received - start
    if lower > upper + 2:  # timestamp conversion floors fractional nanoseconds
        raise ValueError("negative network delay")
    lower -= uncertainty + 2
    upper += uncertainty + 2
    if max(abs(lower), abs(upper)) > MAX_ERROR_NS:
        raise ValueError(f"NTP offset interval exceeds budget: [{lower}, {upper}] ns")
    return {"offset_lower_ns": lower, "offset_upper_ns": upper,
            "rtt_ns": elapsed, "stratum": stratum, "local_start_ns": start,
            "local_end_ns": end, "server_receive_ns": received,
            "server_transmit_ns": sent, "root_delay_fixed": root_delay,
            "root_dispersion_fixed": dispersion}


def replay_sample(evidence):
    """Check an independently selected retained sample, not its provenance."""
    try:
        stamp_hex = evidence["request_stamp_hex"]
        packet_hex = evidence["response_hex"]
        if not isinstance(stamp_hex, str) or len(stamp_hex) != 16:
            raise ValueError("invalid retained request timestamp")
        if not isinstance(packet_hex, str) or not 96 <= len(packet_hex) <= 2 * MAX_NTP_PACKET_BYTES:
            raise ValueError("invalid retained response size")
        stamp, packet = bytes.fromhex(stamp_hex), bytes.fromhex(packet_hex)
        if stamp.hex() != stamp_hex or packet.hex() != packet_hex:
            raise ValueError("noncanonical retained packet encoding")
        start, end, elapsed = (evidence[key] for key in
                               ("local_start_ns", "local_end_ns", "rtt_ns"))
        if any(type(value) is not int for value in (start, end, elapsed)):
            raise ValueError("invalid retained local time")
        if stamp != encode(start):
            raise ValueError("retained request does not match local start")
        calculated = validate(packet, stamp, start, end, elapsed)
        if any(type(evidence[key]) is not int or evidence[key] != value
               for key, value in calculated.items()):
            raise ValueError("retained clock calculation mismatch")
        return calculated
    except (KeyError, TypeError, OverflowError, struct.error) as error:
        raise ValueError("invalid retained NTP evidence") from error


def replay_qualification(records, server, address, probe):
    """Verify selected sampled evidence; does not authenticate the probe or server."""
    if (not isinstance(server, str) or not 1 <= len(server) <= 253
            or any(not c.isascii() or c.isspace() or not c.isprintable() for c in server)):
        raise ValueError("invalid selected clock server")
    if (not isinstance(address, str) or not 1 <= len(address) <= 128
            or any(not c.isascii() or c.isspace() or not c.isprintable() for c in address)):
        raise ValueError("invalid selected clock address")
    try:
        ipaddress.ip_address(address)
    except ValueError as error:
        raise ValueError("selected clock address must be numeric") from error
    if probe not in ("observation", "testnet-trade-capture"):
        raise ValueError("unknown selected probe")
    if (not isinstance(records, list) or len(records) != 5
            or any(not isinstance(record, dict) for record in records)):
        raise ValueError("invalid qualification record set")
    if [r.get("phase") for r in records] != ["before", "probe", "after", "span", "qualification"]:
        raise ValueError("invalid qualification phase ordering")
    if any(r.get("status") != "passed" for r in records):
        raise ValueError("qualification contains unsuccessful phase")
    before, selected, after, span, terminal = records
    for record in (before, after, terminal):
        if record.get("server") != server or record.get("address") != address:
            raise ValueError("selected clock source mismatch")
    if (selected.get("probe") != probe or terminal.get("probe") != probe
            or span.get("server") != server
            or type(terminal.get("version")) is not int or terminal["version"] != 1
            or terminal.get("authenticated_utc_traceability") is not False
            or terminal.get("continuous_clock_verified") is not False):
        raise ValueError("selected scope or assurance mismatch")
    first, last = replay_sample(before), replay_sample(after)
    sample_metadata = {"phase", "status", "server", "address", "request_stamp_hex", "response_hex"}
    if (set(before) != sample_metadata | set(first)
            or set(after) != sample_metadata | set(last)
            or set(selected) != {"phase", "status", "probe"}
            or set(span) != {"phase", "status", "server", "local_start_ns", "local_end_ns", "elapsed_ns"}
            or set(terminal) != {"phase", "version", "status", "server", "address", "probe",
                                 "authenticated_utc_traceability", "continuous_clock_verified"}):
        raise ValueError("unexpected qualification record fields")
    start, end, elapsed = (span.get(k) for k in ("local_start_ns", "local_end_ns", "elapsed_ns"))
    if any(type(v) is not int for v in (start, end, elapsed)):
        raise ValueError("invalid retained span")
    wall_check(start, end, elapsed)
    if not (start <= first["local_start_ns"] <= first["local_end_ns"]
            <= last["local_start_ns"] <= last["local_end_ns"] <= end):
        raise ValueError("samples outside selected span")
    return {"before": first, "after": last}


def encode_receipt(records, server, address, probe):
    replay_qualification(records, server, address, probe)
    data = json.dumps({"version": 1, "records": records}, sort_keys=True,
                      separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")
    if len(data) > MAX_RECEIPT_BYTES:
        raise ValueError("clock receipt exceeds capacity")
    return data


def check_receipt_identity(parent, path, fd, before):
    if before != identity(os.fstat(fd)) or before != identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)):
        raise ValueError("clock receipt identity changed")


def retain_receipt(path, records, server, address, probe):
    """Exclusive durable local retention; independently preserve returned digest."""
    data = encode_receipt(records, server, address, probe)
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fd = os.open(path.name, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=parent)
        try:
            with os.fdopen(fd, "wb", closefd=False) as output:
                output.write(data)
                output.flush()
            os.fsync(fd)
            meta = os.fstat(fd)
            if meta.st_uid != os.geteuid() or stat.S_IMODE(meta.st_mode) != 0o600:
                raise ValueError("clock receipt must be private")
            before = identity(meta)
            os.lseek(fd, 0, os.SEEK_SET)
            retained = bytearray()
            read_regular(fd, MAX_RECEIPT_BYTES, retained.extend)
            if retained != data:
                raise ValueError("clock receipt bytes changed")
            parent_before = identity(os.fstat(parent))
            os.fsync(parent)
            check_receipt_identity(parent, path, fd, before)
            if parent_before != identity(os.fstat(parent)) or parent_before != identity(path.parent.lstat()):
                raise ValueError("clock receipt parent changed")
        finally:
            os.close(fd)
    finally:
        os.close(parent)
    return hashlib.sha256(data).hexdigest()


def read_receipt(path, sha256, server, address, probe):
    """Read a caller-selected receipt without discovery, fallback or provenance claims."""
    if not isinstance(sha256, str) or len(sha256) != 64 or any(c not in "0123456789abcdef" for c in sha256):
        raise ValueError("invalid selected receipt digest")
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            raw = bytearray()
            read_regular(fd, MAX_RECEIPT_BYTES, raw.extend)
            check_receipt_identity(parent, path, fd, before)
            if parent_before != identity(os.fstat(parent)) or parent_before != identity(path.parent.lstat()):
                raise ValueError("clock receipt parent changed")
            data = bytes(raw)
        finally:
            os.close(fd)
    finally:
        os.close(parent)
    if len(data) > MAX_RECEIPT_BYTES or hashlib.sha256(data).hexdigest() != sha256:
        raise ValueError("selected clock receipt digest mismatch or capacity")
    try:
        envelope = json.loads(data.decode("utf-8"), object_pairs_hook=unique_pairs)
        if not isinstance(envelope, dict) or set(envelope) != {"version", "records"} or type(envelope["version"]) is not int or envelope["version"] != 1:
            raise ValueError("invalid clock receipt envelope")
        records = envelope["records"]
        if encode_receipt(records, server, address, probe) != data:
            raise ValueError("noncanonical clock receipt")
    except (TypeError, RecursionError) as error:
        raise ValueError("invalid clock receipt") from error
    return records


def sample(address):
    family, kind, proto, _, endpoint = address
    with socket.socket(family, kind, proto) as sock:
        sock.settimeout(MAX_RTT_NS / NANO)
        sock.connect(endpoint)
        start_mono = time.monotonic_ns()
        start = time.time_ns()
        stamp = encode(start)
        sock.send(bytes([0x23]) + bytes(39) + stamp)
        packet = sock.recv(MAX_NTP_PACKET_BYTES + 1)
        end = time.time_ns()
        elapsed = time.monotonic_ns() - start_mono
        evidence = validate(packet, stamp, start, end, elapsed)
    # Preserve the exact bounded response and request timestamp for offline
    # revalidation. These unauthenticated bytes do not attest network origin.
    return {**evidence, "request_stamp_hex": stamp.hex(),
            "response_hex": packet.hex()}


def sample_phase(phase, server, address):
    context = {"phase": phase, "server": server, "address": address[4][0]}
    try:
        result = sample(address)
    except (OSError, ValueError) as error:
        print(json.dumps({**context, "status": "failed",
                          "error_type": type(error).__name__,
                          "reason": str(error)}), flush=True)
        raise
    record = {**context, "status": "passed", **result}
    print(json.dumps(record), flush=True)
    return record


def probe_name(probe):
    if probe == PROBE:
        return "observation"
    if probe == TRADE_CAPTURE_PROBE:
        return "testnet-trade-capture"
    raise ValueError("unknown qualification probe")


def run(server, probe=PROBE, receipt_path=None):
    selected_probe = probe_name(probe)
    try:
        addresses = socket.getaddrinfo(server, 123, type=socket.SOCK_DGRAM)
        if not addresses:
            raise ValueError("no NTP address")
    except (OSError, ValueError) as error:
        print(json.dumps({"phase": "resolve", "server": server,
                          "status": "failed", "error_type": type(error).__name__,
                          "reason": str(error)}), flush=True)
        raise
    # Do not silently select a different source after failure.
    address = addresses[0]
    initial_mono = time.monotonic_ns()
    initial_wall = time.time_ns()
    records = [sample_phase("before", server, address)]
    try:
        subprocess.run(probe, check=True, timeout=180)
    except (OSError, subprocess.SubprocessError) as error:
        print(json.dumps({"phase": "probe", "status": "failed", "probe": selected_probe,
                          "error_type": type(error).__name__,
                          "returncode": getattr(error, "returncode", None)}), flush=True)
        raise
    records.append({"phase": "probe", "status": "passed", "probe": selected_probe})
    print(json.dumps(records[-1]), flush=True)
    # Respect public NTP minimum spacing even if the probe finishes quickly.
    time.sleep(max(0, 4 - (time.monotonic_ns() - initial_mono) / NANO))
    records.append(sample_phase("after", server, address))
    final_wall = time.time_ns()
    elapsed = time.monotonic_ns() - initial_mono
    try:
        wall_check(initial_wall, final_wall, elapsed)
    except ValueError as error:
        print(json.dumps({"phase": "span", "server": server,
                          "status": "failed", "reason": str(error)}), flush=True)
        raise
    records.append({"phase": "span", "server": server, "status": "passed",
                    "local_start_ns": initial_wall, "local_end_ns": final_wall,
                    "elapsed_ns": elapsed})
    print(json.dumps(records[-1]), flush=True)
    records.append({"phase": "qualification", "version": 1, "status": "passed",
                    "server": server, "address": address[4][0], "probe": selected_probe,
                    "authenticated_utc_traceability": False,
                    "continuous_clock_verified": False})
    print(json.dumps(records[-1]), flush=True)
    if receipt_path is not None:
        try:
            digest = retain_receipt(receipt_path, records, server, address[4][0], selected_probe)
        except (OSError, ValueError) as error:
            print(json.dumps({"phase": "retention", "status": "failed",
                              "reason": str(error)}), flush=True)
            raise
        print(json.dumps({"phase": "retention", "status": "passed", "sha256": digest}), flush=True)
    print("PASS: sampled independent NTP consistency; not authenticated UTC traceability",
          flush=True)
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, help="independently selected NTP server")
    parser.add_argument("--probe", choices=("observation", "testnet-trade-capture"),
                        default="observation", help="explicit read-only probe to bracket")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--receipt", help="exclusive new canonical receipt path; preserve returned SHA-256 independently")
    mode.add_argument("--read-receipt", help="offline verification of an independently selected canonical receipt")
    parser.add_argument("--sha256", help="independently selected digest for offline verification")
    parser.add_argument("--address", help="independently selected NTP address for offline verification")
    args = parser.parse_args()
    if args.read_receipt is not None:
        if not args.sha256 or not args.address:
            parser.error("--read-receipt requires --sha256 and --address")
    elif args.sha256 is not None or args.address is not None:
        parser.error("--sha256 and --address require --read-receipt")
    try:
        if args.read_receipt is not None:
            read_receipt(args.read_receipt, args.sha256, args.server, args.address, args.probe)
            print(json.dumps({"phase": "offline-verification", "status": "passed",
                              "sha256": args.sha256, "probe": args.probe,
                              "authenticated_utc_traceability": False,
                              "continuous_clock_verified": False}), flush=True)
            return
        run(args.server, TRADE_CAPTURE_PROBE if args.probe == "testnet-trade-capture" else PROBE,
            receipt_path=args.receipt)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"qualification failed: {error}\n")


if __name__ == "__main__":
    main()
