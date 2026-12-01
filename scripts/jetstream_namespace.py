"""Private Linux network-namespace topology for isolated JetStream tests.

Only run inside a freshly unshared network namespace. No host interfaces,
routes, firewall rules, or existing broker processes are modified.
"""
import json
import pathlib
import subprocess
import time


def command(*args):
    return subprocess.check_output(args, text=True, stderr=subprocess.STDOUT, timeout=5)


class Topology:
    def __init__(self):
        self.holders = {}
        self.addresses = {}
        self.interfaces = {}
        self.parent = pathlib.Path("/proc/self/ns/net").stat().st_ino

    def __enter__(self):
        # Refuse to modify a namespace with any pre-existing interfaces.
        links = json.loads(command("ip", "-j", "link", "show"))
        if (self.parent == pathlib.Path("/proc/1/ns/net").stat().st_ino
                or [link["ifname"] for link in links] != ["lo"]):
            raise RuntimeError("qualification requires a fresh isolated network namespace")
        command("ip", "link", "set", "lo", "up")
        pathlib.Path("/proc/sys/net/ipv4/ip_forward").write_text("1\n")
        try:
            for i in range(3):
                self.add_node(i)
            command("nft", "add", "table", "inet", "apexes_qual")
            command("nft", "add", "chain", "inet", "apexes_qual", "forward",
                    "{ type filter hook forward priority 0; policy accept; }")
            for chain in ("input", "output"):
                command("nft", "add", "chain", "inet", "apexes_qual", chain,
                        f"{{ type filter hook {chain} priority 0; policy accept; }}")
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def add_node(self, i):
        name = f"node-{i}"
        holder = subprocess.Popen(["unshare", "--net", "--", "sleep", "240"])
        self.holders[name] = holder
        ns = pathlib.Path(f"/proc/{holder.pid}/ns/net")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if holder.poll() is not None:
                raise RuntimeError("network namespace holder exited")
            if ns.stat().st_ino != self.parent:
                break
            time.sleep(0.02)
        else:
            raise RuntimeError("network namespace creation timed out")
        edge, peer = f"apx{i}", f"peer{i}"
        router, node = f"192.0.2.{4*i+1}", f"192.0.2.{4*i+2}"
        command("ip", "link", "add", edge, "type", "veth", "peer", "name", peer)
        command("ip", "link", "set", peer, "netns", str(holder.pid))
        command("ip", "addr", "add", router + "/30", "dev", edge)
        command("ip", "link", "set", edge, "up")
        self.node_command(name, "ip", "link", "set", "lo", "up")
        self.node_command(name, "ip", "addr", "add", node + "/30", "dev", peer)
        self.node_command(name, "ip", "link", "set", peer, "up")
        self.node_command(name, "ip", "route", "add", "default", "via", router)
        self.addresses[name] = node
        self.interfaces[name] = edge

    def argv(self, name, *args):
        return ["nsenter", "-t", str(self.holders[name].pid), "-n", "--", *args]

    def node_command(self, name, *args):
        return command(*self.argv(name, *args))

    def partition(self, name):
        # The outer namespace is the only router. Drop forwarding both
        # directions, including established route TCP connections; retain
        # client access from the router to the isolated node itself.
        edge = self.interfaces[name]
        for direction in ("iifname", "oifname"):
            command("nft", "add", "rule", "inet", "apexes_qual", "forward",
                    direction, edge, "counter", "drop")

    def partition_client(self, name):
        """Also cut router-local client traffic to this broker."""
        self.partition(name)
        edge = self.interfaces[name]
        for chain, direction in (("input", "iifname"), ("output", "oifname")):
            command("nft", "add", "rule", "inet", "apexes_qual", chain,
                    direction, edge, "counter", "drop")

    def heal(self):
        for chain in ("forward", "input", "output"):
            command("nft", "flush", "chain", "inet", "apexes_qual", chain)

    def dropped_packets(self, chain="forward"):
        if chain not in ("forward", "input", "output"):
            raise ValueError("invalid qualification chain")
        rules = json.loads(command("nft", "-j", "list", "chain", "inet",
                                   "apexes_qual", chain))
        return sum(expr["counter"]["packets"]
                   for item in rules["nftables"] for expr in item.get("rule", {}).get("expr", [])
                   if "counter" in expr)

    def __exit__(self, *_):
        for holder in self.holders.values():
            if holder.poll() is None:
                holder.terminate()
                try:
                    holder.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    holder.kill()
                    holder.wait(timeout=3)
