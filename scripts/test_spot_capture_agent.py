"""Disposable agent and protocol fixtures; no exchange or existing agent access."""
import argparse
import base64
import json
import hashlib
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import canary_audit as audit
import capture_spot_trade_history as capture
import spot_capture_agent as agent
from test_capture_spot_trade_history import FakeResponse, Opener, KEY
from test_review_spot_trade_aggregates import FIRST, LAST, WINDOW, Fixture
import attest_execution_export as attestation
import review_spot_trade_aggregates as review

BLOB = agent.string(agent.ALGORITHM) + agent.string(b"a"*32)
PIN = agent.fingerprint(BLOB)


def identities(*blobs):
    return struct.pack(">I", len(blobs)) + b"".join(
        agent.string(blob) + agent.string(b"ignored comment") for blob in blobs)


class FramingTests(unittest.TestCase):
    def test_public_fingerprint_matches_der(self):
        self.assertEqual(PIN, hashlib.sha256(audit.SPKI_PREFIX+b"a"*32).hexdigest())
        for bad in (BLOB+b"x", BLOB[:-1], agent.string(b"ssh-rsa")+agent.string(b"a"*32),
                    agent.string(agent.ALGORITHM)+agent.string(b"a"*31)):
            with self.assertRaises(ValueError):
                agent.fingerprint(bad)

    def test_exact_identity_selection_no_comment_matching(self):
        fake = agent.string(agent.ALGORITHM)+agent.string(b"b"*32)
        with mock.patch.object(agent, "socket_identity", return_value=(1,2,3,4)):
            with mock.patch.object(agent.Agent, "call", return_value=identities(fake,BLOB)) as call:
                signer = agent.Agent("/unused/socket",PIN)
                self.assertEqual(signer.blob,BLOB)
                call.assert_called_once_with(11,b"",12)
            for response in (identities(fake),identities(BLOB,BLOB),identities(BLOB)+b"x",
                             identities(BLOB[:-1]),b"\x00\x00\x00\x81",b"\x00"):
                with mock.patch.object(agent.Agent, "call", return_value=response):
                    with self.assertRaises(ValueError):
                        agent.Agent("/unused/socket",PIN)

    def test_signature_framing_refuses_bad_algorithm_length_and_trailing_bytes(self):
        with mock.patch.object(agent,"socket_identity",return_value=(1,2,3,4)):
            with mock.patch.object(agent.Agent,"call",return_value=identities(BLOB)):
                signer=agent.Agent("/unused/socket",PIN)
        for response in (
            agent.string(agent.string(b"ssh-rsa")+agent.string(b"s"*64)),
            agent.string(agent.string(agent.ALGORITHM)+agent.string(b"s"*63)),
            agent.string(agent.string(agent.ALGORITHM)+agent.string(b"s"*64)+b"x"),
            agent.string(agent.string(agent.ALGORITHM)+agent.string(b"s"*64))+b"x",
        ):
            with mock.patch.object(signer,"call",return_value=response):
                with self.assertRaises(ValueError):
                    signer.sign(b"query")

    def test_signature_verification_required_even_with_correct_wire_format(self):
        with mock.patch.object(agent,"socket_identity",return_value=(1,2,3,4)):
            with mock.patch.object(agent.Agent,"call",return_value=identities(BLOB)):
                signer=agent.Agent("/unused/socket",PIN)
        response = agent.string(agent.string(agent.ALGORITHM)+agent.string(b"s"*64))
        with mock.patch.object(signer,"call",return_value=response):
            with self.assertRaises(ValueError):
                signer.sign(b"query")


class SocketTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="apx-agent-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root/"socket"
        self.listener = socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
        self.addCleanup(self.listener.close)
        self.listener.bind(str(self.path))
        self.path.chmod(0o600)
        self.listener.listen(1)
        self.listener.settimeout(3)

    def reply(self,response):
        errors = []
        requests = []
        def serve():
            try:
                with self.listener.accept()[0] as conn:
                    conn.settimeout(2)
                    with conn.makefile("rb") as stream:
                        size = struct.unpack(">I",stream.read(4))[0]
                        requests.append(stream.read(size))
                    conn.sendall(response)
            except OSError as error:
                errors.append(error)
        thread = threading.Thread(target=serve)
        thread.start()
        return thread, requests, errors

    def test_real_socket_identity_frame(self):
        raw = b"\x0c"+identities(BLOB)
        thread, requests, errors = self.reply(struct.pack(">I",len(raw))+raw)
        try:
            signer = agent.Agent(str(self.path),PIN)
            self.assertEqual(signer.blob,BLOB)
        finally:
            thread.join(4)
        self.assertFalse(errors)
        self.assertEqual(requests,[b"\x0b"])

    def test_reject_oversized_and_wrong_type_frames(self):
        for raw in (struct.pack(">I",agent.MAX_FRAME+1),
                    b"\x00\x00\x00\x00",
                    b"\x00\x00\x00\x01\x05",
                    b"\x00\x00\x00\x09\x0c"):
            thread,_,_ = self.reply(raw)
            try:
                with self.assertRaises(ValueError):
                    agent.Agent(str(self.path),PIN)
            finally:
                thread.join(4)

    def test_private_socket_and_no_symlink(self):
        self.path.chmod(0o666)
        with self.assertRaises(ValueError):
            agent.socket_identity(self.path)
        self.path.chmod(0o600)
        self.root.chmod(0o755)
        with self.assertRaises(ValueError):
            agent.socket_identity(self.path)
        self.root.chmod(0o700)
        alias = self.root/"alias"
        alias.symlink_to(self.path)
        with self.assertRaises(ValueError):
            agent.socket_identity(alias)
        with self.assertRaises(ValueError):
            agent.socket_identity("relative")
        original=agent.socket_identity(self.path)
        self.listener.close()
        self.path.unlink()
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as other:
            other.bind(str(self.path))
            self.path.chmod(0o600)
            signer=object.__new__(agent.Agent)
            signer.path=str(self.path)
            signer.socket_identity=original
            # Inode reuse is possible on some filesystems; inject an exact
            # different retained identity for deterministic replacement refusal.
            signer.socket_identity=(*original[:3],original[3]+1)
            with mock.patch.object(agent,"socket_identity",return_value=original):
                with self.assertRaises(ValueError):
                    signer.call(11,b"",12)


class DisposableAgentTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory(prefix="apx-agent-")
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.path=self.root/"sock"
        self.key=self.root/"key"
        self.env={"PATH":os.defpath,"LC_ALL":"C","SSH_AUTH_SOCK":str(self.path)}
        self.process=subprocess.Popen(["ssh-agent","-D","-a",str(self.path)],
            env=self.env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        self.addCleanup(self.stop)
        deadline=time.monotonic()+3
        while not self.path.exists():
            if self.process.poll() is not None or time.monotonic()>deadline:
                self.fail("disposable agent startup failed")
            time.sleep(.02)
        self.command("ssh-keygen","-q","-t","ed25519","-N","","-f",self.key)
        self.command("ssh-add",self.key)
        blob=base64.b64decode(self.key.with_suffix(".pub").read_bytes().split()[1],validate=True)
        self.pin=agent.fingerprint(blob)
        self.signer=agent.Agent(str(self.path),self.pin)

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=3)

    def command(self,*args):
        return subprocess.run(list(map(str,args)),env=self.env,check=True,
                              capture_output=True,timeout=5).stdout

    def test_actual_ed25519_signature_and_url_encoding(self):
        client=capture.AgentClient("testnet",KEY,self.signer)
        client.opener=Opener(FakeResponse(audit.canonical({"serverTime":LAST})),
                             FakeResponse(b"[]"))
        self.assertEqual(client.trades("BTCUSDT",FIRST,LAST),b"[]")
        clock, _ = client.opener.requests[0]
        request,_=client.opener.requests[1]
        self.assertIsNone(clock.get_header("X-mbx-apikey"))
        self.assertEqual(request.get_method(),"GET")
        self.assertEqual(urlsplit(request.full_url).path,"/api/v3/myTrades")
        query,encoded=urlsplit(request.full_url).query.rsplit("&signature=",1)
        raw=base64.b64decode(parse_qs("signature="+encoded)["signature"][0],validate=True)
        self.assertEqual(len(raw),64)
        self.assertEqual(audit.verify_signature(query.encode(),self.signer.pem,raw,self.pin)["reviewer_key_sha256"],self.pin)
        self.assertIn("%3D",encoded)
        self.assertNotIn("+",encoded)
        self.assertEqual(request.get_header("X-mbx-apikey"),KEY)

    def inputs(self):
        fixture=Fixture()
        selection, report, _, pages=fixture.encode()
        config={"schema_version":2,"network":"testnet",
                "account_scope_sha256":"c"*64,
                "api_key_sha256":capture.credential_digest("testnet",KEY),
                "symbols":["BTCUSDT","ETHUSDT"],"window":WINDOW,
                "signing":"ed25519_agent","agent_key_sha256":self.pin}
        args=argparse.Namespace(output_dir=self.root/"out")
        for name, raw in (("selection",selection),("report",report),
                          ("config",audit.canonical(config))):
            path=self.root/(name+".json")
            path.write_bytes(raw)
            setattr(args,name,path)
            setattr(args,name+"_sha256",attestation.sha(raw))
        return args,config,selection,report,pages

    def test_full_capture_uses_actual_agent_and_existing_review_manifest(self):
        args,_,selection,report,pages=self.inputs()
        clients=[]
        def client_factory(network,key,signer):
            client=capture.AgentClient(network,key,signer)
            clock=FakeResponse(audit.canonical({"serverTime":LAST}))
            other_clock=FakeResponse(audit.canonical({"serverTime":LAST}))
            client.opener=Opener(clock,FakeResponse(pages["BTCUSDT"]),
                                 other_clock,FakeResponse(pages["ETHUSDT"]))
            clients.append(client)
            return client
        environment={capture.KEY_ENV:KEY,agent.SOCKET_ENV:str(self.path)}
        fallback=mock.Mock(side_effect=AssertionError("HMAC fallback"))
        self.assertEqual(capture.run(args,environment,fallback,
                                     agent_client_factory=client_factory),0)
        fallback.assert_not_called()
        self.assertEqual(len(clients[0].opener.requests),4)
        manifest=(args.output_dir/"manifest.json").read_bytes()
        receipt=json.loads((args.output_dir/"capture-receipt.json").read_bytes())
        self.assertEqual(receipt["schema_version"],2)
        self.assertEqual(receipt["signing"],"ed25519_agent")
        self.assertEqual(receipt["agent_key_sha256"],self.pin)
        self.assertEqual(receipt["manifest_sha256"],attestation.sha(manifest))
        self.assertTrue(review.compare(selection,report,manifest,
                    lambda symbol,_:(args.output_dir/(symbol+".json")).read_bytes())["aggregate_match"])
        for path in args.output_dir.iterdir():
            self.assertNotIn(KEY.encode(),path.read_bytes())
            self.assertNotIn(str(self.path).encode(),path.read_bytes())
        for request,_ in clients[0].opener.requests[1::2]:
            query,encoded=urlsplit(request.full_url).query.rsplit("&signature=",1)
            raw=base64.b64decode(parse_qs("signature="+encoded)["signature"][0],validate=True)
            audit.verify_signature(query.encode(),self.signer.pem,raw,self.pin)

    def test_ambiguous_or_unpinned_signer_refused_before_transport(self):
        args,config,_,_,_=self.inputs()
        factory=mock.Mock()
        for env in (
            {capture.KEY_ENV:KEY},
            {capture.KEY_ENV:KEY,agent.SOCKET_ENV:str(self.path),capture.SECRET_ENV:"unused"*8},
            {capture.KEY_ENV:"different"*8,agent.SOCKET_ENV:str(self.path)},
        ):
            with self.assertRaises(ValueError):
                capture.run(args,env,agent_client_factory=factory)
        for change in (
            {"agent_key_sha256":"0"*64},{"agent_key_sha256":"bad"},
            {"signing":"hmac"},{"signing":"ed25519_agent","schema_version":1},
        ):
            raw=audit.canonical(dict(config,**change))
            args.config.write_bytes(raw)
            args.config_sha256=attestation.sha(raw)
            with self.assertRaises(ValueError):
                capture.run(args,{capture.KEY_ENV:KEY,agent.SOCKET_ENV:str(self.path)},
                            agent_client_factory=factory)
        factory.assert_not_called()
        self.assertFalse(args.output_dir.exists())

    def test_key_removal_and_wrong_pin_never_fall_back(self):
        with self.assertRaises(ValueError):
            agent.Agent(str(self.path),"0"*64)
        self.command("ssh-add","-d",self.key)
        with self.assertRaises(ValueError):
            self.signer.sign(b"query")

    def test_signature_clock_budget_prevents_authenticated_request(self):
        client=capture.AgentClient("testnet",KEY,self.signer)
        client.opener=Opener(FakeResponse(audit.canonical({"serverTime":LAST})))
        with mock.patch.object(client,"signer",return_value="signature"), \
                mock.patch.object(capture.time,"monotonic",side_effect=[1,1,1,5]):
            with self.assertRaises(ValueError):
                client.trades("BTCUSDT",FIRST,LAST)
        self.assertEqual(len(client.opener.requests),1)


if __name__=="__main__":
    unittest.main()
