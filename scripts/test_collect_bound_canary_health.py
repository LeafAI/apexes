"""Native disposable shadow workload tests, no deployed service access."""
import os
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

import canary_audit as audit
import canary_cohort_executor as executor
import canary_release as policy
import collect_bound_canary_health as bound

TOKEN = "disposable-candidate-viewer-123456"
# Small native HTTP fixture. The supervisor launches the exact selected ELF,
# rather than an interpreter whose executable would differ from the artifact.
SOURCE = r'''
#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
int main(int argc,char **argv) {
    if (argc != 5 || strcmp(argv[1],"--config") ||
        strcmp(argv[3],"--shadow-only") || strcmp(argv[4],"--orders-disabled"))
        return 1;
    if (!getenv("APEXES_ORDERS_DISABLED") ||
        strcmp(getenv("APEXES_ORDERS_DISABLED"),"1")) return 2;
    FILE *config=fopen(argv[2],"r");
    if (!config) return 3;
    char mode[64]={0};
    if (!fgets(mode,sizeof(mode),config)) return 4;
    fclose(config);
    signal(SIGPIPE,SIG_IGN);
    int server=socket(AF_INET,SOCK_STREAM,0);
    struct sockaddr_in address={0};
    address.sin_family=AF_INET;
    address.sin_addr.s_addr=htonl(INADDR_LOOPBACK);
    if(bind(server,(struct sockaddr*)&address,sizeof(address)) || listen(server,16)) return 5;
    socklen_t len=sizeof(address);
    if(getsockname(server,(struct sockaddr*)&address,&len)) return 6;
    FILE *port=fopen("port","w");
    if(!port) return 7;
    fprintf(port,"%u\n",ntohs(address.sin_port));
    fclose(port);
    for (;;) {
        int fd=accept(server,0,0);
        if(fd<0) continue;
        char request[4097]={0};
        int total=0;
        while(total<4096 && !strstr(request,"\r\n\r\n")){
            int n=read(fd,request+total,4096-total);
            if(n<=0) break;
            total+=n;
        }
        if(!strstr(request,"\r\n\r\n")) { close(fd); continue; }
        FILE *log=fopen("requests","a");
        if(log){ fputs(strstr(request,"Authorization:")?"auth\n":"anon\n",log); fclose(log); }
        int authorized=strstr(request,"Authorization: Bearer disposable-candidate-viewer-123456\r\n")!=0;
        const char *body="";
        const char *status="401 Unauthorized";
        if(authorized || !strncmp(mode,"open",4) || (!strncmp(mode,"any-bearer",10) && strstr(request,"Authorization:"))){
            status="200 OK";
            body="{\"status\":\"ok\",\"managed\":true,\"ready\":true,\"halted\":false,\"health_state\":\"Running\",\"reconciled\":true,\"feed_fresh\":true}";
            if(!strncmp(mode,"degraded",8)){
                status="503 Service Unavailable";
                body="{\"status\":\"not_ready\",\"managed\":true,\"ready\":false,\"halted\":false,\"health_state\":\"Degraded\",\"reconciled\":false,\"feed_fresh\":false}";
            }
            if(!strncmp(mode,"invalid",7)) body="{\"status\":\"ok\"}";
        }
        char response[2048];
        int n=snprintf(response,sizeof(response),"HTTP/1.1 %s\r\nContent-Type: application/json\r\nContent-Length: %zu\r\nConnection: keep-alive\r\n\r\n%s",status,strlen(body),body);
        if(n>0 && n<(int)sizeof(response)) write(fd,response,n);
        while(read(fd,request,sizeof(request))>0){}
        close(fd);
    }
}
'''


@unittest.skipUnless(os.path.exists("/proc/self/net/tcp"), "requires Linux procfs")
class NativeCandidateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory(prefix="bound-health-native-")
        cls.addClassCleanup(tmp.cleanup)
        root = Path(tmp.name)
        source, binary = root/"fixture.c", root/"fixture"
        source.write_text(SOURCE)
        subprocess.run([os.environ.get("CC", "cc"), "-O2", str(source), "-o", str(binary)],
                       check=True, capture_output=True, timeout=20)
        cls.binary = binary.read_bytes()

    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="bound-health-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.artifacts = self.root/"artifacts"
        self.states = self.root/"states"
        self.work = self.root/"work"
        for directory in (self.artifacts,self.states,self.work):
            directory.mkdir(mode=0o700)
        self.database = self.root/"policy.db"
        self.stable = self.release("stable","a")
        self.started = False

    def release(self, mode, commit):
        raw = mode.encode()
        selected = {"commit":commit*40,"artifact_sha256":bound.digest(self.binary),
                    "config_sha256":bound.digest(raw)}
        root = self.artifacts/policy.identity(selected)
        root.mkdir(mode=0o700)
        (root/"artifact").write_bytes(self.binary)
        (root/"artifact").chmod(0o700)
        (root/"config").write_bytes(raw)
        (root/"config").chmod(0o600)
        return selected

    def start(self, mode="candidate"):
        self.candidate = self.release(mode,"b")
        self.journal = policy.Journal(self.database,self.stable)
        self.journal.apply("stage",{"kind":"stage","generation":0,"actor":"operator",
                                   "release":self.candidate,"basis_points":1000},int(time.time()))
        state = self.journal.read()
        self.candidate_id = next(f"work-{i}" for i in range(1000)
                                 if policy.cohort(self.candidate,f"work-{i}",1000))
        self.stable_id = next(f"work-{i}" for i in range(1000)
                              if not policy.cohort(self.candidate,f"work-{i}",1000))
        manifest = self.root/"manifest"
        raw = policy.canonical({"schema_version":1,"generation":state["generation"],
              "policy_state_sha256":bound.digest(policy.canonical(state).encode()),
              "workloads":sorted([self.candidate_id,self.stable_id]),"shadow_only":True}).encode()
        manifest.write_bytes(raw)
        manifest.chmod(0o600)
        self.receipt = executor.start_cohort(self.database,self.stable,self.artifacts,
            manifest,bound.digest(raw),self.states,self.work,"test-cohort")
        self.started = True
        self.addCleanup(self.stop)
        self.path = executor.receipt_path(self.states,"test-cohort")
        self.selected = {"schema_version":1,"cohort_id":"test-cohort",
                         "cohort_sha256":bound.digest(self.path.read_bytes()),
                         "workload_id":self.candidate_id,"boot_id":bound.boot_id(),
                         "port":self.port(self.candidate_id)}
        return self.binding()

    def stop(self):
        if self.started:
            executor.stop_cohort(self.states,"test-cohort")
            self.started = False

    def workdir(self, name):
        return self.work/"test-cohort"/executor.workload_key(name)

    def port(self, name):
        path = self.workdir(name)/"port"
        deadline = time.monotonic()+3
        while time.monotonic()<deadline:
            if path.exists():
                text = path.read_text().strip()
                if text:
                    return int(text)
            time.sleep(.01)
        self.fail("fixture listener did not become ready")

    def binding(self, **changes):
        return bound.Binding(dict(self.selected,**changes),self.states,self.artifacts,
                             self.database,self.stable)

    def test_real_candidate_authentication_and_process_owned_connection(self):
        binding = self.start()
        self.assertIsNone(bound.request(binding,None))
        row = bound.request(binding,TOKEN)
        self.assertTrue(row["ready"])
        self.assertEqual(row["http_status"],200)
        self.assertRegex(row["response_sha256"],r"^[0-9a-f]{64}$")
        self.assertEqual((self.workdir(self.candidate_id)/"requests").read_text(),"anon\nauth\n")
        self.assertNotIn(TOKEN,str(row))
        with self.assertRaises(ValueError):
            bound.request(binding,"incorrect-viewer-123456")

    def test_wrong_process_listener_never_receives_credentials(self):
        self.start()
        binding = self.binding(port=self.port(self.stable_id))
        with patch.object(bound,"DEADLINE",.35):
            with self.assertRaises(ValueError):
                bound.request(binding,TOKEN)
        self.assertFalse((self.workdir(self.stable_id)/"requests").exists())

    def test_open_health_endpoint_refuses_unauthenticated_challenge(self):
        binding = self.start("open")
        with self.assertRaises(ValueError):
            bound.request(binding,None)

    def test_any_bearer_endpoint_refuses_collection_before_window(self):
        binding = self.start("any-bearer")
        with self.assertRaises(ValueError):
            bound.collect(binding,TOKEN,30,150)

    def test_degraded_state_retains_error_and_invalid_body_refuses(self):
        binding = self.start("degraded")
        row = bound.request(binding,TOKEN)
        self.assertFalse(row["ready"])
        self.assertEqual(row["http_status"],503)

    def test_invalid_body_refuses(self):
        binding = self.start("invalid")
        with self.assertRaises(ValueError):
            bound.request(binding,TOKEN)

    def test_selection_and_candidate_identity_refusals(self):
        binding = self.start()
        for changes in ({"boot_id":"00000000-0000-0000-0000-000000000000"},
                        {"cohort_sha256":"0"*64},{"workload_id":self.stable_id},
                        {"workload_id":"absent"}):
            with self.assertRaises(ValueError):
                self.binding(**changes)
        self.stop()
        with self.assertRaises(ValueError):
            binding.check()

    def test_config_changes_refuse(self):
        binding = self.start()
        binding.config.write_bytes(b"changed")
        with self.assertRaises(ValueError):
            binding.check()

    def test_policy_change_during_window_refuses_complete_binding(self):
        binding = self.start()
        self.journal.apply("rollback", {"kind":"rollback", "generation":1,
            "actor":"operator", "reviewer":"reviewer", "target":self.stable},
            int(time.time()))
        with self.assertRaises(ValueError):
            binding.check(complete=True)

    def test_full_real_cli_window_retains_bound_samples_without_authority(self):
        self.start()
        selection = self.root/"selection.json"
        selection.write_bytes(audit.canonical(self.selected))
        genesis = self.root/"genesis.json"
        genesis.write_bytes(audit.canonical(self.stable))
        token = self.root/"token"
        token.write_text(TOKEN)
        token.chmod(0o600)
        cmd = ["python3","-B",str(Path(bound.__file__)),
               "--selection",str(selection),"--selection-sha256",bound.digest(selection.read_bytes()),
               "--state-root",str(self.states),"--artifact-root",str(self.artifacts),
               "--database",str(self.database),"--genesis-release",str(genesis),
               "--token-file",str(token),"--duration","30","--interval-ms","150"]
        result = subprocess.run(cmd,capture_output=True,timeout=45)
        self.assertEqual(result.returncode,0,result.stderr)
        receipt = json.loads(result.stdout)
        self.assertGreaterEqual(receipt["sample_count"],100)
        self.assertEqual(receipt["sample_count"],len(receipt["samples"]))
        self.assertGreaterEqual(receipt["end_ns"]-receipt["start_ns"],30*10**9)
        self.assertEqual(receipt["not_ready_count"],0)
        self.assertTrue(receipt["candidate_connection_attributed"])
        self.assertTrue(receipt["unauthenticated_challenges_refused"])
        self.assertTrue(receipt["wrong_bearer_challenges_refused"])
        for field in ("whole_cohort_coverage","configuration_consumption_independently_verified",
                      "deployment_authorized","execution_authorized"):
            self.assertIs(receipt[field],False)
        self.assertNotIn(TOKEN.encode(),result.stdout)
        self.assertNotIn(str(self.root).encode(),result.stdout)
        self.assertEqual(receipt["release_id"],policy.identity(self.candidate))
        self.assertEqual(receipt["cohort_sha256"],self.selected["cohort_sha256"])
        with self.assertRaises(ValueError):
            policy.health(receipt,self.candidate,1,int(time.time()),int(time.time())-60)
        # Pin mismatch refuses before contacting any candidate.
        calls = (self.workdir(self.candidate_id)/"requests").read_bytes()
        cmd[cmd.index("--selection-sha256")+1] = "0"*64
        result = subprocess.run(cmd,capture_output=True,timeout=5)
        self.assertEqual(result.returncode,1)
        self.assertEqual(result.stdout,b"")
        self.assertEqual(calls,(self.workdir(self.candidate_id)/"requests").read_bytes())


class ParserTests(unittest.TestCase):
    def test_selection_strict_types_and_fields(self):
        valid={"schema_version":1,"cohort_id":"cohort","cohort_sha256":"a"*64,
               "workload_id":"workload","boot_id":"00000000-0000-0000-0000-000000000000","port":1234}
        self.assertEqual(bound.selection(audit.canonical(valid)),valid)
        for changes in ({"port":True},{"port":0},{"port":65536},{"schema_version":True},
                        {"boot_id":"bad"},{"cohort_id":"../bad"},{"extra":1}):
            with self.assertRaises(ValueError):
                bound.selection(audit.canonical(dict(valid,**changes)))

    def test_bounded_response_parser(self):
        valid=b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Type: application/json\r\n\r\n{}"
        for raw,accepted in [(valid,True),
            (valid.replace(b"Content-Length: 2",b"Content-Length: 2\r\nContent-Length: 2"),False),
            (valid.replace(b"Content-Length: 2",b"Transfer-Encoding: chunked"),False),
            (valid.replace(b"Content-Length: 2",b"Content-Length: 99999"),False),
            (valid.replace(b"Content-Length: 2",b"Content-Length: 2\r\nConnection: close"),False),
            (valid+b"extra",False),(valid[:-1],False)]:
            left,right=socket.socketpair()
            with left,right:
                right.sendall(raw)
                right.shutdown(socket.SHUT_WR)
                if accepted:
                    self.assertEqual(bound.read_response(left,time.monotonic()+1)[2],b"{}")
                else:
                    with self.assertRaises(ValueError):
                        bound.read_response(left,time.monotonic()+1)


if __name__ == "__main__":
    unittest.main()
