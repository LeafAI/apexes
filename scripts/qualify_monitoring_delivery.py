#!/usr/bin/env python3
"""Disposable loopback-only Prometheus scrape and notification qualification."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, HTTPRedirectHandler

from production_release_gate import unique_pairs

RULES = Path(__file__).resolve().parents[1] / 'deploy/prometheus/alerts.yml'
VERSION = '3.16.0'
TOKEN = 'synthetic-qualification-viewer-only'
ALERT = 'ApexesKillSwitchEngaged'
MAX_BODY = 256 * 1024
MAX_NOTIFICATIONS = 128
DEADLINE = 60


def require(ok, message):
    if not ok:
        raise ValueError(message)


def timestamp(value):
    require(type(value) is str and len(value) <= 64, 'invalid notification timestamp')
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    require(parsed.tzinfo is not None, 'notification timestamp lacks timezone')
    return parsed


class Fixture:
    """Thread-safe synthetic exporter and Alertmanager v2 API observation."""
    def __init__(self):
        self.lock = threading.Lock()
        self.engaged = False
        self.deny = False
        self.accepted = 0
        self.denied = 0
        self.notifications = []
        self.errors = []
        self.instance = None

    def set_state(self, *, engaged=False, deny=False):
        with self.lock:
            self.engaged = engaged
            self.deny = deny

    def scrape(self, authorization):
        with self.lock:
            if self.deny or authorization != 'Bearer ' + TOKEN:
                self.denied += 1
                return None
            self.accepted += 1
            return (f'apexes_kill_switch_engaged {int(self.engaged)}\n'
                    'apexes_market_data_idle_seconds 0\n'
                    'apexes_unflattened_positions 0\n').encode('ascii')

    def observe(self, payload):
        require(type(payload) is list and 0 < len(payload) <= 64, 'invalid notification batch')
        captured = []
        for alert in payload:
            require(type(alert) is dict and type(alert.get('labels')) is dict, 'invalid alert envelope')
            labels = alert['labels']
            if labels.get('alertname') != ALERT:
                continue
            require(labels == {'alertname': ALERT, 'job': 'apexes-engine',
                               'instance': self.instance, 'severity': 'page'}, 'unexpected alert labels')
            require(type(alert.get('annotations')) is dict and bool(alert['annotations'].get('summary')),
                    'missing alert summary')
            start, end = timestamp(alert.get('startsAt')), timestamp(alert.get('endsAt'))
            observed = datetime.now(timezone.utc)
            require(start <= end and start <= observed, 'invalid alert lifecycle timestamps')
            captured.append((start, end, observed))
        with self.lock:
            require(len(self.notifications) + len(captured) <= MAX_NOTIFICATIONS, 'notification capacity exceeded')
            self.notifications.extend(captured)

    def failure(self):
        with self.lock:
            if not self.errors:
                self.errors.append('fixture refused unexpected request')

    def snapshot(self):
        with self.lock:
            require(not self.errors, 'fixture rejected notification protocol')
            return self.accepted, self.denied, list(self.notifications)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(3)

    def respond(self, status, body=b'', content_type='text/plain; version=0.0.4'):
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path != '/metrics':
            self.respond(404)
            return
        auth = self.headers.get_all('Authorization', [])
        body = self.server.fixture.scrape(auth[0] if len(auth) == 1 else None)
        self.respond(401 if body is None else 200, body or b'')

    def do_POST(self):
        if self.path != '/api/v2/alerts':
            self.respond(404)
            return
        try:
            lengths = self.headers.get_all('Content-Length', [])
            require(len(lengths) == 1 and lengths[0].isascii() and lengths[0].isdigit(),
                    'ambiguous notification length')
            length = int(lengths[0])
            require(0 < length <= MAX_BODY and not self.headers.get('Transfer-Encoding'), 'invalid notification size')
            require(self.headers.get_content_type() == 'application/json', 'invalid notification media type')
            raw = self.rfile.read(length)
            require(len(raw) == length, 'incomplete notification')
            self.server.fixture.observe(json.loads(raw.decode('utf-8'), object_pairs_hook=unique_pairs))
        except (ValueError, TypeError, OSError, RecursionError, OverflowError):
            self.server.fixture.failure()
            self.respond(400)
            return
        self.respond(200)


@contextmanager
def serve_fixture(fixture):
    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        server.fixture = fixture
        fixture.instance = f'127.0.0.1:{server.server_port}'
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield fixture.instance
        finally:
            server.shutdown()
            worker.join(timeout=5)


def config_for(instance, rules, token):
    # JSON is also YAML; no environment-derived discovery or outbound endpoint.
    return {'global': {'scrape_interval': '1s', 'scrape_timeout': '500ms',
                       'evaluation_interval': '1s'},
            'rule_files': [str(rules)],
            'scrape_configs': [{'job_name': 'apexes-engine', 'metrics_path': '/metrics',
                                'authorization': {'type': 'Bearer', 'credentials_file': str(token)},
                                'static_configs': [{'targets': [instance]}]}],
            'alerting': {'alertmanagers': [{'api_version': 'v2', 'timeout': '2s',
                                           'static_configs': [{'targets': [instance]}]}]}}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


def request_json(address, path):
    opener = build_opener(ProxyHandler({}), NoRedirect())
    with opener.open('http://' + address + path, timeout=2) as response:
        data = response.read(MAX_BODY + 1)
        require(len(data) <= MAX_BODY, 'Prometheus response exceeds capacity')
        return json.loads(data.decode('utf-8'), object_pairs_hook=unique_pairs)


def query(address, expression, instance, metric):
    result = request_json(address, '/api/v1/query?' + urlencode({'query': expression}))
    require(type(result) is dict and result.get('status') == 'success', 'Prometheus query failed')
    data = result['data']
    require(data['resultType'] == 'vector', 'unexpected query result type')
    values = data['result']
    if not values:
        return None
    require(len(values) == 1, 'ambiguous query result')
    value = values[0]
    require(value['metric'] == {'__name__': metric, 'job': 'apexes-engine', 'instance': instance},
            'unexpected scrape identity')
    require(type(value['value']) is list and len(value['value']) == 2 and value['value'][1] in ('0', '1'),
            'unexpected scrape value')
    return int(value['value'][1])


def wait_for(process, deadline, description, predicate):
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError('Prometheus exited before qualification completed')
        try:
            result = predicate()
            if result:
                return result
        except HTTPError as error:
            if error.code not in (503, 502):
                raise
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(0.1)
    raise RuntimeError('qualification deadline: ' + description)


def firing(notifications):
    return next((event for event in notifications if event[1] > event[2]), None)


def resolved(notifications, first):
    return next((event for event in notifications if event[0] == first[0]
                 and event[1] <= event[2] and event[1] >= first[2]
                 and event[2] >= first[2]), None)


@contextmanager
def prometheus_process(binary, root, config):
    # Reserve a local port briefly; another binder can cause refusal but must
    # never be interpreted as our child. All endpoints are synthetic loopback.
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    address = f'127.0.0.1:{port}'
    args = [str(binary), '--config.file=' + str(config),
            '--storage.tsdb.path=' + str(root / 'tsdb'), '--web.listen-address=' + address,
            '--rules.alert.resend-delay=1s', '--log.level=warn']
    with (root / 'prometheus.log').open('wb') as log:
        process = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT,
                                   env={'PATH': os.defpath, 'LC_ALL': 'C', 'TZ': 'UTC', 'HOME': str(root)})
        try:
            yield process, address
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def qualify(binary):
    binary = Path(binary).resolve(strict=True)
    version = subprocess.run([str(binary), '--version'], capture_output=True, text=True, check=True, timeout=5,
                             env={'PATH': os.defpath, 'LC_ALL': 'C'}).stdout
    require(version.startswith('prometheus, version ' + VERSION + ' '), 'unexpected Prometheus version')
    rules = RULES.read_bytes()
    require(0 < len(rules) <= MAX_BODY, 'invalid rule file size')
    fixture = Fixture()
    with tempfile.TemporaryDirectory(prefix='apexes-monitoring-') as temporary, serve_fixture(fixture) as instance:
        root = Path(temporary)
        rule_file, token, config = root / 'alerts.yml', root / 'viewer-token', root / 'prometheus.yml'
        rule_file.write_bytes(rules)
        token.write_text(TOKEN + '\n')
        token.chmod(0o600)
        config.write_text(json.dumps(config_for(instance, rule_file, token)))
        with prometheus_process(binary, root, config) as (process, address):
            deadline = time.monotonic() + DEADLINE
            def wait(description, predicate):
                return wait_for(process, deadline, description, predicate)
            def sample(metric):
                return query(address, metric + '{job="apexes-engine"}', instance, metric)
            wait('initial authenticated scrape', lambda: fixture.snapshot()[0] > 0 and sample('up') == 1
                 and sample('apexes_kill_switch_engaged') == 0)
            require(not fixture.snapshot()[2], 'unexpected initial alert')
            fixture.set_state(deny=True)
            wait('rejected scrape', lambda: fixture.snapshot()[1] > 0 and sample('up') == 0)
            accepted_before_recovery = fixture.snapshot()[0]
            fixture.set_state()
            wait('scrape recovery', lambda: fixture.snapshot()[0] > accepted_before_recovery
                 and sample('up') == 1 and sample('apexes_kill_switch_engaged') == 0)
            require(not fixture.snapshot()[2], 'unexpected alert before engagement')
            engaged_at = datetime.now(timezone.utc)
            fixture.set_state(engaged=True)
            wait('engaged scrape', lambda: sample('apexes_kill_switch_engaged') == 1)
            first = wait('firing notification', lambda: firing(fixture.snapshot()[2]))
            require(first[0] >= engaged_at, 'firing predates selected engagement')
            fixture.set_state()
            wait('cleared scrape', lambda: sample('up') == 1 and sample('apexes_kill_switch_engaged') == 0)
            wait('resolved notification', lambda: resolved(fixture.snapshot()[2], first))
            accepted, denied, notifications = fixture.snapshot()
            require(process.poll() is None, 'Prometheus stopped unexpectedly')
            return {'schema_version': 1, 'kind': 'synthetic_prometheus_notification_delivery',
                    'prometheus_version': VERSION, 'rules_sha256': hashlib.sha256(rules).hexdigest(),
                    'alert': ALERT, 'severity': 'page', 'authenticated_scrape_observed': accepted > 0,
                    'rejected_scrape_observed': denied > 0, 'scrape_recovered': True,
                    'firing_notification_observed': True, 'resolved_notification_observed': True,
                    'selected_notification_count': len(notifications),
                    'external_pager_qualified': False, 'deployment_authorized': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prometheus', required=True, type=Path)
    args = parser.parse_args()
    try:
        result = qualify(args.prometheus)
    except (ValueError, RuntimeError, OSError, subprocess.SubprocessError, KeyError, TypeError):
        print('Synthetic monitoring delivery qualification refused', file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == '__main__':
    sys.exit(main())
