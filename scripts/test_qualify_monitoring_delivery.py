"""Synthetic protocol and state tests without starting real trading services."""
from datetime import datetime, timedelta, timezone
import http.client
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import qualify_monitoring_delivery as delivery


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.fixture = delivery.Fixture()
        self.fixture.instance = '127.0.0.1:12345'
        self.now = datetime.now(timezone.utc) - timedelta(seconds=2)

    def alert(self, *, resolved=False):
        return {'labels': {'alertname': delivery.ALERT, 'job': 'apexes-engine',
                           'instance': self.fixture.instance, 'severity': 'page'},
                'annotations': {'summary': 'fixture'}, 'startsAt': self.now.isoformat(),
                'endsAt': (self.now + timedelta(seconds=1 if resolved else 60)).isoformat()}

    def test_authenticated_scrape_and_failure_recovery(self):
        self.assertIsNone(self.fixture.scrape(None))
        self.assertIsNone(self.fixture.scrape('Bearer other'))
        authorization = 'Bearer ' + delivery.TOKEN
        self.assertIn(b'apexes_kill_switch_engaged 0', self.fixture.scrape(authorization))
        self.fixture.set_state(deny=True)
        self.assertIsNone(self.fixture.scrape(authorization))
        self.fixture.set_state(engaged=True)
        self.assertIn(b'apexes_kill_switch_engaged 1', self.fixture.scrape(authorization))
        self.assertEqual(self.fixture.snapshot()[:2], (2, 3))

    def test_exact_alert_lifecycle_and_nonmatching_resolution(self):
        self.fixture.observe([self.alert()])
        first = delivery.firing(self.fixture.snapshot()[2])
        self.assertIsNotNone(first)
        # A resolution must belong to this firing and follow observation.
        self.assertIsNone(delivery.resolved([(first[0], first[0], first[2])], first))
        self.assertIsNone(delivery.resolved([(first[0] - timedelta(seconds=1), first[2], first[2])], first))
        end = datetime.now(timezone.utc)
        finished = self.alert(resolved=True)
        finished['endsAt'] = end.isoformat()
        self.fixture.observe([finished])
        self.assertIsNotNone(delivery.resolved(self.fixture.snapshot()[2], first))

    def test_invalid_alert_identity_and_timestamps(self):
        for key, value in [('job', 'other'), ('instance', 'other'), ('severity', 'warn'), ('extra', 'x')]:
            alert = self.alert()
            alert['labels'][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.fixture.observe([alert])
        for key, value in [('startsAt', 'bad'), ('endsAt', self.now.replace(tzinfo=None).isoformat()),
                           ('endsAt', (self.now - timedelta(seconds=1)).isoformat()), ('annotations', {})]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.fixture.observe([dict(self.alert(), **{key: value})])
        self.assertEqual(self.fixture.snapshot()[2], [])

    def test_batch_bound_and_unrelated_alert_not_counted(self):
        unrelated = self.alert()
        unrelated['labels']['alertname'] = 'DifferentAlert'
        self.fixture.observe([unrelated])
        self.assertEqual(self.fixture.snapshot()[2], [])
        for payload in ({}, [], [self.alert()] * 65, [None]):
            with self.assertRaises(ValueError):
                self.fixture.observe(payload)
        with patch.object(delivery, 'MAX_NOTIFICATIONS', 1):
            self.fixture.observe([self.alert()])
            with self.assertRaises(ValueError):
                self.fixture.observe([self.alert()])

    def test_query_requires_exact_single_metric(self):
        metric = {'__name__': 'up', 'job': 'apexes-engine', 'instance': self.fixture.instance}
        row = {'metric': metric, 'value': [1, '1']}
        for result, expected in [([], None), ([row], 1)]:
            with patch.object(delivery, 'request_json', return_value={'status': 'success', 'data': {'resultType': 'vector', 'result': result}}):
                self.assertEqual(delivery.query('unused', 'up', self.fixture.instance, 'up'), expected)
        for result in ([row, row], [dict(row, metric=dict(metric, extra='x'))], [dict(row, value=[1, 'NaN'])]):
            with patch.object(delivery, 'request_json', return_value={'status': 'success', 'data': {'resultType': 'vector', 'result': result}}), self.assertRaises(ValueError):
                delivery.query('unused', 'up', self.fixture.instance, 'up')

    def test_deadline_and_early_child_exit(self):
        process = Mock()
        process.poll.return_value = 1
        predicate = Mock()
        with self.assertRaisesRegex(RuntimeError, 'exited'):
            delivery.wait_for(process, time.monotonic() + 1, 'fixture', predicate)
        predicate.assert_not_called()
        process.poll.return_value = None
        with self.assertRaisesRegex(RuntimeError, 'deadline'):
            delivery.wait_for(process, time.monotonic() - 1, 'fixture', predicate)
        predicate.assert_not_called()

    def test_loopback_http_protocol_and_invalid_body_latches_failure(self):
        with delivery.serve_fixture(self.fixture) as instance:
            host, port = instance.split(':')
            connection = http.client.HTTPConnection(host, int(port), timeout=3)
            try:
                connection.request('GET', '/metrics')
                response = connection.getresponse()
                self.assertEqual(response.status, 401)
                response.read()
                connection.request('GET', '/metrics', headers={'Authorization': 'Bearer ' + delivery.TOKEN})
                response = connection.getresponse()
                self.assertEqual(response.status, 200)
                self.assertIn(b'apexes_kill_switch_engaged 0', response.read())
                body = json.dumps([self.alert()])
                connection.request('POST', '/api/v2/alerts', body=body, headers={'Content-Type': 'application/json'})
                response = connection.getresponse()
                self.assertEqual(response.status, 200)
                response.read()
                self.assertIsNotNone(delivery.firing(self.fixture.snapshot()[2]))
                connection.request('POST', '/api/v2/alerts', body='[{"labels":{},"labels":{}}]', headers={'Content-Type': 'application/json'})
                response = connection.getresponse()
                self.assertEqual(response.status, 400)
                response.read()
                with self.assertRaises(ValueError):
                    self.fixture.snapshot()
            finally:
                connection.close()

    def test_http_rejects_oversized_notification_and_bad_media_type(self):
        for headers, body in [({'Content-Type': 'text/plain'}, '[]'),
                              ({'Content-Type': 'application/json', 'Content-Length': str(delivery.MAX_BODY + 1)}, '[]')]:
            fixture = delivery.Fixture()
            with delivery.serve_fixture(fixture) as instance:
                host, port = instance.split(':')
                connection = http.client.HTTPConnection(host, int(port), timeout=3)
                try:
                    connection.request('POST', '/api/v2/alerts', body=body, headers=headers)
                    response = connection.getresponse()
                    self.assertEqual(response.status, 400)
                    response.read()
                    with self.assertRaises(ValueError):
                        fixture.snapshot()
                finally:
                    connection.close()

    def test_config_only_points_to_selected_loopback_fixture(self):
        config = delivery.config_for(self.fixture.instance, Path('/fixture/rules'), Path('/fixture/token'))
        self.assertEqual(config['rule_files'], ['/fixture/rules'])
        self.assertEqual(config['scrape_configs'][0]['authorization']['credentials_file'], '/fixture/token')
        for section in (config['scrape_configs'], config['alerting']['alertmanagers']):
            self.assertEqual(section[0]['static_configs'], [{'targets': [self.fixture.instance]}])
        self.assertNotIn('remote_write', config)

    def test_cli_refusal_does_not_publish_success_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory) / 'missing-prometheus'
            result = subprocess.run([sys.executable, str(Path(delivery.__file__)), '--prometheus', str(missing)],
                                    capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stdout, b'')
            self.assertNotIn(str(missing).encode(), result.stderr)


if __name__ == '__main__':
    unittest.main()
