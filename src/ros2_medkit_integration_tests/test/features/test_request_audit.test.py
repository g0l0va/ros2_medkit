#!/usr/bin/env python3
# Copyright 2026 g0l0va
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check request audit records produced by real HTTP reads and writes."""

import json
import secrets
import time
import unittest

from launch import LaunchDescription
import launch_testing
import launch_testing.actions
import requests

from ros2_medkit_test_utils.audit import request_audit_records
from ros2_medkit_test_utils.constants import (
    ALLOWED_EXIT_CODES,
    API_BASE_PATH,
    get_test_port,
    get_time_scale,
)
from ros2_medkit_test_utils.launch_helpers import create_gateway_node

SETTINGS = {
    'write': {'audit.enabled': True, 'audit.record_for': 'write'},
    'all': {
        'audit.enabled': True,
        'audit.record_for': 'all',
        'audit.exclude_paths': ['/api/v1/health', '/api/v1/docs/**'],
    },
    'none': {'audit.enabled': True, 'audit.record_for': 'none'},
    'disabled': {
        'audit.enabled': False,
        'audit.record_for': 'all',
        'audit.exclude_paths': ['/api/v1/health'],
    },
    'default': {},
    'filtered': {'audit.enabled': True, 'audit.record_for': 'write'},
}
PORTS = {mode: get_test_port(index) for index, mode in enumerate(SETTINGS)}
CLIENTS = {
    'audit-admin': (secrets.token_urlsafe(24), 'admin'),
    'audit-viewer': (secrets.token_urlsafe(24), 'viewer'),
}
AUDITED_MODES = ('write', 'all', 'filtered')
DOWNLOAD_PATH = '/apps/audit-probe/bulk-data/rosbags/test/files/1'
EARLY_QUERY_MARKER = 'audit-early-query-marker'


def generate_test_description():
    nodes = {
        mode: create_gateway_node(
            port=PORTS[mode],
            name=f'gateway_audit_{mode}',
            ros_arguments=['--log-level', 'gateway_audit_filtered.audit:=warn']
            if mode == 'filtered' else None,
            extra_params={
                'auth.enabled': True,
                'auth.jwt_secret': secrets.token_urlsafe(32),
                'auth.require_auth_for': 'write',
                'auth.clients': [
                    f'{client_id}:{secret}:{role}'
                    for client_id, (secret, role) in CLIENTS.items()
                ],
                **settings,
            },
        )
        for mode, settings in SETTINGS.items()
    }
    return (
        LaunchDescription([*nodes.values(), launch_testing.actions.ReadyToTest()]),
        {'gateways': nodes},
    )


def _url(mode, path):
    return f'http://127.0.0.1:{PORTS[mode]}{API_BASE_PATH}{path}'


def _wait_for_settings(mode, expected_audit=None):
    deadline = time.monotonic() + 25 * get_time_scale()
    while time.monotonic() < deadline:
        try:
            response = requests.get(_url(mode, '/health'), timeout=2)
            if response.ok:
                health = response.json()
                if expected_audit is None or health.get('x-medkit-audit') == expected_audit:
                    return health
        except requests.RequestException:
            pass
        time.sleep(0.1)
    raise AssertionError(f'Gateway {mode} did not report expected health: {expected_audit}')


def _token(session, mode, client_id):
    secret, _ = CLIENTS[client_id]
    response = session.post(_url(mode, '/auth/authorize'), json={
        'grant_type': 'client_credentials',
        'client_id': client_id,
        'client_secret': secret,
    }, timeout=5)
    response.raise_for_status()
    return response.json()['access_token']


def _write_probe(session, mode, token, path='/apps/missing-audit-probe/configurations/probe'):
    return session.put(
        _url(mode, path), json={'value': False},
        headers={'Authorization': f'Bearer {token}'}, timeout=5,
    )


def _wait_for_gateway_app(session, mode):
    path = f'/apps/gateway_audit_{mode}/configurations/use_sim_time'
    deadline = time.monotonic() + 15 * get_time_scale()
    while time.monotonic() < deadline:
        if session.get(_url(mode, path), timeout=2).ok:
            return path
        time.sleep(0.1)
    raise AssertionError(f'Gateway {mode} did not discover its own use_sim_time parameter')


class TestRequestAudit(unittest.TestCase):
    def test_submit_reads_and_writes(self):
        for mode in SETTINGS:
            with self.subTest(mode=mode), requests.Session() as session:
                health = _wait_for_settings(mode)
                self.assertEqual('x-medkit-audit' in health, mode in AUDITED_MODES)
                if 'x-medkit-audit' in health:
                    self.assertEqual(health['x-medkit-audit'], {'healthy': True, 'dropped': 0})

                if mode == 'filtered':
                    self.assertEqual(_write_probe(session, mode, 'invalid').status_code, 401)
                    _wait_for_settings(mode, expected_audit={'healthy': False, 'dropped': 1})
                    continue

                admin = _token(session, mode, 'audit-admin')
                if mode == 'write':
                    path = _wait_for_gateway_app(session, mode)
                    result = _write_probe(session, mode, admin, path)
                    self.assertEqual(result.status_code, 200)
                    self.assertIs(result.json()['data'], False)
                else:
                    self.assertEqual(_write_probe(session, mode, admin).status_code, 404)
                self.assertEqual(session.get(_url(mode, '/apps'), timeout=5).status_code, 200)

                if mode == 'all':
                    viewer = _token(session, mode, 'audit-viewer')
                    self.assertEqual(_write_probe(session, mode, viewer).status_code, 403)
                    self.assertEqual(session.get(
                        _url(mode, '/version-info?do_not_log=secret'),
                        headers={'Authorization': f'Bearer {admin}'}, timeout=5,
                    ).status_code, 200)
                    self.assertEqual(session.get(
                        _url(mode, '/version-info'),
                        headers={'Authorization': 'Bearer invalid', 'X-Client-Id': 'untrusted'},
                        timeout=5,
                    ).status_code, 200)
                    session.get(_url(mode, '/docs/apps'), timeout=5)
                    headers = {'Authorization': f'Bearer {admin}', 'Range': 'bytes=invalid'}
                    for path in (DOWNLOAD_PATH, '/docs/apps'):
                        response = session.get(
                            _url(mode, path), headers=headers,
                            params={'probe': EARLY_QUERY_MARKER}, timeout=5,
                        )
                        self.assertEqual(response.status_code, 416)


@launch_testing.post_shutdown_test()
class TestAuditRecords(unittest.TestCase):
    def test_records(self, proc_info, proc_output, gateways):
        for mode, node in gateways.items():
            with self.subTest(mode=mode):
                launch_testing.asserts.assertExitCodes(
                    proc_info, process=node, allowable_exit_codes=ALLOWED_EXIT_CODES,
                )
                records = request_audit_records(proc_output, node)
                if mode not in ('write', 'all'):
                    self.assertEqual(records, [])
                    continue
                methods = {record['method'] for record in records}
                self.assertEqual(methods, {'POST', 'PUT'} if mode == 'write'
                                 else {'GET', 'POST', 'PUT'})
                writes = [record for record in records if record['method'] == 'PUT']
                self.assertEqual(writes[0]['caller'], {'sub': 'audit-admin', 'role': 'admin'})
                self.assertEqual(writes[0]['status'], 200 if mode == 'write' else 404)
                self.assertGreater(writes[0]['timestamp_ns'], 0)
                if mode == 'all':
                    self.assertEqual(len(writes), 2)
                    self.assertEqual(writes[1]['caller'],
                                     {'sub': 'audit-viewer', 'role': 'viewer'})
                    self.assertEqual(writes[1]['status'], 403)
                    reads = [
                        (record['path'], record['status'], record['caller'])
                        for record in records if record['method'] == 'GET'
                    ]
                    self.assertEqual(reads, [
                        ('/api/v1/apps', 200, None),
                        ('/api/v1/version-info', 200, {'sub': 'audit-admin', 'role': 'admin'}),
                        ('/api/v1/version-info', 200, None),
                        (f'{API_BASE_PATH}{DOWNLOAD_PATH}', 416, None),
                    ])
                    early_record = next(record for record in records if record['status'] == 416)
                    self.assertEqual(set(early_record), {
                        'timestamp_ns', 'method', 'path', 'status', 'caller',
                    })
                    self.assertNotIn(EARLY_QUERY_MARKER, json.dumps(early_record))
