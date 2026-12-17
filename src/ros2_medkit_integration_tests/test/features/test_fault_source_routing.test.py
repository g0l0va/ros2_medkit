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

"""Scoped GET, global SSE and typed triggers agree on direct fault reporters."""

from contextlib import ExitStack
import http.client
import json
import os
import queue
import socket
import threading
import time
import unittest
from urllib.parse import urlsplit

from ament_index_python.packages import get_package_prefix
import launch_testing
import rclpy
from rclpy.context import Context
from rclpy.executors import SingleThreadedExecutor
import requests
from ros2_medkit_msgs.srv import ReportFault

from ros2_medkit_test_utils.constants import ALLOWED_EXIT_CODES
from ros2_medkit_test_utils.gateway_test_case import GatewayTestCase
from ros2_medkit_test_utils.launch_helpers import create_test_launch
from ros2_medkit_test_utils.ros_graph import wait_until


def generate_test_description():
    plugin = os.path.join(get_package_prefix('ros2_medkit_integration_tests'),
                          'lib', 'ros2_medkit_integration_tests',
                          'libtopics_test_plugin.so')
    return create_test_launch(
        demo_nodes=[], fault_manager=True,
        fault_manager_params={'confirmation_threshold': -1, 'healing_threshold': 0,
                              'healing_enabled': True, 'snapshots.rosbag.enabled': False},
        # Six stream pairs can retain server slots until their next write after
        # client shutdown. Leave four HTTP workers for ordinary requests too.
        gateway_params={'discovery.mode': 'runtime_only', 'triggers.enabled': True,
                        'sse.max_clients': 12, 'server.http_thread_pool_size': 16,
                        'plugins': ['topics_test'], 'plugins.topics_test.path': plugin},
    )


class LiveFaultStream:
    """Live HTTP reader with a public socket handle for bounded cancellation."""

    def __init__(self, url, code):
        target = urlsplit(url)
        self.connection = http.client.HTTPConnection(target.hostname, target.port, timeout=25)
        self.events = queue.Queue()
        self.stop = threading.Event()
        try:
            self.connection.request('GET', target.path)
            # Keep the socket even if getresponse detaches it for Connection: close.
            self.socket = self.connection.sock
            self.response = self.connection.getresponse()
            if self.response.status != 200:
                self.response.close()
                raise AssertionError(f'SSE returned {self.response.status}: {url}')
        except Exception:
            self.connection.close()
            raise

        def read():
            try:
                while not self.stop.is_set():
                    line = self.response.readline()
                    if not line:
                        break
                    if line.startswith(b'data:'):
                        payload = json.loads(line[5:])
                        self.events.put(payload)
                        fault = payload.get('fault', payload.get('payload', {}))
                        kind = payload.get('event_type', fault.get('event_type'))
                        if fault.get('fault_code') == code and kind == 'fault_cleared':
                            break
            except Exception as error:
                if not self.stop.is_set():
                    self.events.put(error)

        self.thread = threading.Thread(target=read, daemon=True)
        self.thread.start()

    def close(self):
        self.stop.set()
        # Wake a blocked read on failure; response.close() alone can wait for
        # the reader's buffered-I/O lock until the next keepalive or timeout.
        try:
            self.socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass  # The peer may already have disconnected.
        self.thread.join(timeout=2)
        if self.thread.is_alive():
            raise AssertionError('SSE reader did not terminate after socket shutdown')
        self.response.close()
        self.connection.close()


class TestFaultSourceRouting(GatewayTestCase):
    MIN_EXPECTED_APPS = 0

    def test_scoped_get_stream_and_typed_triggers(self):
        context = Context()
        rclpy.init(context=context)
        self.addCleanup(context.shutdown)
        executor = SingleThreadedExecutor(context=context)
        self.addCleanup(executor.shutdown)
        reporter = rclpy.create_node('routing_reporter', context=context)
        self.addCleanup(reporter.destroy_node)
        executor.add_node(reporter)
        for namespace in ('/a', '/b'):
            camera = rclpy.create_node('camera', namespace=namespace, context=context)
            self.addCleanup(camera.destroy_node)
        client = reporter.create_client(ReportFault, '/fault_manager/report_fault')
        self.assertTrue(client.wait_for_service(timeout_sec=20))

        def discovered():
            apps = requests.get(f'{self.BASE_URL}/apps', timeout=5).json()['items']
            return {'a_camera', 'b_camera', 'plugin_dev'} <= {a['id'] for a in apps}

        self.assertTrue(wait_until(discovered, timeout=30),
                        'Expected camera and plugin apps were not discovered')

        cases = [('components', 'test_plugin_comp', 'test_plugin_comp'),
                 ('apps', 'plugin_dev', 'plugin_dev'),
                 ('apps', 'plugin_dev', 'plugin_dev/sub'),
                 ('apps', 'a_camera', '/a/camera'),
                 ('apps', 'b_camera', '/b/camera'),
                 ('apps', 'b_camera', '/b/camera/diagnostic_updater')]
        for index, (kind, entity_id, source) in enumerate(cases):
            with self.subTest(source=source):
                url = f'{self.BASE_URL}/{kind}/{entity_id}'
                result = requests.post(f'{url}/triggers', timeout=5, json={
                    'resource': f'/api/v1/{kind}/{entity_id}/faults',
                    'trigger_condition': {'condition_type': 'OnChange'},
                    'multishot': True,
                })
                self.assertEqual(result.status_code, 201, result.text)
                trigger_url = f"{url}/triggers/{result.json()['id']}"
                # Establish both live readers before any reports. Priming proves
                # that both volatile ROS subscriptions are receiving events.
                code = f'SOURCE_ROUTING_{index}'
                streams = []
                with ExitStack() as cleanup:
                    cleanup.callback(requests.delete, trigger_url, timeout=5)
                    for endpoint in (f'{self.BASE_URL}/faults/stream',
                                     f'{trigger_url}/events'):
                        stream = LiveFaultStream(endpoint, code)
                        cleanup.callback(stream.close)
                        streams.append(stream)
                    deadline = time.monotonic() + 30
                    ready = [False, False]
                    attempt = 0
                    while not all(ready) and time.monotonic() < deadline:
                        prime_code = f'ROUTING_PRIME_{index}_{attempt}'
                        self._report(client, executor, prime_code, entity_id,
                                     ReportFault.Request.EVENT_FAILED)
                        for n, stream in enumerate(streams):
                            try:
                                self._event(stream.events, prime_code,
                                            'fault_confirmed', timeout=1)
                                ready[n] = True
                            except queue.Empty:
                                pass
                        attempt += 1
                    self.assertTrue(all(ready), 'Fault subscriptions never became live')
                    for event_kind, report_kind in [
                            ('fault_confirmed', ReportFault.Request.EVENT_FAILED),
                            ('fault_cleared', ReportFault.Request.EVENT_PASSED)]:
                        self._report(client, executor, code, source, report_kind)
                        payload = self._event(streams[0].events, code, event_kind)
                        self.assertEqual(payload['x-medkit'],
                                         {'entity_type': kind, 'entity_id': entity_id})
                        trigger = self._event(streams[1].events, code, event_kind)
                        self.assertEqual(trigger['payload']['reporting_sources'], [source])
                        status = 'CONFIRMED' if event_kind == 'fault_confirmed' else 'HEALED'
                        self.assertEqual(payload['fault']['status'], status)
                        self.assertEqual(trigger['payload']['status'], status)
                        if event_kind == 'fault_confirmed':
                            scoped = requests.get(f'{url}/faults', timeout=5)
                            self.assertEqual(scoped.status_code, 200, scoped.text)
                            self.assertIn(code, scoped.text)

    def _report(self, client, executor, code, source, event_type):
        request = ReportFault.Request()
        request.fault_code = code
        request.source_id = source
        request.severity = 2
        request.description = 'Fault source routing regression'
        request.event_type = event_type
        future = client.call_async(request)
        executor.spin_until_future_complete(future, timeout_sec=10)
        self.assertTrue(future.done(), 'report_fault timed out')
        self.assertTrue(future.result().accepted)

    def _event(self, events, code, event_kind, timeout=20):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            payload = events.get(timeout=max(0.001, deadline - time.monotonic()))
            if isinstance(payload, Exception):
                raise payload
            # Global SSE wraps the fault in "fault"; trigger envelopes use "payload".
            fault = payload.get('fault', payload.get('payload', {}))
            kind = payload.get('event_type', fault.get('event_type'))
            if fault.get('fault_code') == code and kind == event_kind:
                return payload
        raise queue.Empty


@launch_testing.post_shutdown_test()
class TestShutdown(unittest.TestCase):
    def test_exit_codes(self, proc_info):
        for info in proc_info:
            self.assertIn(info.returncode, ALLOWED_EXIT_CODES)
