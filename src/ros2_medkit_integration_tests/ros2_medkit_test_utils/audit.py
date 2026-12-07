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

"""Read request-audit logs in gateway launch tests."""

import json

LOG_PREFIX = 'request_audit '


def request_audit_records(proc_output, node):
    """Return the JSON request-audit records emitted by a launch process."""
    log = ''.join(chunk.text.decode(errors='replace') for chunk in proc_output[node])
    return [
        json.loads(line.split(LOG_PREFIX, 1)[1])
        for line in log.splitlines() if LOG_PREFIX in line
    ]
