// Copyright 2026 g0l0va
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "ros2_medkit_gateway/http/detail/request_context.hpp"

namespace ros2_medkit_gateway::http::detail {

thread_local RequestContext request_context;

const CallerIdentity * request_caller(const httplib::Request & request) noexcept {
  if (request_context.request != &request || !request_context.caller) {
    return nullptr;
  }
  return &*request_context.caller;
}

void record_audit_auto_clear(const std::string & code) noexcept {
  if (!request_context.audit) {
    return;
  }
  constexpr size_t max_codes = 32;
  constexpr size_t max_code_length = 256;
  if (request_context.auto_cleared_codes.size() == max_codes || code.size() > max_code_length) {
    request_context.auto_cleared_codes_truncated = true;
    return;
  }
  try {
    request_context.auto_cleared_codes.push_back(code);
  } catch (...) {
    request_context.auto_cleared_codes_truncated = true;
  }
}

}  // namespace ros2_medkit_gateway::http::detail
