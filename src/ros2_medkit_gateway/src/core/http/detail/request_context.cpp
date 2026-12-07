// Copyright 2026 bburda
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

#include "ros2_medkit_gateway/core/aggregation/peer_json.hpp"
#include "ros2_medkit_gateway/http/typed_router.hpp"

namespace ros2_medkit_gateway::http::detail {

thread_local RequestContext request_context;

const CallerIdentity * verified_caller(const httplib::Request & request) {
  return request_context.request == &request && request_context.caller ? &*request_context.caller : nullptr;
}

}  // namespace ros2_medkit_gateway::http::detail

namespace ros2_medkit_gateway::http {

bool TypedRequest::fault_audit_active() const noexcept {
  const auto & context = detail::request_context;
  return context.request == &req_ && context.audit_eligible && context.audit_entry_complete;
}

void TypedRequest::record_fault_clear(std::optional<std::string_view> confirmed_code,
                                      const nlohmann::json & clear_result) const noexcept {
  if (!fault_audit_active()) {
    return;
  }
  auto & context = detail::request_context;
  try {
    if (confirmed_code) {
      context.cleared_fault_codes.emplace_back(*confirmed_code);
    }
    const auto cascade = clear_result.find("auto_cleared_codes");
    if (cascade == clear_result.end() || !cascade->is_array()) {
      return;
    }
    for (const auto & code : *cascade) {
      if (const auto * value = code.get_ptr<const std::string *>(); value && !value->empty()) {
        context.auto_cleared_codes.push_back(*value);
      }
    }
  } catch (...) {
    context.audit_entry_complete = false;
  }
}

void TypedRequest::record_forwarded_fault_clear(const httplib::Response & answer) const noexcept {
  if (!fault_audit_active() || answer.status != 200) {
    return;
  }
  try {
    if (is_json_media_type(answer.get_header_value("Content-Type"))) {
      if (const auto outline = outline_peer_json(answer.body, {"auto_cleared_codes/[]"})) {
        record_fault_clear(std::nullopt, outline->values);
      }
    }
  } catch (...) {
    detail::request_context.audit_entry_complete = false;
  }
}

}  // namespace ros2_medkit_gateway::http
