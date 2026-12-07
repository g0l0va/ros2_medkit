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

#pragma once

#include <optional>
#include <string>
#include <vector>

#include "ros2_medkit_gateway/core/auth/caller_identity.hpp"

namespace httplib {
struct Request;
}

namespace ros2_medkit_gateway::http::detail {

struct RequestContext {
  const httplib::Request * request{nullptr};
  std::optional<CallerIdentity> caller;
  bool audit{false};
  std::vector<std::string> auto_cleared_codes;
  bool auto_cleared_codes_truncated{false};
};

/// cpp-httplib runs pre-routing, route handlers and response preparation on
/// the same worker. The server resets this at both ends of each request.
extern thread_local RequestContext request_context;

const CallerIdentity * request_caller(const httplib::Request & request) noexcept;
void record_audit_auto_clear(const std::string & code) noexcept;

}  // namespace ros2_medkit_gateway::http::detail
