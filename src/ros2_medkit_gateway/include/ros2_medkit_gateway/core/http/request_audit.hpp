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

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <regex>
#include <string>
#include <thread>
#include <vector>

#include "ros2_medkit_gateway/core/auth/caller_identity.hpp"
#include "ros2_medkit_gateway/core/config.hpp"

namespace ros2_medkit_gateway {

struct RequestAuditEvent {
  int64_t timestamp_ns{0};
  std::string method;
  std::string path;
  int status{0};
  std::optional<CallerIdentity> caller;
  std::vector<std::string> auto_cleared_codes;
  bool auto_cleared_codes_truncated{false};
};

class RequestAuditSink {
 public:
  virtual ~RequestAuditSink() = default;
  /// Return false if the sink did not accept the event. Sink errors may throw.
  virtual bool write(const RequestAuditEvent & event) = 0;
};

/// Bounded, single-writer audit queue. No sink I/O runs on HTTP workers.
class RequestAudit {
 public:
  struct Health {
    bool healthy;
    uint64_t dropped;
  };

  RequestAudit(const AuditConfig & config, std::unique_ptr<RequestAuditSink> sink);
  ~RequestAudit();

  bool matches(const std::string & method, const std::string & path) const noexcept;
  void complete(const std::string & method, const std::string & path, int status, const CallerIdentity * caller,
                std::vector<std::string> auto_cleared_codes, bool auto_cleared_codes_truncated) noexcept;
  Health health() const noexcept;

 private:
  void write_pending();

  static constexpr size_t kQueueCapacity = 1024;
  AuditMode mode_;
  std::unique_ptr<RequestAuditSink> sink_;
  std::vector<std::regex> exclusions_;
  std::atomic<uint64_t> dropped_{0};
  std::mutex mutex_;
  std::condition_variable pending_;
  std::deque<RequestAuditEvent> queue_;
  bool stopping_{false};
  std::thread writer_;
};

std::unique_ptr<RequestAuditSink> make_log_audit_sink(const std::string & logger_name);

}  // namespace ros2_medkit_gateway
