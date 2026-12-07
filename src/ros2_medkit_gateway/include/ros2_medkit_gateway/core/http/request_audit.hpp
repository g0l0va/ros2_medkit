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

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "ros2_medkit_gateway/core/auth/auth_requirement_policy.hpp"
#include "ros2_medkit_gateway/core/auth/caller_identity.hpp"

namespace ros2_medkit_gateway {

struct AuditConfig;

class RequestAuditFilter {
 public:
  explicit RequestAuditFilter(const AuditConfig & config);
  bool records(const std::string & method, const std::string & path) const;

 private:
  AuthRequirement record_for_;
  std::vector<AuthPathPattern> exclude_paths_;
};

struct RequestAuditEntry {
  std::string method;
  std::string path;
  int status;
  std::int64_t response_time_unix_ms;
  std::optional<CallerIdentity> caller;
  std::vector<std::string> cleared_fault_codes;
  std::vector<std::string> auto_cleared_codes;
};

class RequestAuditSink {
 public:
  virtual ~RequestAuditSink() = default;

  /// Runs on the audit worker. Return false when the destination did not accept the entry.
  virtual bool write(const RequestAuditEntry & entry) = 0;
};

class AsyncRequestAudit {
 public:
  explicit AsyncRequestAudit(std::unique_ptr<RequestAuditSink> sink, std::size_t capacity = 1024);
  ~AsyncRequestAudit();

  /// Drop the incoming entry on overflow. Never wait for the sink.
  void enqueue(RequestAuditEntry entry);

  void record_drop() {
    ++dropped_;
  }

  /// Stop accepting entries and drain the queue, after HTTP workers have exited.
  void drain();

  std::size_t audit_dropped_writes() const {
    return dropped_.load();
  }

  /// Destination health is sticky for this process. Queue overflow is tracked separately.
  bool audit_healthy() const {
    return healthy_.load();
  }

 private:
  void run();

  std::unique_ptr<RequestAuditSink> sink_;
  const std::size_t capacity_;
  std::mutex mutex_;
  std::condition_variable ready_;
  std::deque<RequestAuditEntry> queue_;
  bool closing_{false};
  std::atomic<std::size_t> dropped_{0};
  std::atomic<bool> healthy_{true};
  std::thread worker_;
};

}  // namespace ros2_medkit_gateway
