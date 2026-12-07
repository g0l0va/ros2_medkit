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

#include "ros2_medkit_gateway/core/http/request_audit.hpp"

#include <algorithm>
#include <chrono>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <utility>

#include "ros2_medkit_gateway/core/auth/auth_requirement_policy.hpp"
#include "ros2_medkit_gateway/core/logging.hpp"

namespace ros2_medkit_gateway {
namespace {

class LogAuditSink final : public RequestAuditSink {
 public:
  explicit LogAuditSink(const std::string & logger_name) : logger_(logger_name + ".audit") {
  }

  bool write(const RequestAuditEvent & event) override {
    if (!logger_.enabled(log::Level::kInfo)) {
      return false;
    }

    nlohmann::json record = {{"timestamp_ns", event.timestamp_ns},
                             {"method", event.method},
                             {"path", event.path},
                             {"status", event.status},
                             {"caller", nullptr}};
    if (event.caller) {
      record["caller"] = {{"sub", event.caller->subject}, {"role", role_to_string(event.caller->role)}};
    }
    if (!event.auto_cleared_codes.empty() || event.auto_cleared_codes_truncated) {
      record["auto_cleared_codes"] = event.auto_cleared_codes;
      record["auto_cleared_codes_truncated"] = event.auto_cleared_codes_truncated;
    }

    // Escape control characters and replace incomplete UTF-8 after truncation.
    const std::string line = record.dump(-1, ' ', true, nlohmann::json::error_handler_t::replace);
    log::detail::emit(logger_, log::Level::kInfo, {__FILE__, __func__, __LINE__}, "request_audit %s", line.c_str());
    return true;
  }

 private:
  log::Logger logger_;
};

}  // namespace

std::unique_ptr<RequestAuditSink> make_log_audit_sink(const std::string & logger_name) {
  return std::make_unique<LogAuditSink>(logger_name);
}

RequestAudit::RequestAudit(const AuditConfig & config, std::unique_ptr<RequestAuditSink> sink)
  : mode_(config.enabled ? config.mode : AuditMode::kNone), sink_(std::move(sink)) {
  if (mode_ == AuditMode::kNone) {
    return;
  }
  if (!sink_) {
    throw std::invalid_argument("Request auditing enabled without an audit sink");
  }
  for (const auto & pattern : config.exclude_paths) {
    if (!pattern.empty()) {
      exclusions_.push_back(ConfigurableAuthRequirementPolicy::compile_path_pattern(pattern));
    }
  }
  writer_ = std::thread([this] {
    write_pending();
  });
}

RequestAudit::~RequestAudit() {
  if (writer_.joinable()) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      stopping_ = true;
    }
    pending_.notify_one();
    writer_.join();
  }
}

bool RequestAudit::matches(const std::string & method, const std::string & path) const noexcept {
  if (mode_ == AuditMode::kNone ||
      (mode_ == AuditMode::kWrite && !WriteOnlyAuthRequirementPolicy::is_write_method(method))) {
    return false;
  }
  try {
    return std::none_of(exclusions_.begin(), exclusions_.end(), [&path](const auto & pattern) {
      return std::regex_match(path, pattern);
    });
  } catch (...) {
    // A failed exclusion match must not silence an otherwise auditable request.
    return true;
  }
}

void RequestAudit::complete(const std::string & method, const std::string & path, int status,
                            const CallerIdentity * caller, std::vector<std::string> auto_cleared_codes,
                            bool auto_cleared_codes_truncated) noexcept {
  try {
    constexpr size_t max_field_length = 2048;
    RequestAuditEvent event;
    event.timestamp_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count();
    event.method = method.substr(0, max_field_length);
    event.path = path.substr(0, max_field_length);
    event.status = status;
    if (caller) {
      event.caller = CallerIdentity{caller->subject.substr(0, max_field_length), caller->role};
    }
    event.auto_cleared_codes = std::move(auto_cleared_codes);
    event.auto_cleared_codes_truncated = auto_cleared_codes_truncated;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (queue_.size() == kQueueCapacity) {
        ++dropped_;
        return;
      }
      queue_.push_back(std::move(event));
    }
    pending_.notify_one();
  } catch (...) {
    ++dropped_;
  }
}

RequestAudit::Health RequestAudit::health() const noexcept {
  const auto dropped = dropped_.load(std::memory_order_relaxed);
  return {dropped == 0, dropped};
}

void RequestAudit::write_pending() {
  for (;;) {
    RequestAuditEvent event;
    {
      std::unique_lock<std::mutex> lock(mutex_);
      pending_.wait(lock, [this] {
        return stopping_ || !queue_.empty();
      });
      if (queue_.empty()) {
        return;
      }
      event = std::move(queue_.front());
      queue_.pop_front();
    }
    try {
      if (!sink_->write(event)) {
        ++dropped_;
      }
    } catch (...) {
      ++dropped_;
    }
  }
}

}  // namespace ros2_medkit_gateway
