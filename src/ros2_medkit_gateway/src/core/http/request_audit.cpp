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

#include "ros2_medkit_gateway/core/http/request_audit.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include "ros2_medkit_gateway/core/config.hpp"

namespace ros2_medkit_gateway {

RequestAuditFilter::RequestAuditFilter(const AuditConfig & config)
  : record_for_(config.enabled ? config.record_for : AuthRequirement::NONE) {
  if (record_for_ != AuthRequirement::NONE) {
    exclude_paths_.reserve(config.exclude_paths.size());
    for (const auto & pattern : config.exclude_paths) {
      exclude_paths_.emplace_back(pattern);
    }
  }
}

bool RequestAuditFilter::records(const std::string & method, const std::string & path) const {
  if (record_for_ == AuthRequirement::NONE || method.empty() || path.empty()) {
    return false;
  }
  if (record_for_ == AuthRequirement::WRITE && !WriteOnlyAuthRequirementPolicy::is_write_method(method)) {
    return false;
  }
  return std::none_of(exclude_paths_.begin(), exclude_paths_.end(), [&](const AuthPathPattern & pattern) {
    return pattern.matches(path);
  });
}

AsyncRequestAudit::AsyncRequestAudit(std::unique_ptr<RequestAuditSink> sink, std::size_t capacity)
  : sink_(std::move(sink)), capacity_(capacity) {
  if (!sink_ || capacity_ == 0) {
    throw std::invalid_argument("Request auditing requires a sink and positive queue capacity");
  }
  worker_ = std::thread(&AsyncRequestAudit::run, this);
}

AsyncRequestAudit::~AsyncRequestAudit() {
  drain();
}

void AsyncRequestAudit::enqueue(RequestAuditEntry entry) {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (closing_ || queue_.size() == capacity_) {
      ++dropped_;
      return;
    }
    queue_.push_back(std::move(entry));
  }
  ready_.notify_one();
}

void AsyncRequestAudit::drain() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    closing_ = true;
  }
  ready_.notify_one();
  if (worker_.joinable()) {
    worker_.join();
  }
}

void AsyncRequestAudit::run() {
  for (;;) {
    std::unique_lock<std::mutex> lock(mutex_);
    ready_.wait(lock, [this] {
      return closing_ || !queue_.empty();
    });
    if (queue_.empty()) {
      return;
    }
    auto entry = std::move(queue_.front());
    queue_.pop_front();
    lock.unlock();

    try {
      if (sink_->write(entry)) {
        continue;
      }
    } catch (...) {
      // A broken sink cannot stop this worker from draining remaining entries.
    }
    healthy_ = false;
    ++dropped_;
  }
}

}  // namespace ros2_medkit_gateway
