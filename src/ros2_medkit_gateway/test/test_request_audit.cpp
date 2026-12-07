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

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "ros2_medkit_gateway/core/http/request_audit.hpp"

namespace ros2_medkit_gateway {
namespace {

class BlockedSink final : public RequestAuditSink {
 public:
  BlockedSink(std::promise<void> & writing, std::shared_future<void> release, std::vector<std::string> & paths)
    : writing_(writing), release_(std::move(release)), paths_(paths) {
  }

  bool write(const RequestAuditEvent & event) override {
    if (paths_.empty()) {
      writing_.set_value();
      release_.wait();
    }
    paths_.push_back(event.path);
    return true;
  }

 private:
  std::promise<void> & writing_;
  std::shared_future<void> release_;
  std::vector<std::string> & paths_;
};

TEST(RequestAudit, BoundedQueueDropsNewRecordsAndDrainsInOrder) {
  std::promise<void> writing;
  std::promise<void> release;
  std::vector<std::string> paths;
  constexpr size_t burst_size = 2048;
  {
    RequestAudit audit({true, AuditMode::kAll, {}},
                       std::make_unique<BlockedSink>(writing, release.get_future().share(), paths));
    audit.complete("PUT", "/first", 200, nullptr, {}, false);
    EXPECT_EQ(writing.get_future().wait_for(std::chrono::seconds(5)), std::future_status::ready);
    for (size_t i = 0; i < burst_size; ++i) {
      audit.complete("PUT", "/burst/" + std::to_string(i), 200, nullptr, {}, false);
    }
    const auto health = audit.health();
    EXPECT_GT(health.dropped, 0u);
    EXPECT_FALSE(health.healthy);
    release.set_value();
  }

  ASSERT_GT(paths.size(), 1u);
  ASSERT_LT(paths.size(), burst_size + 1);
  EXPECT_EQ(paths.front(), "/first");
  for (size_t i = 1; i < paths.size(); ++i) {
    EXPECT_EQ(paths[i], "/burst/" + std::to_string(i - 1));
  }
}

class FailingSink final : public RequestAuditSink {
 public:
  bool write(const RequestAuditEvent &) override {
    throw std::runtime_error("audit write failure");
  }
};

TEST(RequestAudit, SinkFailureCountsAsDroppedAndIsVisibleInHealth) {
  RequestAudit audit({true, AuditMode::kAll, {}}, std::make_unique<FailingSink>());
  audit.complete("PUT", "/test", 200, nullptr, {}, false);

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (audit.health().healthy && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const auto health = audit.health();
  EXPECT_EQ(health.dropped, 1u);
  EXPECT_FALSE(health.healthy);
}

}  // namespace
}  // namespace ros2_medkit_gateway
