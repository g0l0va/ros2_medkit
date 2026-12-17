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

#include "ros2_medkit_gateway/core/models/thread_safe_entity_cache.hpp"

#include <gtest/gtest.h>

#include "ros2_medkit_gateway/core/faults/fault_scope.hpp"

#include <atomic>
#include <set>
#include <string>
#include <thread>
#include <vector>

using namespace ros2_medkit_gateway;

static App mkapp(const std::string & id) {
  App a;
  a.id = id;
  a.name = id;
  a.component_id = "host";
  return a;
}
static Component mkcomp(const std::string & id) {
  Component c;
  c.id = id;
  c.name = id;
  return c;
}

TEST(EntityCacheIncremental, NoChangeDoesNotBumpGeneration) {
  ThreadSafeEntityCache c(64);
  std::vector<App> apps{mkapp("a"), mkapp("b")};
  c.update_all({}, {mkcomp("host")}, apps, {});
  uint64_t g = c.generation();
  c.update_all({}, {mkcomp("host")}, apps, {});  // identical
  EXPECT_EQ(c.generation(), g);                  // no bump
}

TEST(EntityCacheIncremental, AddRemoveUpdateReflected) {
  ThreadSafeEntityCache c(64);
  c.update_all({}, {mkcomp("host")}, {mkapp("a")}, {});
  uint64_t g = c.generation();
  auto a2 = mkapp("a");
  a2.name = "renamed";
  c.update_all({}, {mkcomp("host")}, {a2, mkapp("b")}, {});  // update a, add b
  EXPECT_GT(c.generation(), g);
  EXPECT_EQ(c.get_apps().size(), 2u);
  ASSERT_TRUE(c.get_app("a"));
  EXPECT_EQ(c.get_app("a")->name, "renamed");
  c.update_all({}, {mkcomp("host")}, {mkapp("b")}, {});  // remove a
  EXPECT_FALSE(c.get_app("a"));
  EXPECT_TRUE(c.get_app("b"));
  EXPECT_TRUE(c.validate().empty());
}

TEST(EntityCacheIncremental, AllRemovedBumpsGeneration) {
  ThreadSafeEntityCache c(64);
  c.update_all({}, {}, {mkapp("a")}, {});
  uint64_t g = c.generation();
  c.update_all({}, {}, {}, {});
  EXPECT_GT(c.generation(), g);
  EXPECT_EQ(c.get_apps().size(), 0u);
}

TEST(EntityCacheIncremental, DuplicateIdCollapsesLastWins) {
  ThreadSafeEntityCache c(64);
  auto a1 = mkapp("dup");
  a1.name = "first";
  auto a2 = mkapp("dup");
  a2.name = "second";
  c.update_all({}, {}, {a1, a2}, {});
  EXPECT_EQ(c.get_apps().size(), 1u);
  ASSERT_TRUE(c.get_app("dup"));
  EXPECT_EQ(c.get_app("dup")->name, "second");
}

TEST(EntityCacheIncremental, ChurnKeepsCapacityBounded) {
  ThreadSafeEntityCache c(64);
  for (int i = 0; i < 500; ++i) {
    std::vector<App> apps;
    apps.reserve(5);
    for (int k = 0; k < 5; ++k) {
      apps.push_back(mkapp("n" + std::to_string(i * 5 + k)));
    }
    c.update_all({}, {mkcomp("host")}, apps, {});  // 5 fresh each tick (prev all removed)
  }
  auto s = c.get_stats();
  EXPECT_FALSE(s.grew);  // bounded set <= capacity -> no grow
  EXPECT_TRUE(c.validate().empty());
}

TEST(EntityCacheIncremental, OverflowGrowsAndFlags) {
  ThreadSafeEntityCache c(8);
  std::vector<App> apps;
  apps.reserve(64);
  for (int i = 0; i < 64; ++i) {
    apps.push_back(mkapp("n" + std::to_string(i)));
  }
  c.update_all({}, {}, apps, {});
  EXPECT_EQ(c.get_apps().size(), 64u);
  EXPECT_TRUE(c.get_stats().grew);
  EXPECT_TRUE(c.validate().empty());
}

TEST(EntityCacheIncremental, TopicTypesAndNodeMapConditional) {
  ThreadSafeEntityCache c(64);
  c.update_all({}, {}, {mkapp("a")}, {});
  uint64_t g = c.generation();
  c.update_topic_types({{"/t", "std_msgs/msg/String"}});
  EXPECT_GT(c.generation(), g);
  g = c.generation();
  c.update_topic_types({{"/t", "std_msgs/msg/String"}});
  EXPECT_EQ(c.generation(), g);  // identical -> no bump
  EXPECT_EQ(c.get_topic_type("/t"), "std_msgs/msg/String");
}

TEST(EntityCacheSnapshot, RetainsGraphAndIndexesAfterLiveCacheChanges) {
  ThreadSafeEntityCache cache(64);
  Area area;
  area.id = "area";
  auto component = mkcomp("host");
  component.area = area.id;
  auto app = mkapp("sensor");
  app.topics.publishes = {"/old_reading"};
  app.services = {{"calibrate", "/sensor/calibrate", "std_srvs/srv/Trigger", std::nullopt}};
  Function function;
  function.id = "monitor";
  function.hosts = {app.id};
  auto peer_ids = std::make_shared<PeerIdIndex>();
  cache.update_all({area}, {component}, {app}, {function}, {{"/sensor", app.id}}, peer_ids);
  cache.update_topic_types({{"/old_reading", "std_msgs/msg/String"}});
  const auto generation = cache.generation();
  const auto last_update = cache.get_last_update();

  const auto snapshot = cache.snapshot();
  // Replace the entire graph while retaining a snapshot of the old one.
  cache.update_all({}, {}, {mkapp("replacement")}, {});
  cache.update_topic_types({{"/new_reading", "std_msgs/msg/Float32"}});
  EXPECT_GT(cache.generation(), generation);
  EXPECT_EQ(snapshot->generation(), generation);
  EXPECT_EQ(snapshot->get_last_update(), last_update);
  EXPECT_TRUE(snapshot->validate().empty());
  EXPECT_EQ(snapshot->get_areas().size(), 1u);
  EXPECT_EQ(snapshot->get_components_for_area("area"), std::vector<std::string>{"host"});
  EXPECT_EQ(snapshot->get_apps_for_component("host"), std::vector<std::string>{"sensor"});
  EXPECT_EQ(snapshot->get_apps_for_function("monitor"), std::vector<std::string>{"sensor"});
  EXPECT_EQ(snapshot->resolve_node_to_app("/sensor"), "sensor");
  EXPECT_EQ(snapshot->get_topic_type("/old_reading"), "std_msgs/msg/String");
  EXPECT_EQ(snapshot->get_peer_id_index(), peer_ids);
  EXPECT_FALSE(snapshot->has_app("replacement"));

  auto data = snapshot->get_area_data("area");
  ASSERT_EQ(data.topics.size(), 1u);
  EXPECT_EQ(data.topics.front().name, "/old_reading");
  auto ops = snapshot->get_function_operations("monitor");
  ASSERT_EQ(ops.services.size(), 1u);
  EXPECT_EQ(ops.services.front().full_path, "/sensor/calibrate");
  EXPECT_TRUE(snapshot->find_operation_owner("/sensor/calibrate"));
  EXPECT_FALSE(cache.find_operation_owner("/sensor/calibrate"));
}

TEST(EntityCacheSnapshot, EmptyCache) {
  ThreadSafeEntityCache cache(64);
  const auto snapshot = cache.snapshot();
  EXPECT_EQ(snapshot->generation(), 0u);
  EXPECT_TRUE(snapshot->get_apps().empty());
  EXPECT_TRUE(snapshot->validate().empty());
}

TEST(EntityCacheSnapshot, ConcurrentRefreshesKeepRelationshipsConsistent) {
  ThreadSafeEntityCache cache;
  auto update = [&](const std::string & id) {
    auto app = mkapp("sensor");
    app.component_id = id;
    cache.update_all({}, {mkcomp(id)}, {app}, {});
  };
  update("a");
  std::atomic<bool> start{false};
  std::thread writer([&]() {
    while (!start.load()) {
      std::this_thread::yield();
    }
    for (int i = 0; i < 200; ++i) {
      update(i % 2 == 0 ? "b" : "a");
    }
  });
  start.store(true);
  for (int i = 0; i < 200; ++i) {
    const auto snapshot = cache.snapshot();
    const auto app = snapshot->get_app("sensor");
    // Use non-fatal assertions so the writer is always joined.
    EXPECT_TRUE(app.has_value());
    if (app) {
      EXPECT_TRUE(snapshot->has_component(app->component_id));
      EXPECT_EQ(snapshot->get_apps_for_component(app->component_id), std::vector<std::string>{"sensor"});
    }
    EXPECT_TRUE(snapshot->validate().empty());
  }
  writer.join();
}

TEST(EntityCacheReporting, BindingChangesInvalidateLinksAndAgreeWithScopedGet) {
  ThreadSafeEntityCache cache(16);
  auto inferred = mkapp("inferred");
  inferred.bound_fqn = "/b/camera";
  auto mapped = mkapp("mapped");
  mapped.bound_fqn = "/b/camera";
  cache.update_all({}, {}, {inferred, mapped}, {}, {{"b/camera", "mapped"}});
  const auto expect_owner = [&](const std::string & source, const std::string & id) {
    auto owners = cache.resolve_reporting_entities(source);
    ASSERT_EQ(owners.size(), 1u);
    EXPECT_EQ(owners.front().id, id);
    EXPECT_EQ(owners.front().type, SovdEntityType::APP);
    EXPECT_TRUE(faults::fault_in_source_scope({{"reporting_sources", {source}}},
                                              faults::resolve_entity_source_fqns(cache, SovdEntityType::APP, id)));
  };
  expect_owner("/b/camera", "mapped");
  expect_owner("/b/camera/diagnostics", "mapped");
  EXPECT_TRUE(cache.resolve_reporting_entities("b/camera").empty());
  EXPECT_FALSE(faults::fault_in_source_scope({{"reporting_sources", {"b/camera"}}},
                                             faults::resolve_entity_source_fqns(cache, SovdEntityType::APP, "mapped")));
  auto snapshot = cache.snapshot();
  mapped.bound_fqn = "/different";
  cache.update_apps({inferred, mapped});  // Leaves the old explicit node link in place.
  expect_owner("/b/camera/diagnostics", "inferred");
  expect_owner("/different/diagnostics", "mapped");
  EXPECT_FALSE(faults::fault_in_source_scope({{"reporting_sources", {"/b/camera/diagnostics"}}},
                                             faults::resolve_entity_source_fqns(cache, SovdEntityType::APP, "mapped")));
  ASSERT_EQ(snapshot->resolve_reporting_entities("/b/camera").size(), 1u);
  EXPECT_EQ(snapshot->resolve_reporting_entities("/b/camera").front().id, "mapped");
  cache.update_apps({mapped});
  EXPECT_TRUE(cache.resolve_reporting_entities("/b/camera").empty());
  auto replacement = mkapp("replacement");
  replacement.bound_fqn = "/new";
  cache.update_apps({replacement});  // Reuses a freed slot, never the old binding.
  EXPECT_TRUE(cache.resolve_reporting_entities("/different").empty());
  EXPECT_TRUE(cache.resolve_reporting_entities("/b/camera").empty());
  expect_owner("/new/status", "replacement");
  replacement.external = true;
  cache.update_apps({replacement});
  EXPECT_TRUE(cache.resolve_reporting_entities("/new").empty());
  expect_owner("replacement/status", "replacement");
  cache.update_all({}, {}, {}, {});
  EXPECT_TRUE(cache.resolve_reporting_entities("replacement/status").empty());
}

TEST(EntityCacheReporting, OverlappingBindingsRefreshWithoutSuffixAttribution) {
  ThreadSafeEntityCache cache(16);
  auto parent = mkapp("parent");
  parent.bound_fqn = "/robot";
  auto child = mkapp("child");
  child.bound_fqn = "/robot/camera";
  auto duplicate = child;
  duplicate.id = "duplicate";
  auto unbound = mkapp("camera");
  cache.update_all({}, {}, {parent, child, duplicate, unbound}, {}, {{"/robot", "parent"}});
  auto owners = cache.resolve_reporting_entities("/robot/camera/status");
  ASSERT_EQ(owners.size(), 2u);
  std::set<std::string> ids;
  for (const auto & owner : owners) {
    ids.insert(owner.id);
  }
  EXPECT_EQ(ids, (std::set<std::string>{"child", "duplicate"}));
  ASSERT_EQ(cache.resolve_reporting_entities("/robot/camera_extra").size(), 1u);
  EXPECT_EQ(cache.resolve_reporting_entities("/robot/camera_extra").front().id, "parent");
  for (const auto & source : {"", "/unknown/camera", "/robot_extra/camera", "camera", "robot/camera"}) {
    EXPECT_TRUE(cache.resolve_reporting_entities(source).empty()) << source;
  }
  cache.update_all({}, {}, {child}, {}, {{"/robot/camera", "removed"}});
  owners = cache.resolve_reporting_entities("/robot/camera/status");
  ASSERT_EQ(owners.size(), 1u);
  EXPECT_EQ(owners.front().id, "child");
  EXPECT_TRUE(cache.resolve_reporting_entities("/robot/other").empty());
  child.bound_fqn.reset();
  child.ros_binding = App::RosBinding{};
  child.ros_binding->node_name = "camera";
  child.ros_binding->namespace_pattern = "/manifest";
  cache.update_all({}, {}, {child}, {});
  EXPECT_TRUE(cache.resolve_reporting_entities("/robot/camera").empty());
  ASSERT_EQ(cache.resolve_reporting_entities("/manifest/camera/status").size(), 1u);
  EXPECT_EQ(cache.resolve_reporting_entities("/manifest/camera/status").front().id, "child");
  cache.update_all({}, {}, {}, {});
  EXPECT_TRUE(cache.resolve_reporting_entities("/manifest/camera/status").empty());
}

TEST(EntityCacheReporting, ReservedBindingIndexDoesNotGrowDuringChurn) {
  ThreadSafeEntityCache cache(16);
  for (int tick = 0; tick < 100; ++tick) {
    auto app = mkapp("camera");
    const std::string path = tick % 2 == 0 ? "/a/camera" : "/b/camera";
    app.bound_fqn = path;
    if (tick % 2 == 0) {
      cache.update_all({}, {}, {app}, {});
    } else {
      cache.update_apps({app});
    }
    ASSERT_EQ(cache.resolve_reporting_entities(path).size(), 1u);
    EXPECT_TRUE(cache.resolve_reporting_entities(tick % 2 == 0 ? "/b/camera" : "/a/camera").empty());
    const auto generation = cache.generation();
    cache.update_apps({app});
    EXPECT_EQ(cache.generation(), generation);
    EXPECT_FALSE(cache.get_stats().grew);
  }
}
