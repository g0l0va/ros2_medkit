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

#include "ros2_medkit_gateway/core/faults/trigger_fault_feed.hpp"

#include <utility>
#include <vector>

#include "ros2_medkit_gateway/core/faults/fault_json.hpp"

namespace ros2_medkit_gateway {

namespace fd = ros2_medkit::fault_detection;

TriggerFaultFeed::TriggerFaultFeed(FaultEventSource & source, ResourceChangeNotifier & notifier,
                                   NodeToEntityFn resolver, EntityTypesFn entity_types, SourceResolver source_resolver)
  : notifier_(notifier)
  , resolver_(std::move(resolver))
  , source_resolver_(std::move(source_resolver))
  , entity_types_(std::move(entity_types))
  , subscription_(source.subscribe([this](const fd::FaultEventRecord & event) {
    on_event(event);
  })) {
}

TriggerFaultFeed::~TriggerFaultFeed() {
  subscription_.reset();
}

void TriggerFaultFeed::set_node_to_entity_resolver(NodeToEntityFn resolver) {
  resolver_ = std::move(resolver);
}

void TriggerFaultFeed::set_entity_types_resolver(EntityTypesFn entity_types) {
  entity_types_ = std::move(entity_types);
}

void TriggerFaultFeed::on_event(const fd::FaultEventRecord & event) {
  nlohmann::json fault_json = fault_record_to_json(event.fault);
  fault_json["event_type"] = event.event_type;

  if (event.fault.reporting_sources.empty() || event.fault.reporting_sources.front().empty()) {
    return;
  }
  const auto & source = event.fault.reporting_sources.front();
  std::string entity_id;
  std::vector<faults::ReportingEntity> owners;
  const bool bare = source.find('/') == std::string::npos;
  if (source_resolver_) {
    if (!bare) {
      owners = source_resolver_(source);
    }
  } else if (resolver_) {
    entity_id = resolver_(source);
    if (!entity_id.empty()) {
      owners.push_back({SovdEntityType::APP, entity_id});
    }
  }
  // Only a genuinely bare source supports #830 shared-id routing. An unknown
  // path must never notify an unrelated entity with the same leaf spelling.
  entity_id = bare ? source : "";
  if (owners.empty() && entity_id.empty()) {
    return;
  }

  // Both fault_cleared and a heal remove the fault from the active set. The payload "status" tells them apart.
  ChangeType change_type = ChangeType::UPDATED;
  if (event.event_type == fd::fault_event_type::kConfirmed) {
    change_type = ChangeType::CREATED;
  } else if (event.event_type == fd::fault_event_type::kCleared) {
    change_type = ChangeType::DELETED;
  }

  // The leading slash matches the resource_path that parse_resource_uri() gives a trigger.
  const std::string resource_path = "/" + event.fault.fault_code;
  if (!owners.empty()) {
    // Same-id owners describe one change, including when a holder also
    // matches through its hosted App. Separate notifications duplicate that
    // hierarchy match and untyped plugin callbacks. Distinct ids are ambiguous:
    // do not fan out a report with no resolved ownership to their ancestors.
    entity_id = owners.front().id;
    std::vector<SovdEntityType> types;
    for (const auto & owner : owners) {
      if (owner.id != entity_id) {
        return;
      }
      types.push_back(owner.type);
    }
    notifier_.notify_shared_id("faults", std::move(types), entity_id, resource_path, fault_json, change_type);
    return;
  }
  // A bare id names no type: the fault is one change of the entities that hold
  // the id. For an id no entity holds, or with no lookup, the change names no
  // type and is matched by id alone: a trigger restored before discovery lists
  // its entity fires, whatever the entity's type.
  std::vector<SovdEntityType> types;
  if (entity_types_) {
    types = entity_types_(entity_id);
  }
  notifier_.notify_shared_id("faults", std::move(types), entity_id, resource_path, fault_json, change_type);
}

void TriggerFaultFeed::set_source_resolver(TriggerFaultFeed::SourceResolver resolver) {
  source_resolver_ = std::move(resolver);
}

}  // namespace ros2_medkit_gateway
