// Copyright 2025 The Ray Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "ray/gcs/gcs_ray_event_converter.h"

#include <google/protobuf/map.h>

#include "absl/container/flat_hash_map.h"
#include "ray/common/function_descriptor.h"
#include "ray/common/grpc_util.h"
#include "ray/common/id.h"

namespace ray {
namespace gcs {

namespace {

/// Add dropped task attempts to the appropriate job-grouped request.
///
/// \param metadata The task events metadata containing dropped task attempts.
/// \param requests_per_job_id The list of requests grouped by job id.
/// \param job_id_to_index The map from job id to index in requests_per_job_id.
void AddDroppedTaskAttemptsToRequest(
    rpc::events::TaskEventsMetadata &&metadata,
    std::vector<rpc::AddTaskEventDataRequest> &requests_per_job_id,
    absl::flat_hash_map<std::string, size_t> &job_id_to_index) {
  // Process each dropped task attempt individually and route to the correct job ID
  for (auto &dropped_attempt : *metadata.mutable_dropped_task_attempts()) {
    const auto task_id = TaskID::FromBinary(dropped_attempt.task_id());
    const auto job_id_key = task_id.JobId().Binary();

    auto it = job_id_to_index.find(job_id_key);
    if (it == job_id_to_index.end()) {
      // Create new request if job_id not found
      size_t idx = requests_per_job_id.size();
      requests_per_job_id.emplace_back();
      auto *data = requests_per_job_id.back().mutable_data();
      data->set_job_id(job_id_key);
      *data->add_dropped_task_attempts() = std::move(dropped_attempt);
      job_id_to_index.emplace(job_id_key, idx);
    } else {
      // Add to existing request with same job_id
      auto *data = requests_per_job_id[it->second].mutable_data();
      *data->add_dropped_task_attempts() = std::move(dropped_attempt);
    }
  }
}

/// Populate the TaskInfoEntry with the given runtime env info, function descriptor,
/// and required resources. This function is commonly used to convert the task
/// and actor task definition events to TaskEvents.
///
/// \param serialized_runtime_env The serialized runtime environment string.
/// \param function_descriptor The function descriptor.
/// \param required_resources The required resources.
/// \param language The language of the task.
/// \param task_info The output TaskInfoEntry to populate.
void PopulateTaskRuntimeAndFunctionInfo(
    std::string &&serialized_runtime_env,
    rpc::FunctionDescriptor &&function_descriptor,
    ::google::protobuf::Map<std::string, double> &&required_resources,
    rpc::Language language,
    rpc::TaskInfoEntry *task_info) {
  task_info->set_language(language);
  task_info->mutable_runtime_env_info()->set_serialized_runtime_env(
      std::move(serialized_runtime_env));

  // Use CallString() to get the short function name (e.g., "foo" instead of "module.foo")
  // This ensures consistency with the default (non-aggregator) code path.
  auto func_descriptor = FunctionDescriptorBuilder::FromProto(function_descriptor);
  task_info->set_func_or_class_name(func_descriptor->CallString());

  task_info->mutable_required_resources()->swap(required_resources);
}

/// Convert a TaskDefinitionEvent to a TaskEvents.
///
/// \param event The TaskDefinitionEvent to convert.
/// \return The output TaskEvents to populate.
rpc::TaskEvents ConvertToTaskEvents(rpc::events::TaskDefinitionEvent &&event) {
  rpc::TaskEvents task_event;
  task_event.set_task_id(event.task_id());
  task_event.set_attempt_number(event.task_attempt());
  task_event.set_job_id(event.job_id());

  rpc::TaskInfoEntry *task_info = task_event.mutable_task_info();
  task_info->set_type(event.task_type());
  task_info->set_name(event.task_name());
  task_info->set_task_id(event.task_id());
  task_info->set_job_id(event.job_id());
  task_info->set_parent_task_id(event.parent_task_id());
  if (event.task_type() == rpc::TaskType::ACTOR_CREATION_TASK) {
    const auto actor_id = TaskID::FromBinary(event.task_id()).ActorId();
    task_info->set_actor_id(actor_id.Binary());
    if (event.is_detached_actor()) {
      task_info->set_is_detached_actor(true);
    }
  }
  if (!event.placement_group_id().empty()) {
    task_info->set_placement_group_id(event.placement_group_id());
  }
  if (event.has_call_site()) {
    task_info->set_call_site(event.call_site());
  }
  if (!event.label_selector().empty()) {
    task_info->mutable_label_selector()->swap(*event.mutable_label_selector());
  }
  if (event.has_fallback_strategy()) {
    task_info->mutable_fallback_strategy()->CopyFrom(event.fallback_strategy());
  }

  PopulateTaskRuntimeAndFunctionInfo(std::move(*event.mutable_serialized_runtime_env()),
                                     std::move(*event.mutable_task_func()),
                                     std::move(*event.mutable_required_resources()),
                                     event.language(),
                                     task_info);
  return task_event;
}

/// Convert a TaskLifecycleEvent to a TaskEvents.
///
/// \param event The TaskLifecycleEvent to convert.
/// \return The output TaskEvents to populate.
rpc::TaskEvents ConvertToTaskEvents(rpc::events::TaskLifecycleEvent &&event) {
  rpc::TaskEvents task_event;
  task_event.set_task_id(event.task_id());
  task_event.set_attempt_number(event.task_attempt());
  task_event.set_job_id(event.job_id());

  rpc::TaskStateUpdate *task_state_update = task_event.mutable_state_updates();
  if (!event.node_id().empty()) {
    task_state_update->set_node_id(event.node_id());
  }
  if (!event.worker_id().empty()) {
    task_state_update->set_worker_id(event.worker_id());
  }
  // worker pid can never be 0
  if (event.worker_pid() != 0) {
    task_state_update->set_worker_pid(event.worker_pid());
  }
  if (event.has_ray_error_info()) {
    *task_state_update->mutable_error_info() = std::move(*event.mutable_ray_error_info());
  }
  if (event.has_is_debugger_paused()) {
    task_state_update->set_is_debugger_paused(event.is_debugger_paused());
  }
  if (event.has_actor_repr_name()) {
    task_state_update->set_actor_repr_name(event.actor_repr_name());
  }
  if (event.has_task_log_info()) {
    rpc::events::TaskLifecycleEvent::TaskLogInfo &src = *event.mutable_task_log_info();
    rpc::TaskLogInfo *dst = task_state_update->mutable_task_log_info();
    if (src.has_stdout_file()) {
      *dst->mutable_stdout_file() = std::move(*src.mutable_stdout_file());
    }
    if (src.has_stderr_file()) {
      *dst->mutable_stderr_file() = std::move(*src.mutable_stderr_file());
    }
    if (src.has_stdout_start()) {
      dst->set_stdout_start(src.stdout_start());
    }
    if (src.has_stdout_end()) {
      dst->set_stdout_end(src.stdout_end());
    }
    if (src.has_stderr_start()) {
      dst->set_stderr_start(src.stderr_start());
    }
    if (src.has_stderr_end()) {
      dst->set_stderr_end(src.stderr_end());
    }
  }
  if (event.has_resource_usage()) {
    *task_state_update->mutable_resource_usage() =
        std::move(*event.mutable_resource_usage());
  }

  for (const auto &state_transition : event.state_transitions()) {
    int64_t ns = ProtoTimestampToAbslTimeNanos(state_transition.timestamp());
    (*task_state_update->mutable_state_ts_ns())[state_transition.state()] = ns;
  }
  return task_event;
}

/// Convert an ActorTaskDefinitionEvent to a TaskEvents.
///
/// \param event The ActorTaskDefinitionEvent to convert.
/// \return The output TaskEvents to populate.
rpc::TaskEvents ConvertToTaskEvents(rpc::events::ActorTaskDefinitionEvent &&event) {
  rpc::TaskEvents task_event;
  task_event.set_task_id(event.task_id());
  task_event.set_attempt_number(event.task_attempt());
  task_event.set_job_id(event.job_id());

  rpc::TaskInfoEntry *task_info = task_event.mutable_task_info();
  task_info->set_type(rpc::TaskType::ACTOR_TASK);
  task_info->set_name(event.actor_task_name());
  task_info->set_task_id(event.task_id());
  task_info->set_job_id(event.job_id());
  task_info->set_parent_task_id(event.parent_task_id());
  if (!event.placement_group_id().empty()) {
    task_info->set_placement_group_id(event.placement_group_id());
  }
  if (!event.actor_id().empty()) {
    task_info->set_actor_id(event.actor_id());
  }
  if (event.is_detached_actor()) {
    task_info->set_is_detached_actor(true);
  }
  if (event.has_call_site()) {
    task_info->set_call_site(event.call_site());
  }
  if (!event.label_selector().empty()) {
    task_info->mutable_label_selector()->swap(*event.mutable_label_selector());
  }
  if (event.has_fallback_strategy()) {
    task_info->mutable_fallback_strategy()->CopyFrom(event.fallback_strategy());
  }
  PopulateTaskRuntimeAndFunctionInfo(std::move(*event.mutable_serialized_runtime_env()),
                                     std::move(*event.mutable_actor_func()),
                                     std::move(*event.mutable_required_resources()),
                                     event.language(),
                                     task_info);
  return task_event;
}

/// Convert ProfileEvents to a TaskEvents.
///
/// \param event TaskProfileEvents object to convert.
/// \return The output TaskEvents to populate.
rpc::TaskEvents ConvertToTaskEvents(rpc::events::TaskProfileEvents &&event) {
  rpc::TaskEvents task_event;
  task_event.set_task_id(event.task_id());
  task_event.set_attempt_number(event.attempt_number());
  task_event.set_job_id(event.job_id());

  if (event.has_profile_events()) {
    *task_event.mutable_profile_events() = std::move(*event.mutable_profile_events());
  }
  return task_event;
}

}  // namespace

std::vector<rpc::AddTaskEventDataRequest> ConvertToTaskEventDataRequests(
    rpc::events::AddEventsRequest &&request) {
  std::vector<rpc::AddTaskEventDataRequest> requests_per_job_id;
  absl::flat_hash_map<std::string, size_t> job_id_to_index;
  // convert RayEvents to TaskEvents and group by job id.
  for (auto &event : *request.mutable_events_data()->mutable_events()) {
    std::optional<rpc::TaskEvents> task_event = std::nullopt;

    switch (event.event_type()) {
    case rpc::events::RayEvent::TASK_DEFINITION_EVENT: {
      task_event = ConvertToTaskEvents(std::move(*event.mutable_task_definition_event()));
      break;
    }
    case rpc::events::RayEvent::TASK_LIFECYCLE_EVENT: {
      task_event = ConvertToTaskEvents(std::move(*event.mutable_task_lifecycle_event()));
      break;
    }
    case rpc::events::RayEvent::TASK_PROFILE_EVENT: {
      task_event = ConvertToTaskEvents(std::move(*event.mutable_task_profile_events()));
      break;
    }
    case rpc::events::RayEvent::ACTOR_TASK_DEFINITION_EVENT: {
      task_event =
          ConvertToTaskEvents(std::move(*event.mutable_actor_task_definition_event()));
      break;
    }
    default:
      RAY_CHECK(false) << "Unsupported event type: " << event.event_type();
    }

    // Groups all taskEvents belonging to same jobId into one AddTaskEventDataRequest
    if (task_event) {
      const std::string job_id_key = task_event->job_id();
      auto it = job_id_to_index.find(job_id_key);
      if (it == job_id_to_index.end()) {
        // Create new AddTaskEventDataRequest entry and add index to map
        size_t idx = requests_per_job_id.size();
        requests_per_job_id.emplace_back();
        auto *data = requests_per_job_id.back().mutable_data();
        data->set_job_id(job_id_key);
        *data->add_events_by_task() = std::move(*task_event);
        job_id_to_index.emplace(job_id_key, idx);
      } else {
        // add taskEvent to existing AddTaskEventDataRequest with same job id
        auto *data = requests_per_job_id[it->second].mutable_data();
        *data->add_events_by_task() = std::move(*task_event);
      }
    }
  }

  //  Groups all taskEventMetadata belonging to same jobId into one
  //  AddTaskEventDataRequest
  auto *metadata = request.mutable_events_data()->mutable_task_events_metadata();
  if (metadata->dropped_task_attempts_size() > 0) {
    AddDroppedTaskAttemptsToRequest(
        std::move(*metadata), requests_per_job_id, job_id_to_index);
  }
  return requests_per_job_id;
}

}  // namespace gcs
}  // namespace ray
