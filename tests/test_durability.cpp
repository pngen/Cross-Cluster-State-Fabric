// Cross-Cluster State Fabric - what is written down can always be read back.
// Copyright 2026 Summon Software Labs.
// Licensed under the Apache License, Version 2.0.

#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>
#include <system_error>
#include <vector>

#include "ccsf/fabric.hpp"
#include "framework.hpp"
#include "harness.hpp"

using namespace ccsf;
using namespace ccsf::test;

namespace {

FabricConfig durable(std::uint64_t coordinator, const std::string& directory) {
  FabricConfig config =
      base_config(CoordinatorId::from_value(coordinator), ClusterId::from_value(100));
  config.persistence_directory = directory;
  config.require_durable_commits = true;
  return config;
}

std::string open_error(const FabricConfig& config) {
  auto opened = Fabric::open(config);
  return opened ? std::string() : opened.error().to_string();
}

StateGenerationSpec simple_spec(std::uint64_t state) {
  StateGenerationSpec spec;
  spec.state_id = StateId::from_value(state);
  spec.generation = StateGeneration::from_value(1);
  spec.logical_size = SizeValue::of(1024);
  spec.content_digest = digest_of("state");
  return spec;
}

/// Keeps every checkpoint from being written for as long as it lives.
class BlockedCheckpoint {
 public:
  explicit BlockedCheckpoint(const std::string& directory)
      : path_(snapshot_file(directory) + ".tmp") {
    std::error_code code;
    std::filesystem::create_directory(path_, code);
  }
  ~BlockedCheckpoint() {
    std::error_code code;
    std::filesystem::remove(path_, code);
  }
  BlockedCheckpoint(const BlockedCheckpoint&) = delete;
  BlockedCheckpoint& operator=(const BlockedCheckpoint&) = delete;

 private:
  std::filesystem::path path_;
};

}  // namespace

CCSF_CASE(durability, fencing_many_replicas_at_once_stays_readable) {
  const std::string directory = fresh_directory("durable-many");
  {
    auto world = make_world(durable(200, directory));
    ctx.check(world != nullptr, "world opens");
    ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
    for (int index = 0; index < 60; ++index) {
      ReplicaRegistration registration;
      registration.state_id = world->state;
      registration.state_generation = world->generation;
      registration.location.cluster_id = world->cluster_b;
      registration.lifecycle = ReplicaLifecycle::TRANSFERRING;
      ctx.check(world->fabric->register_replica(registration).has_value(), "a copy registers");
    }
    const ClusterRecord cluster = world->fabric->query_cluster(world->cluster_b).value();
    ctx.check(world->fabric
                  ->mark_cluster_unreachable(world->cluster_b, cluster.incarnation, "lost")
                  .has_value(),
              "the cluster and its sixty copies are fenced in one mutation");
  }
  ctx.equal(open_error(durable(200, directory)), std::string(),
            "the control plane reopens after a mutation that touched many replicas");
}

CCSF_CASE(durability, long_failure_texts_stay_readable) {
  const std::string directory = fresh_directory("durable-text");
  {
    auto world = make_world(durable(201, directory));
    ctx.check(world != nullptr, "world opens");
    ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
    ctx.check(seed_replica(*world, world->cluster_a, ReplicaDurabilityState::DURABLE).has_value(),
              "seeded");
    ReplicationRequest request;
    request.state_id = world->state;
    request.state_generation = world->generation;
    request.destination_cluster = world->cluster_b;
    auto authorization = world->fabric->authorize_replication(request);
    ctx.check(authorization.has_value(), "authorized");
    TransferProgress failure;
    failure.replica_id = authorization.value().destination_replica;
    failure.failed = true;
    failure.failure_reason = std::string(500, 'f');
    auto recorded = world->fabric->record_transfer_progress(failure);
    ctx.check(!recorded.has_value() && recorded.error().code == ErrorCode::TRANSFER_FAILED,
              "the failed transfer is recorded");
    const ClusterRecord cluster = world->fabric->query_cluster(world->cluster_a).value();
    ctx.check(world->fabric
                  ->mark_cluster_unreachable(world->cluster_a, cluster.incarnation,
                                             std::string(2000, 'r'))
                  .has_value(),
              "a cluster is fenced with a long explanation");
  }
  ctx.equal(open_error(durable(201, directory)), std::string(),
            "the control plane reopens although the reported texts were long");
}

CCSF_CASE(durability, a_record_that_cannot_be_read_back_is_refused) {
  const std::string directory = fresh_directory("durable-refused");
  {
    auto world = make_world(durable(202, directory));
    ctx.check(world != nullptr, "world opens");
    ClusterRegistration registration = make_cluster_registration(
        world->ids, ClusterId::from_value(77), world->region_one, FailureDomainId::from_value(9),
        WorkerBootId::from_value(5), ClusterHealthState::HEALTHY);
    registration.location_descriptor = std::string(1000, 'd');
    auto refused = world->fabric->register_cluster(registration);
    ctx.check(!refused.has_value(), "a location above the bound it is read with is refused");
    ctx.check(refused.error().code == ErrorCode::INVALID_ARGUMENT, "reported as invalid input");
    ctx.check(!world->fabric->query_cluster(ClusterId::from_value(77)).has_value(),
              "the refused cluster is not registered");
  }
  ctx.equal(open_error(durable(202, directory)), std::string(), "the control plane reopens");
}

CCSF_CASE(durability, the_record_bound_holds_while_running) {
  const std::string directory = fresh_directory("durable-bound");
  FabricConfig config = durable(203, directory);
  config.maximum_records = 10;
  {
    auto opened = Fabric::open(config);
    ctx.check(opened.has_value(), "opens");
    ErrorCode last = ErrorCode::OK;
    for (std::uint64_t state = 1; state <= 12U && last == ErrorCode::OK; ++state) {
      auto registered = opened.value()->register_state(simple_spec(state));
      last = registered ? ErrorCode::OK : registered.error().code;
    }
    ctx.check(last == ErrorCode::RESOURCE_EXHAUSTED,
              "a record beyond the configured bound is refused when it is made");
  }
  ctx.equal(open_error(config), std::string(),
            "the control plane opens again under the bound it was run with");
}

CCSF_CASE(durability, a_partly_written_record_does_not_hide_those_behind_it) {
  const std::string directory = fresh_directory("durable-torn");
  {
    auto opened = Fabric::open(durable(215, directory));
    ctx.check(opened.has_value(), "opens");
    ctx.check(opened.value()->register_state(simple_spec(1)).has_value(), "one state registered");
    // What an append leaves behind that failed after its first bytes: the magic
    // of a record and a length whose bytes never came.
    append_bytes(journal_file(directory),
                 {std::byte{0x52}, std::byte{0x45}, std::byte{0x43}, std::byte{0x31},
                  std::byte{0x00}, std::byte{0x00}, std::byte{0x00}, std::byte{0x40}});
    ctx.check(opened.value()->register_state(simple_spec(2)).has_value(),
              "the next state is registered and acknowledged");
  }
  auto reopened = Fabric::open(durable(215, directory));
  ctx.check(reopened.has_value(), "the control plane reopens");
  ctx.check(reopened.value()->list_states().value().size() == 2U,
            "both acknowledged states are found again");
}

CCSF_CASE(durability, evidence_generations_do_not_start_again) {
  const std::string directory = fresh_directory("durable-identities");
  std::uint64_t before = 0;
  ClusterId cluster;
  ClusterIncarnationId incarnation;
  const auto publish = [&cluster, &incarnation](Fabric& fabric) {
    ClusterEvidenceUpdate update;
    update.cluster_id = cluster;
    update.incarnation = incarnation;
    auto published = fabric.publish_cluster_evidence(update);
    return published ? published.value().evidence.evidence_generation.value() : 0U;
  };
  {
    auto world = make_world(durable(204, directory));
    ctx.check(world != nullptr, "world opens");
    cluster = world->cluster_a;
    incarnation = world->fabric->query_cluster(cluster).value().incarnation;
    for (int index = 0; index < 20; ++index) {
      before = publish(*world->fabric);
    }
    ctx.check(before != 0U, "evidence is published");
  }
  auto reopened = Fabric::open(durable(204, directory));
  ctx.check(reopened.has_value(), "reopens");
  ctx.check(publish(*reopened.value()) > before,
            "evidence published after a restart is newer than all evidence before it");
}

CCSF_CASE(durability, an_identity_at_the_end_of_the_range_is_refused) {
  auto world = make_world(base_config(CoordinatorId::from_value(205), ClusterId::from_value(100)));
  ctx.check(world != nullptr, "world opens");
  ctx.check(publish_state(*world, "payload", 1024).has_value(), "a state is committed");
  const auto next_replica = [&world]() {
    ReplicaRegistration registration;
    registration.state_id = world->state;
    registration.state_generation = world->generation;
    registration.location.cluster_id = world->cluster_a;
    return world->fabric->register_replica(registration);
  };
  const StateGenerationSpec last = simple_spec(~std::uint64_t{0});
  auto registered = world->fabric->register_state(last);
  auto first = next_replica();
  ctx.check(first.has_value(), "a replica receives an identity");
  // Every record that holds the last identity moves the counter behind it, which
  // is the beginning of the range again.
  (void)world->fabric->commit_state_generation(last.state_id, last.generation,
                                               CommitId::from_value(1));
  auto second = next_replica();
  ctx.check(second.has_value(), "the next replica receives an identity that is not in use yet");
  ctx.check(second.value().replica_id > first.value().replica_id,
            "identities go on where they were");
  ctx.check(!registered.has_value() && registered.error().code == ErrorCode::INVALID_ARGUMENT,
            "the last identity of the range is refused");
}

CCSF_CASE(durability, a_journal_the_snapshot_already_holds_is_not_replayed) {
  const std::string directory = fresh_directory("durable-old-journal");
  OperationId operation;
  std::vector<std::byte> journal;
  {
    auto world = make_world(durable(206, directory));
    ctx.check(world != nullptr, "world opens");
    ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
    ctx.check(seed_replica(*world, world->cluster_a, ReplicaDurabilityState::DURABLE).has_value(),
              "seeded");
    ReplicationRequest request;
    request.state_id = world->state;
    request.state_generation = world->generation;
    request.destination_cluster = world->cluster_b;
    auto authorization = world->fabric->authorize_replication(request);
    ctx.check(authorization.has_value(), "an operation is in flight");
    operation = authorization.value().operation_id;
  }
  journal = read_all_bytes(journal_file(directory));
  CoordinatorEpoch abandoned_in;
  {
    auto reopened = Fabric::open(durable(206, directory));
    ctx.check(reopened.has_value(), "recovers");
    abandoned_in = reopened.value()->query_operation(operation).value().last_epoch;
  }
  // The crash came after the snapshot was replaced and before the journal was reset.
  write_all_bytes(journal_file(directory), journal);
  auto reopened = Fabric::open(durable(206, directory));
  ctx.check(reopened.has_value(), "recovers again");
  const OperationRecord record = reopened.value()->query_operation(operation).value();
  ctx.check(record.state == OperationState::ABANDONED, "the operation is abandoned");
  ctx.check(record.last_epoch == abandoned_in,
            "the operation was not brought back by records the snapshot had superseded");
}

CCSF_CASE(durability, a_failed_checkpoint_does_not_refuse_an_applied_mutation) {
  const std::string directory = fresh_directory("durable-checkpoint");
  FabricConfig config = durable(207, directory);
  config.journal_records_before_snapshot = 1;
  auto opened = Fabric::open(config);
  ctx.check(opened.has_value(), "opens");
  Fabric& fabric = *opened.value();
  {
    const BlockedCheckpoint blocked(directory);
    auto registered = fabric.register_state(simple_spec(1));
    ctx.check(registered.has_value(),
              "a mutation that is durable in the journal and applied is not reported as refused");
    ctx.check(!fabric.status().persistence_healthy, "the status reports the failed checkpoint");
  }
  ctx.check(fabric.register_state(simple_spec(2)).has_value(), "the next mutation succeeds");
  ctx.check(fabric.status().persistence_healthy, "and its checkpoint restores the health");
}

CCSF_CASE(durability, a_shutdown_is_not_done_before_the_state_is_saved) {
  const std::string directory = fresh_directory("durable-shutdown");
  auto world = make_world(durable(208, directory));
  ctx.check(world != nullptr, "world opens");
  {
    const BlockedCheckpoint blocked(directory);
    ctx.check(!world->fabric->shutdown().has_value(), "a shutdown that cannot save fails");
    ctx.check(!world->fabric->shutdown().has_value(),
              "repeating it does not turn the failure into success");
  }
  ctx.check(world->fabric->shutdown().has_value(), "once the state can be saved it succeeds");
}

CCSF_CASE(durability, the_logical_clock_survives_a_restart) {
  const std::string directory = fresh_directory("durable-clock");
  Tick reached = 0;
  {
    auto world = make_world(durable(209, directory));
    ctx.check(world != nullptr, "world opens");
    auto advanced = world->fabric->advance_time(500);
    ctx.check(advanced.has_value(), "the clock is advanced");
    reached = advanced.value();
  }
  auto reopened = Fabric::open(durable(209, directory));
  ctx.check(reopened.has_value(), "reopens");
  ctx.check(reopened.value()->logical_time() >= reached, "a restart does not turn the clock back");
}

CCSF_CASE(durability, a_directory_name_outside_ascii_is_found_again) {
  const std::string directory = fresh_directory("durable-name") + "/zust\xC3\xA4nde";
  {
    auto opened = Fabric::open(durable(210, directory));
    ctx.check(opened.has_value(), "a UTF-8 directory name opens");
    ctx.check(opened.value()->register_state(simple_spec(1)).has_value(), "state registered");
  }
  auto reopened = Fabric::open(durable(210, directory));
  ctx.check(reopened.has_value(), "reopens");
  ctx.check(reopened.value()
                ->query_state(StateId::from_value(1), StateGeneration::from_value(1))
                .has_value(),
            "the state is found again");
}

CCSF_CASE(durability, a_control_plane_has_one_owner) {
  const std::string directory = fresh_directory("durable-owner");
  auto first = Fabric::open(durable(211, directory));
  ctx.check(first.has_value(), "the first runtime opens the control plane");
  const CoordinatorEpoch epoch = first.value()->coordinator_epoch();
  auto second = Fabric::open(durable(211, directory));
  ctx.check(!second.has_value(), "a second runtime cannot open it at the same time");
  ctx.check(second.error().code == ErrorCode::SPLIT_BRAIN_RISK, "reported as SPLIT_BRAIN_RISK");
  first.value().reset();
  auto next = Fabric::open(durable(211, directory));
  ctx.check(next.has_value(), "the control plane is free again once its owner has gone");
  ctx.check(next.value()->coordinator_epoch() == epoch.next(),
            "the refused runtime did not advance the epoch");
}

CCSF_CASE(durability, an_inspection_changes_nothing) {
  const std::string directory = fresh_directory("durable-inspect");
  CoordinatorEpoch epoch;
  {
    auto world = make_world(durable(212, directory));
    ctx.check(world != nullptr, "world opens");
    ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
    epoch = world->epoch();
  }
  const std::vector<std::byte> snapshot = read_all_bytes(snapshot_file(directory));
  const std::vector<std::byte> journal = read_all_bytes(journal_file(directory));
  FabricConfig config = durable(212, directory);
  config.read_only = true;
  {
    auto inspected = Fabric::open(config);
    ctx.check(inspected.has_value(), "an existing control plane opens for inspection");
    ctx.check(inspected.value()->coordinator_epoch() == epoch,
              "the inspection shows the epoch that is in force");
    ctx.check(inspected.value()->list_states().value().size() == 1U, "the states can be read");
    auto refused = inspected.value()->register_state(simple_spec(1));
    ctx.check(!refused.has_value() && refused.error().code == ErrorCode::NOT_SUPPORTED,
              "a mutation is refused");
  }
  ctx.check(read_all_bytes(snapshot_file(directory)) == snapshot &&
                read_all_bytes(journal_file(directory)) == journal,
            "neither the snapshot nor the journal has changed");
  config.persistence_directory = directory + "/absent";
  ctx.check(!Fabric::open(config).has_value(), "nothing is made up where no control plane exists");
  ctx.check(!std::filesystem::exists(directory + "/absent"), "and no directory is created");
}

CCSF_CASE(durability, a_new_control_plane_is_not_reported_as_recovered) {
  const std::string directory = fresh_directory("durable-new");
  auto opened = Fabric::open(durable(213, directory));
  ctx.check(opened.has_value(), "opens");
  ctx.check(!opened.value()->status().recovered_from_durable_state,
            "an empty directory holds nothing to recover");
}

CCSF_CASE(durability, a_mutation_the_journal_missed_leaves_no_gap) {
  const std::string directory = fresh_directory("durable-gap");
  FabricConfig config = durable(214, directory);
  config.require_durable_commits = false;
  {
    auto world = make_world(config);
    ctx.check(world != nullptr, "world opens");
    std::FILE* reader = open_scratch_file(journal_file(directory), "rb");
    ctx.check(reader != nullptr, "the journal is held open so that nothing can be appended");
    StateGenerationSpec spec = simple_spec(world->state.value());
    const bool registered = world->fabric->register_state(spec).has_value();
    std::fclose(reader);
    ctx.check(registered, "without durable commits the state is registered in memory");
    ReplicaRegistration registration;
    registration.state_id = world->state;
    registration.state_generation = world->generation;
    registration.location.cluster_id = world->cluster_a;
    ctx.check(world->fabric->register_replica(registration).has_value(),
              "a copy of that state is registered once the journal can be written again");
  }
  ctx.equal(open_error(config), std::string(),
            "the journal does not name a state it never recorded");
}
