// Cross-Cluster State Fabric - every declared rule is enforced where it matters.
// Copyright 2026 Summon Software Labs.
// Licensed under the Apache License, Version 2.0.

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "ccsf/fabric.hpp"
#include "ccsf/placement.hpp"
#include "framework.hpp"
#include "harness.hpp"

using namespace ccsf;
using namespace ccsf::test;

namespace {

std::unique_ptr<World> open_world(std::uint64_t coordinator) {
  return make_world(base_config(CoordinatorId::from_value(coordinator), ClusterId::from_value(100)));
}

/// Registers and commits one generation after "shape" has adjusted its spec.
Status publish_shaped(World& world, const std::function<void(StateGenerationSpec&)>& shape,
                      std::uint64_t size = 1024) {
  StateGenerationSpec spec;
  spec.state_id = world.state;
  spec.generation = world.generation;
  spec.logical_size = SizeValue::of(size);
  spec.content_digest = digest_of("payload");
  spec.durability = DurabilityClass::DURABLE;
  spec.replication_requirements.maximum_replicas = 4;
  shape(spec);
  auto registered = world.fabric->register_state(spec);
  if (!registered) {
    return registered.error();
  }
  auto committed = world.fabric->commit_state_generation(spec.state_id, spec.generation,
                                                         CommitId::from_value(world.ids.take()));
  return committed ? Status{} : Status{committed.error()};
}

ReplicationRequest replicate_to(const World& world, ClusterId destination) {
  ReplicationRequest request;
  request.state_id = world.state;
  request.state_generation = world.generation;
  request.destination_cluster = destination;
  return request;
}

Result<ReplicaRecord> complete(World& world, const TransferAuthorization& auth,
                               const std::string& payload = "payload") {
  TransferCompletion completion;
  completion.replica_id = auth.destination_replica;
  completion.operation_id = auth.operation_id;
  completion.measured_digest = digest_of(payload);
  return world.fabric->record_transfer_completion(completion);
}

Result<ReplicaRecord> verify(World& world, ReplicaId replica,
                             const std::string& payload = "payload",
                             DurabilityClass durability = DurabilityClass::DURABLE) {
  ReplicaVerification verification;
  verification.replica_id = replica;
  verification.integrity_verified = true;
  verification.measured_digest = digest_of(payload);
  verification.established_durability = durability;
  return world.fabric->verify_replica(verification);
}

bool prepare(World& world, const TransferAuthorization& auth) {
  return complete(world, auth).has_value() &&
         verify(world, auth.destination_replica).has_value();
}

Result<OperationRecord> commit(World& world, const TransferAuthorization& auth,
                               bool retire_source = false) {
  OperationCommit request;
  request.operation_id = auth.operation_id;
  request.commit_id = CommitId::from_value(world.ids.take());
  request.retire_source = retire_source;
  return world.fabric->commit_operation(request);
}

/// A prepared copy that belongs to no operation.
Result<ReplicaId> prepared_copy(World& world, ClusterId cluster,
                                DurabilityClass durability = DurabilityClass::DURABLE) {
  ReplicaRegistration registration;
  registration.state_id = world.state;
  registration.state_generation = world.generation;
  registration.location.cluster_id = cluster;
  registration.lifecycle = ReplicaLifecycle::TRANSFERRING;
  auto registered = world.fabric->register_replica(registration);
  if (!registered) {
    return registered.error();
  }
  TransferCompletion completion;
  completion.replica_id = registered.value().replica_id;
  completion.measured_digest = digest_of("payload");
  auto completed = world.fabric->record_transfer_completion(completion);
  if (!completed) {
    return completed.error();
  }
  auto verified = verify(world, registered.value().replica_id, "payload", durability);
  if (!verified) {
    return verified.error();
  }
  return registered.value().replica_id;
}

Result<ReplicaRecord> commit_copy(World& world, ReplicaId replica) {
  ReplicaCommit request;
  request.replica_id = replica;
  request.commit_id = CommitId::from_value(world.ids.take());
  return world.fabric->commit_replica(request);
}

bool seed(World& world, ClusterId cluster) {
  auto copy = prepared_copy(world, cluster);
  return copy.has_value() && commit_copy(world, copy.value()).has_value();
}

ErrorCode code_of(const Error& error) { return error.code; }

PlacementCandidate healthy_candidate(std::uint64_t cluster, std::uint64_t region) {
  PlacementCandidate candidate;
  candidate.cluster_id = ClusterId::from_value(cluster);
  candidate.cluster_incarnation = ClusterIncarnationId::from_value(cluster);
  candidate.region = RegionId::from_value(region);
  candidate.failure_domain = FailureDomainId::from_value(cluster);
  candidate.health = ClusterHealthState::HEALTHY;
  candidate.evidence.present = true;
  candidate.compatibility = CompatibilityResult::COMPATIBLE;
  candidate.integrity_evidence_available = true;
  candidate.achievable_durability = ReplicaDurabilityState::DURABLE;
  candidate.transfer_bytes = SizeValue::of(1ULL << 20U);
  return candidate;
}

StateGenerationRecord placed_state() {
  StateGenerationRecord state;
  state.state_id = StateId::from_value(1);
  state.generation = StateGeneration::from_value(1);
  return state;
}

}  // namespace

CCSF_CASE(enforcement, the_constraints_of_a_state_bind_its_placement) {
  auto world = open_world(300);
  ctx.check(world != nullptr, "world");
  const ClusterId forbidden = world->cluster_b;
  ctx.check(publish_shaped(*world,
                           [forbidden](StateGenerationSpec& spec) {
                             spec.placement_constraints.prohibited_clusters = {forbidden};
                           })
                .has_value(),
            "a state that must not be placed in cluster B is committed");
  ctx.check(seed(*world, world->cluster_a), "seeded in cluster A");
  auto refused = world->fabric->authorize_replication(replicate_to(*world, forbidden));
  ctx.check(!refused.has_value(), "no transfer into the forbidden cluster is authorized");
  ctx.check(code_of(refused.error()) == ErrorCode::DESTINATION_INELIGIBLE,
            "reported as an ineligible destination");
  ctx.check(world->fabric->authorize_replication(replicate_to(*world, world->cluster_c)).has_value(),
            "another cluster remains legal");
}

CCSF_CASE(enforcement, a_denied_source_is_not_used) {
  auto world = open_world(301);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
  ctx.check(seed(*world, world->cluster_a), "seeded in cluster A");
  ReplicationPolicyRecord policy = default_replication_policy(9001, 2);
  policy.source_rules.denied_clusters = {world->cluster_a};
  ctx.check(world->fabric->publish_replication_policy(policy).has_value(), "policy published");
  ReplicationRequest request = replicate_to(*world, world->cluster_b);
  request.replication_policy = policy;
  auto refused = world->fabric->authorize_replication(request);
  ctx.check(!refused.has_value(), "a cluster the policy denies as a source is not read from");
  ctx.check(code_of(refused.error()) == ErrorCode::NO_AUTHORITATIVE_REPLICA,
            "no other source exists");
}

CCSF_CASE(enforcement, a_destination_needs_current_evidence) {
  PlacementRequest request;
  PlacementCandidate candidate = healthy_candidate(11, 1);
  const StateGenerationRecord state = placed_state();
  ctx.check(evaluate_hard_constraints(candidate, request, &state).accepted,
            "a cluster with current evidence is accepted");
  candidate.evidence.present = false;
  candidate.evidence.revalidation_required = true;
  const ConstraintOutcome outcome = evaluate_hard_constraints(candidate, request, &state);
  ctx.check(!outcome.accepted && outcome.code == ErrorCode::STALE_EVIDENCE,
            "a cluster whose evidence did not survive a restart is not a destination");
}

CCSF_CASE(enforcement, two_replicas_in_one_region_are_one_region) {
  PlacementRequest request;
  request.policy.constraints.minimum_region_diversity = 2;
  request.current_clusters = {ClusterId::from_value(12), ClusterId::from_value(13)};
  request.current_regions = {RegionId::from_value(1), RegionId::from_value(1)};
  const StateGenerationRecord state = placed_state();
  ctx.check(!evaluate_hard_constraints(healthy_candidate(11, 1), request, &state).accepted,
            "a third replica in the same region does not meet a floor of two regions");
  ctx.check(evaluate_hard_constraints(healthy_candidate(11, 2), request, &state).accepted,
            "a replica in another region does");
}

CCSF_CASE(enforcement, an_unknown_rate_does_not_look_like_an_instant_transfer) {
  PlacementRequest request;
  request.policy.weights.predicted_transfer_duration = -100;
  PlacementCandidate measured = healthy_candidate(20, 1);
  measured.capacity.inbound_bytes_per_tick = 1024;
  measured.predicted_transfer_ticks = 1024;
  PlacementCandidate silent = healthy_candidate(10, 2);
  request.candidates = {silent, measured};
  const StateGenerationRecord state = placed_state();
  const PlacementEvaluation evaluation = evaluate_placement(request, &state);
  ctx.check(evaluation.chosen_cluster == measured.cluster_id,
            "a cluster that published no rate does not win against a measured one");
}

CCSF_CASE(enforcement, reserved_capacity_is_not_given_twice) {
  auto world = open_world(302);
  ctx.check(world != nullptr, "world");
  ClusterEvidenceUpdate update;
  update.cluster_id = world->cluster_b;
  update.incarnation = world->fabric->query_cluster(world->cluster_b).value().incarnation;
  update.has_capacity = true;
  update.capacity.total_logical_bytes = 10000;
  update.capacity.inbound_bytes_per_tick = 1000;
  ctx.check(world->fabric->publish_cluster_evidence(update).has_value(),
            "cluster B reports 10000 free bytes");
  const auto keep = [](StateGenerationSpec&) {};
  const StateId first = world->state;
  ctx.check(publish_shaped(*world, keep, 6000).has_value() && seed(*world, world->cluster_a),
            "one state of 6000 bytes");
  auto reserved = world->fabric->authorize_replication(replicate_to(*world, world->cluster_b));
  ctx.check(reserved.has_value(), "its transfer reserves room in cluster B");
  world->state = StateId::from_value(world->ids.take());
  ctx.check(publish_shaped(*world, keep, 6000).has_value() && seed(*world, world->cluster_a),
            "another state of 6000 bytes");
  auto refused = world->fabric->authorize_replication(replicate_to(*world, world->cluster_b));
  ctx.check(!refused.has_value(), "the reserved room is not promised a second time");
  OperationCancellation cancellation;
  cancellation.operation_id = reserved.value().operation_id;
  ctx.check(world->fabric->cancel_operation(cancellation).has_value(), "the first is cancelled");
  ctx.check(world->fabric->authorize_replication(replicate_to(*world, world->cluster_b)).has_value(),
            "and its room is free again");
  ctx.check(first != world->state, "two different states competed");
}

CCSF_CASE(enforcement, an_operation_is_bound_to_the_policy_it_was_authorized_under) {
  auto world = open_world(303);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
  ctx.check(seed(*world, world->cluster_a), "seeded");
  ReplicationPolicyRecord policy = default_replication_policy(9002, 2);
  ctx.check(world->fabric->publish_replication_policy(policy).has_value(), "policy published");
  ReplicationRequest request = replicate_to(*world, world->cluster_b);
  request.replication_policy = policy;
  auto auth = world->fabric->authorize_replication(request);
  ctx.check(auth.has_value() && prepare(*world, auth.value()), "a destination is prepared");
  policy.generation = policy.generation.next();
  policy.destination_rules.denied_clusters = {world->cluster_b};
  ctx.check(world->fabric->publish_replication_policy(policy).has_value(),
            "the policy now denies that destination");
  auto refused = commit(*world, auth.value());
  ctx.check(!refused.has_value(), "the operation authorized under the old policy cannot commit");
  ctx.check(code_of(refused.error()) == ErrorCode::STALE_EVIDENCE, "reported as stale evidence");
}

CCSF_CASE(enforcement, a_policy_generation_names_one_content) {
  auto world = open_world(304);
  ctx.check(world != nullptr, "world");
  ReplicationPolicyRecord policy = default_replication_policy(9003, 2);
  ctx.check(world->fabric->publish_replication_policy(policy).has_value(), "published");
  ctx.check(world->fabric->publish_replication_policy(policy).has_value(),
            "publishing the same content again is idempotent");
  policy.retention.maximum_replicas_per_state = 3;
  auto conflicting = world->fabric->publish_replication_policy(policy);
  ctx.check(!conflicting.has_value() &&
                code_of(conflicting.error()) == ErrorCode::DUPLICATE_CONFLICT,
            "other content under the same generation is a conflict");
  PlacementPolicyRecord placement = default_placement_policy(9004);
  ctx.check(world->fabric->publish_placement_policy(placement).has_value(), "published");
  placement.weights.transfer_cost = 7;
  ctx.check(!world->fabric->publish_placement_policy(placement).has_value(),
            "the same holds for placement policies");
}

CCSF_CASE(enforcement, an_operation_needs_a_commit_identity) {
  auto world = open_world(305);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
  ctx.check(seed(*world, world->cluster_a), "seeded");
  auto auth = world->fabric->authorize_replication(replicate_to(*world, world->cluster_b));
  ctx.check(auth.has_value() && prepare(*world, auth.value()), "a destination is prepared");
  OperationCommit anonymous;
  anonymous.operation_id = auth.value().operation_id;
  auto refused = world->fabric->commit_operation(anonymous);
  ctx.check(!refused.has_value() && code_of(refused.error()) == ErrorCode::INVALID_ARGUMENT,
            "a commit without an identity is refused");
}

CCSF_CASE(enforcement, a_destination_is_not_committed_past_its_operation) {
  auto world = open_world(306);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_shaped(*world, [](StateGenerationSpec&) {}).has_value(), "state committed");
  ctx.check(seed(*world, world->cluster_a), "seeded");
  auto auth = world->fabric->authorize_replication(replicate_to(*world, world->cluster_b));
  ctx.check(auth.has_value() && prepare(*world, auth.value()), "a destination is prepared");
  ctx.check(replicate(*world, world->cluster_c).has_value(), "the membership moves on");
  ctx.check(!commit(*world, auth.value()).has_value(), "the operation cannot commit any more");
  auto bypass = commit_copy(*world, auth.value().destination_replica);
  ctx.check(!bypass.has_value(), "and its destination cannot be committed directly instead");
  ctx.check(code_of(bypass.error()) == ErrorCode::POLICY_VIOLATION, "reported as a violation");
}

CCSF_CASE(enforcement, a_state_is_not_replicated_beyond_its_own_maximum) {
  auto world = open_world(307);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_shaped(*world,
                           [](StateGenerationSpec& spec) {
                             spec.replication_requirements.maximum_replicas = 1;
                           })
                .has_value(),
            "a state that permits one replica");
  ctx.check(seed(*world, world->cluster_a), "its only replica");
  auto copy = prepared_copy(*world, world->cluster_b);
  ctx.check(copy.has_value(), "a second copy is prepared");
  auto refused = commit_copy(*world, copy.value());
  ctx.check(!refused.has_value() && code_of(refused.error()) == ErrorCode::OVER_REPLICATED,
            "a second authoritative replica is refused");
  MigrationRequest move;
  move.state_id = world->state;
  move.state_generation = world->generation;
  move.destination_cluster = world->cluster_c;
  move.retire_source_after_commit = true;
  auto auth = world->fabric->authorize_migration(move);
  ctx.check(auth.has_value() && prepare(*world, auth.value()) &&
                commit(*world, auth.value(), true).has_value(),
            "a migration that retires its source still fits");
}

CCSF_CASE(enforcement, a_replica_below_the_durability_floor_is_not_committed) {
  auto world = open_world(308);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_shaped(*world,
                           [](StateGenerationSpec& spec) {
                             spec.replication_requirements.minimum_durability =
                                 DurabilityClass::DURABLE;
                           })
                .has_value(),
            "a state that requires durable replicas");
  auto copy = prepared_copy(*world, world->cluster_a, DurabilityClass::STANDARD);
  ctx.check(copy.has_value(), "a copy that is not durable is prepared");
  ctx.check(!commit_copy(*world, copy.value()).has_value(), "it cannot become authoritative");
  ctx.check(seed(*world, world->cluster_b), "a durable copy can");
}

CCSF_CASE(enforcement, a_transfer_with_the_wrong_bytes_ends_its_operation) {
  auto world = open_world(309);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
  ctx.check(seed(*world, world->cluster_a), "seeded");
  auto auth = world->fabric->authorize_replication(replicate_to(*world, world->cluster_b));
  ctx.check(auth.has_value(), "authorized");
  auto completed = complete(*world, auth.value(), "other bytes");
  ctx.check(!completed.has_value() &&
                code_of(completed.error()) == ErrorCode::INTEGRITY_MISMATCH,
            "the wrong bytes are detected");
  ctx.check(world->fabric->query_operation(auth.value().operation_id).value().state ==
                OperationState::FAILED,
            "the operation has failed");
  ctx.check(world->fabric->status().counters.active_operations == 0U,
            "and holds no reservation any more");
}

CCSF_CASE(enforcement, a_member_that_fails_verification_fences_pending_operations) {
  auto world = open_world(310);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_shaped(*world, [](StateGenerationSpec&) {}).has_value(), "state committed");
  ctx.check(seed(*world, world->cluster_a), "seeded in cluster A");
  auto member = replicate(*world, world->cluster_b);
  ctx.check(member.has_value(), "cluster B is a member");
  auto auth = world->fabric->authorize_replication(replicate_to(*world, world->cluster_c));
  ctx.check(auth.has_value() && prepare(*world, auth.value()), "cluster C is prepared");
  ctx.check(!verify(*world, member.value(), "decayed").has_value(), "the copy in B has decayed");
  auto refused = commit(*world, auth.value());
  ctx.check(!refused.has_value(), "the replica set the operation was authorized against is gone");
  ctx.check(code_of(refused.error()) == ErrorCode::STALE_REPLICA_SET_GENERATION,
            "reported as STALE_REPLICA_SET_GENERATION");
}

CCSF_CASE(enforcement, a_revalidated_member_counts_again) {
  auto world = open_world(311);
  ctx.check(world != nullptr, "world");
  CompatibilityDescriptor required;
  required.set("accelerator", "sm_120");
  ctx.check(publish_state(*world, "payload", 1024, ConsistencyMode::IMMUTABLE, 2, required)
                .has_value(),
            "a state with a compatibility requirement");
  auto seeded = seed_replica(*world, world->cluster_a, ReplicaDurabilityState::DURABLE);
  ctx.check(seeded.has_value(), "seeded");
  ReplicaVerification verification;
  verification.replica_id = seeded.value();
  verification.integrity_verified = true;
  verification.measured_digest = digest_of("payload");
  verification.compatibility_descriptor.set("storage", "nvme");
  ctx.check(!world->fabric->verify_replica(verification).has_value(),
            "a verification without the required attribute leaves compatibility unknown");
  ReplicaTransition transition;
  transition.replica_id = seeded.value();
  auto revalidated = world->fabric->revalidate_replica(transition);
  ctx.check(revalidated.has_value(), "the cluster still publishes the attribute");
  ctx.check(replica_counts_toward_replication_factor(revalidated.value()),
            "a revalidation that succeeds restores the replica");
}

CCSF_CASE(enforcement, ownership_of_a_superseded_generation_stays_where_it_is) {
  auto world = open_world(312);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_state(*world, "payload", 1024, ConsistencyMode::SINGLE_WRITER, 2).has_value(),
            "a single-writer state");
  auto owner = seed_replica(*world, world->cluster_a, ReplicaDurabilityState::DURABLE, true);
  ctx.check(owner.has_value(), "cluster A owns it");
  auto copy = prepared_copy(*world, world->cluster_b);
  ctx.check(copy.has_value(), "a copy is prepared in cluster B");
  StateGenerationSpec next = world->last_spec;
  next.generation = StateGeneration::from_value(2);
  next.content_digest = digest_of("second");
  ctx.check(world->fabric->register_state(next).has_value() &&
                world->fabric
                    ->commit_state_generation(world->state, next.generation,
                                              CommitId::from_value(world->ids.take()))
                    .has_value(),
            "the generation is superseded");
  OwnershipTransferRequest handoff;
  handoff.state_id = world->state;
  handoff.state_generation = world->generation;
  handoff.expected_current_owner = owner.value();
  handoff.new_owner_replica = copy.value();
  handoff.new_owner_cluster = world->cluster_b;
  handoff.handoff_commit = CommitId::from_value(world->ids.take());
  auto refused = world->fabric->transfer_ownership(handoff);
  ctx.check(!refused.has_value() &&
                code_of(refused.error()) == ErrorCode::STALE_STATE_GENERATION,
            "a handover cannot make a copy of the old generation authoritative");
}

CCSF_CASE(enforcement, a_migrated_immutable_replica_can_be_retired) {
  auto world = open_world(313);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_shaped(*world, [](StateGenerationSpec&) {}).has_value(), "immutable state");
  ctx.check(seed(*world, world->cluster_a), "seeded");
  MigrationRequest move;
  move.state_id = world->state;
  move.state_generation = world->generation;
  move.destination_cluster = world->cluster_b;
  move.retire_source_after_commit = true;
  auto auth = world->fabric->authorize_migration(move);
  ctx.check(auth.has_value() && prepare(*world, auth.value()) &&
                commit(*world, auth.value(), true).has_value(),
            "the state is migrated to cluster B");
  ctx.check(replicate(*world, world->cluster_c).has_value(), "and replicated to cluster C");
  ReplicaTransition retire;
  retire.replica_id = auth.value().destination_replica;
  ctx.check(world->fabric->retire_replica(retire).has_value(),
            "a replica of state that needs no owner can be retired");
}

CCSF_CASE(enforcement, a_destructive_move_is_not_redirected) {
  auto world = open_world(314);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
  ctx.check(seed(*world, world->cluster_a), "the only replica is in cluster A");
  MigrationRequest move;
  move.state_id = world->state;
  move.state_generation = world->generation;
  move.source_cluster = world->cluster_c;
  move.destination_cluster = world->cluster_b;
  move.retire_source_after_commit = true;
  auto refused = world->fabric->authorize_migration(move);
  ctx.check(!refused.has_value() && code_of(refused.error()) == ErrorCode::SOURCE_INELIGIBLE,
            "a move out of cluster C does not retire the replica in cluster A");
}

CCSF_CASE(enforcement, an_operation_ends_with_its_destination) {
  auto world = open_world(315);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
  ctx.check(seed(*world, world->cluster_a), "seeded");
  auto lost = world->fabric->authorize_replication(replicate_to(*world, world->cluster_b));
  ctx.check(lost.has_value(), "a transfer into cluster B is authorized");
  const ClusterRecord cluster = world->fabric->query_cluster(world->cluster_b).value();
  ctx.check(world->fabric->mark_cluster_unreachable(world->cluster_b, cluster.incarnation, "lost")
                .has_value(),
            "cluster B is lost");
  ctx.check(world->fabric->query_operation(lost.value().operation_id).value().is_terminal(),
            "the transfer into it has ended");
  auto dropped = world->fabric->authorize_replication(replicate_to(*world, world->cluster_c));
  ctx.check(dropped.has_value(), "a transfer into cluster C is authorized");
  ReplicaTransition quarantine;
  quarantine.replica_id = dropped.value().destination_replica;
  quarantine.reason = "suspicious";
  ctx.check(world->fabric->quarantine_replica(quarantine).has_value(), "quarantined");
  ctx.check(world->fabric->status().counters.active_operations == 0U,
            "no operation is left waiting for a destination that is gone");
}

CCSF_CASE(enforcement, a_late_commit_does_not_take_the_state_back) {
  auto world = open_world(316);
  ctx.check(world != nullptr, "world");
  StateGenerationSpec older;
  older.state_id = world->state;
  older.generation = StateGeneration::from_value(1);
  older.content_digest = digest_of("one");
  StateGenerationSpec newer = older;
  newer.generation = StateGeneration::from_value(2);
  newer.content_digest = digest_of("two");
  ctx.check(world->fabric->register_state(older).has_value() &&
                world->fabric->register_state(newer).has_value(),
            "two generations are staged");
  ctx.check(world->fabric
                ->commit_state_generation(world->state, newer.generation,
                                          CommitId::from_value(1))
                .has_value(),
            "the newer one is committed");
  auto late = world->fabric->commit_state_generation(world->state, older.generation,
                                                     CommitId::from_value(2));
  ctx.check(!late.has_value() && code_of(late.error()) == ErrorCode::STALE_STATE_GENERATION,
            "a commit of the older one that arrives late is refused");
  ctx.check(world->fabric->current_state(world->state).value().generation == newer.generation,
            "the newer generation stays current");
}

CCSF_CASE(enforcement, the_trunk_answers_for_a_branched_state) {
  auto world = open_world(317);
  ctx.check(world != nullptr, "world");
  const auto publish = [&world](std::uint64_t generation, std::uint64_t branches_from) {
    StateGenerationSpec spec;
    spec.state_id = world->state;
    spec.generation = StateGeneration::from_value(generation);
    spec.content_digest = digest_of("g" + std::to_string(generation));
    spec.branch = branches_from != 0U;
    spec.branches_from = StateGeneration::from_value(branches_from);
    return world->fabric->register_state(spec).has_value() &&
           world->fabric
               ->commit_state_generation(world->state, spec.generation,
                                         CommitId::from_value(generation))
               .has_value();
  };
  ctx.check(publish(1, 0) && publish(5, 0) && publish(3, 1),
            "the trunk is at generation 5 and a branch of generation 1 is current beside it");
  ctx.check(world->fabric->current_state(world->state).value().generation.value() == 5U,
            "the current generation of the state is the trunk's");
  ctx.check(world->fabric->snapshot().current_generation(world->state)->generation.value() == 5U,
            "a snapshot says the same");
}

CCSF_CASE(enforcement, a_retired_cluster_returns_only_with_a_new_boot) {
  auto world = open_world(318);
  ctx.check(world != nullptr, "world");
  const ClusterRecord cluster = world->fabric->query_cluster(world->cluster_b).value();
  ctx.check(world->fabric->retire_cluster(world->cluster_b, cluster.incarnation).has_value(),
            "cluster B is retired");
  ClusterRegistration again = make_cluster_registration(
      world->ids, world->cluster_b, world->region_one, FailureDomainId::from_value(2),
      cluster.worker_boot_id, ClusterHealthState::HEALTHY);
  auto refused = world->fabric->register_cluster(again);
  ctx.check(!refused.has_value() &&
                code_of(refused.error()) == ErrorCode::STALE_CLUSTER_INCARNATION,
            "the retired incarnation does not come back to life");
  again.worker_boot_id = WorkerBootId::from_value(world->ids.take());
  auto registered = world->fabric->register_cluster(again);
  ctx.check(registered.has_value() && registered.value().incarnation != cluster.incarnation,
            "a new boot registers a new incarnation");
}

CCSF_CASE(enforcement, an_expired_reservation_commits_nothing) {
  auto world = open_world(319);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
  ctx.check(seed(*world, world->cluster_a), "seeded");
  auto auth = world->fabric->authorize_replication(replicate_to(*world, world->cluster_b));
  ctx.check(auth.has_value() && prepare(*world, auth.value()), "a destination is prepared");
  ctx.check(world->fabric->advance_time(auth.value().reservation_expires_at).has_value(),
            "the reservation runs out");
  auto refused = commit(*world, auth.value());
  ctx.check(!refused.has_value() &&
                code_of(refused.error()) == ErrorCode::STALE_OPERATION_GENERATION,
            "the operation commits nothing after its reservation");
}

CCSF_CASE(enforcement, a_replica_is_registered_by_the_live_worker) {
  auto world = open_world(320);
  ctx.check(world != nullptr, "world");
  ctx.check(publish_state(*world, "payload", 1024).has_value(), "state committed");
  ReplicaRegistration registration;
  registration.state_id = world->state;
  registration.state_generation = world->generation;
  registration.location.cluster_id = world->cluster_a;
  registration.worker_boot_id = WorkerBootId::from_value(424242);
  auto refused = world->fabric->register_replica(registration);
  ctx.check(!refused.has_value() && code_of(refused.error()) == ErrorCode::STALE_WORKER,
            "a worker boot that is not live registers nothing");
}
