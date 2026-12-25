// Cross-Cluster State Fabric - coordinator session and stop proof obligations.
// Copyright 2026 Summon Software Labs.
// Licensed under the Apache License, Version 2.0.
//
// These cases run a coordinator inside the test process on a loopback port and
// drive it through real control connections. A case never leaves a thread
// behind: every wait is bounded and a coordinator that fails to react is
// released by other means so that the failure is reported instead of hanging.

#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ccsf/cluster_agent.hpp"
#include "ccsf/coordinator.hpp"
#include "ccsf/process.hpp"
#include "ccsf/protocol.hpp"
#include "ccsf/transport.hpp"
#include "framework.hpp"
#include "harness.hpp"

using namespace ccsf;
using namespace ccsf::test;

namespace {

/// How long a missing reaction is awaited before it is reported as the defect it
/// is. No correct run comes near it, however busy the machine: it decides nothing
/// but when a failure is told.
constexpr std::chrono::seconds kReactionBound{600};

CoordinatorConfig coordinator_config(std::uint64_t id) {
  CoordinatorConfig config;
  config.coordinator_id = CoordinatorId::from_value(id);
  config.home_cluster = ClusterId::from_value(100);
  config.require_durable_commits = false;
  config.placement_policy = default_placement_policy(1);
  config.replication_policy = default_replication_policy(2, 2);
  return config;
}

/// Runs serve() on its own thread and reports when it has returned.
class Served {
 public:
  explicit Served(Coordinator& coordinator)
      : coordinator_(coordinator), done_(finished_.get_future()), thread_([this]() {
          (void)coordinator_.serve();
          finished_.set_value();
        }) {}
  ~Served() {
    coordinator_.request_stop();
    if (thread_.joinable()) {
      thread_.join();
    }
  }
  Served(const Served&) = delete;
  Served& operator=(const Served&) = delete;

  [[nodiscard]] bool returned_within(std::chrono::seconds bound) {
    return done_.wait_for(bound) == std::future_status::ready;
  }

 private:
  Coordinator& coordinator_;
  std::promise<void> finished_;
  std::future<void> done_;
  std::thread thread_;
};

using Client = std::unique_ptr<CoordinatorClient>;

Client connect_client(const Coordinator& coordinator) {
  auto client = CoordinatorClient::connect("127.0.0.1", coordinator.port());
  if (!client) {
    return nullptr;
  }
  return std::move(client.value());
}

struct Deployment {
  IdSource ids;
  ClusterId source{ClusterId::from_value(201)};
  ClusterId destination{ClusterId::from_value(202)};
  StateId state{StateId::from_value(301)};
  StateGeneration generation{StateGeneration::from_value(1)};
};

ClusterRegistration cluster_shape(Deployment& deployment, ClusterId cluster) {
  return make_cluster_registration(deployment.ids, cluster, RegionId::from_value(1),
                                   FailureDomainId::from_value(cluster.value()),
                                   WorkerBootId::from_value(cluster.value() + 5000U),
                                   ClusterHealthState::HEALTHY, {"gpu:sm_120"});
}

/// Registers a cluster through the control plane, without an agent session.
bool register_cluster(CoordinatorClient& client, Deployment& deployment, ClusterId cluster) {
  return client.reincarnate_cluster(cluster_shape(deployment, cluster)).has_value();
}

/// Registers a cluster the way an agent does: a session that says HELLO.
std::unique_ptr<TcpConnection> register_agent(const Coordinator& coordinator,
                                              Deployment& deployment, ClusterId cluster,
                                              std::uint16_t data_port = 1) {
  auto connection = TcpConnection::connect("127.0.0.1", coordinator.port());
  if (!connection) {
    return nullptr;
  }
  const ClusterRegistration shape = cluster_shape(deployment, cluster);
  HelloPayload hello;
  hello.cluster_id = cluster;
  hello.region = shape.region;
  hello.site = shape.site;
  hello.failure_domain = shape.failure_domain;
  hello.worker_id = WorkerId::from_value(cluster.value());
  hello.worker_boot_id = shape.worker_boot_id;
  hello.location_descriptor = shape.location_descriptor;
  hello.capabilities = shape.capabilities;
  hello.capabilities.canonicalize();
  hello.capacity = shape.capacity;
  hello.listen_port = data_port;
  ByteWriter writer;
  encode(writer, hello);
  Frame frame;
  frame.header.message_type = MessageType::HELLO;
  frame.payload = writer.data();
  if (!connection.value()->send_frame(frame)) {
    return nullptr;
  }
  auto reply = connection.value()->receive_frame(kMaxFramePayloadBytes);
  if (!reply || reply.value().header.message_type != MessageType::HELLO_ACK) {
    return nullptr;
  }
  ByteReader reader(reply.value().payload_span());
  HelloAckPayload ack;
  if (!decode(reader, &ack) || ack.accepted == 0U) {
    return nullptr;
  }
  return std::move(connection.value());
}

/// Commits one state generation and an authoritative replica of it in the
/// source cluster, entirely through control requests.
bool seed_source_replica(CoordinatorClient& client, Deployment& deployment) {
  const Digest digest = digest_of("payload");
  StateGenerationSpec spec;
  spec.state_id = deployment.state;
  spec.generation = deployment.generation;
  spec.lineage = LineageId::from_value(deployment.state.value());
  spec.state_class = StateClass::OPAQUE_STATE;
  spec.consistency = ConsistencyMode::IMMUTABLE;
  spec.logical_size = SizeValue::of(2048);
  spec.physical_size = SizeValue::of(2048);
  spec.content_digest = digest;
  spec.compatibility_id = CompatibilityId::from_value(deployment.ids.take());
  spec.compatibility_generation = CompatibilityGeneration::from_value(1);
  spec.durability = DurabilityClass::DURABLE;
  spec.reuse_class = ReuseClass::SHARED_READ;
  spec.expected_reuse = ReuseValue::estimated(14U, 800U);
  spec.replication_requirements =
      make_replication_policy(ReplicationPolicyId::from_value(1),
                              ReplicationPolicyGeneration::from_value(1),
                              ReplicationPolicyForm::N_REPLICAS, 2)
          .requirements;
  spec.provenance.producer = "test-harness";
  if (!client.register_state(spec) ||
      !client.commit_state(deployment.state, deployment.generation,
                           CommitId::from_value(deployment.ids.take()))) {
    return false;
  }

  ReplicaRegistration registration;
  registration.state_id = deployment.state;
  registration.state_generation = deployment.generation;
  registration.location.cluster_id = deployment.source;
  registration.lifecycle = ReplicaLifecycle::TRANSFERRING;
  registration.content_digest = digest;
  auto registered = client.register_replica(registration);
  if (!registered) {
    return false;
  }
  TransferCompletion completion;
  completion.replica_id = registered.value().replica_id;
  completion.replica_generation = registered.value().replica_generation;
  completion.cluster_id = deployment.source;
  completion.bytes_transferred = 2048;
  completion.measured_digest = digest;
  if (!client.record_transfer_completion(completion)) {
    return false;
  }
  ReplicaVerification verification;
  verification.replica_id = registered.value().replica_id;
  verification.replica_generation = registered.value().replica_generation;
  verification.cluster_id = deployment.source;
  verification.integrity_verified = true;
  verification.measured_digest = digest;
  verification.compatibility_verified = true;
  verification.established_durability = DurabilityClass::DURABLE;
  verification.verified_bytes = 2048;
  if (!client.verify_replica(verification)) {
    return false;
  }
  ReplicaCommit commit;
  commit.replica_id = registered.value().replica_id;
  commit.replica_generation = registered.value().replica_generation;
  commit.commit_id = CommitId::from_value(deployment.ids.take());
  return client.commit_replica(commit).has_value();
}

ReplicationRequest replicate_to_destination(const Deployment& deployment) {
  ReplicationRequest request;
  request.state_id = deployment.state;
  request.state_generation = deployment.generation;
  request.destination_cluster = deployment.destination;
  return request;
}

}  // namespace

CCSF_CASE(coordinator, stop_does_not_wait_for_an_idle_controller) {
  auto coordinator = Coordinator::start(coordinator_config(70));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool connected = false;
  bool acknowledged = false;
  bool returned = false;
  {
    Served served(*coordinator.value());
    Client idle = connect_client(*coordinator.value());
    Client stopper = connect_client(*coordinator.value());
    connected = idle != nullptr && stopper != nullptr && idle->status().has_value();
    if (connected) {
      acknowledged = stopper->shutdown_coordinator().has_value();
    }
    returned = served.returned_within(kReactionBound);
    // Dropping the idle connection releases a coordinator that is still waiting
    // for it, so the defect is reported rather than hanging the suite.
    idle.reset();
  }
  ctx.check(connected, "two controllers connect");
  ctx.check(acknowledged, "the shutdown request is acknowledged");
  ctx.check(returned,
            "serve() returns after a stop although another controller is still connected");
}

CCSF_CASE(coordinator, stop_releases_a_controller_awaiting_an_operation) {
  auto coordinator = Coordinator::start(coordinator_config(71));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool prepared = false;
  bool authorized = false;
  bool released = false;
  bool returned = false;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    Client waiting = connect_client(*coordinator.value());
    Client rescue = connect_client(*coordinator.value());
    Deployment deployment;
    prepared = control != nullptr && waiting != nullptr && rescue != nullptr &&
               register_cluster(*control, deployment, deployment.source) &&
               register_cluster(*control, deployment, deployment.destination) &&
               seed_source_replica(*control, deployment) && rescue->status().has_value();
    OperationId operation;
    if (prepared) {
      // Authorized on the runtime directly: no agent will ever move this
      // operation, so a controller awaiting it waits until something ends it.
      auto authorization =
          coordinator.value()->fabric().authorize_replication(replicate_to_destination(deployment));
      authorized = authorization.has_value();
      if (authorized) {
        operation = authorization.value().operation_id;
      }
    }
    if (authorized) {
      std::promise<void> answered;
      std::future<void> answer = answered.get_future();
      std::thread awaiting([&waiting, &answered, operation]() {
        (void)waiting->await_operation(operation);
        answered.set_value();
      });
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      coordinator.value()->request_stop();
      released = answer.wait_for(kReactionBound) == std::future_status::ready;
      if (!released) {
        // Ending the operation wakes a coordinator that left the controller
        // waiting, so the defect is reported rather than hanging the suite.
        OperationCancellation cancellation;
        cancellation.operation_id = operation;
        cancellation.reason = "released by the test";
        (void)rescue->cancel_operation(cancellation);
      }
      awaiting.join();
    }
    control.reset();
    waiting.reset();
    rescue.reset();
    returned = served.returned_within(kReactionBound);
  }
  ctx.check(prepared, "the deployment is prepared through the control plane");
  ctx.check(authorized, "an operation is in flight");
  ctx.check(released, "a stop releases the controller that awaits an operation");
  ctx.check(returned, "serve() returns after the stop");
}

CCSF_CASE(coordinator, an_undeliverable_transfer_intent_leaves_no_operation_in_flight) {
  auto coordinator = Coordinator::start(coordinator_config(72));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool prepared = false;
  bool refused = false;
  bool listed = false;
  std::size_t in_flight = 0;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    Deployment deployment;
    prepared = control != nullptr &&
               register_cluster(*control, deployment, deployment.source) &&
               register_cluster(*control, deployment, deployment.destination) &&
               seed_source_replica(*control, deployment);
    if (prepared) {
      // Both clusters are registered but neither has an agent session, so the
      // transfer intent cannot be delivered.
      refused = !control->authorize_replication(replicate_to_destination(deployment)).has_value();
      auto operations = control->list_operations();
      listed = operations.has_value();
      if (listed) {
        for (const OperationRecord& operation : operations.value()) {
          if (!operation.is_terminal()) {
            ++in_flight;
          }
        }
      }
    }
    control.reset();
  }
  ctx.check(prepared, "the deployment is prepared through the control plane");
  ctx.check(refused, "a replication whose intent cannot be delivered is refused");
  ctx.check(listed, "operations can be listed");
  ctx.check(in_flight == 0U, "the refused replication leaves no operation in flight");
}

CCSF_CASE(coordinator, a_reconnected_agent_is_not_dropped_when_its_old_session_ends) {
  auto coordinator = Coordinator::start(coordinator_config(73));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool prepared = false;
  bool old_session_ended = false;
  bool authorized = false;
  bool delivered = false;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    Deployment deployment;
    auto source = register_agent(*coordinator.value(), deployment, deployment.source);
    auto old_session = register_agent(*coordinator.value(), deployment, deployment.destination);
    auto new_session = register_agent(*coordinator.value(), deployment, deployment.destination);
    prepared = control != nullptr && source != nullptr && old_session != nullptr &&
               new_session != nullptr && seed_source_replica(*control, deployment);
    if (prepared) {
      // A frame no agent may send ends the old session; the coordinator closing
      // the connection shows that it has finished tearing the session down.
      Frame unexpected;
      unexpected.header.message_type = MessageType::DATA_REQUEST;
      old_session_ended = old_session->send_frame(unexpected).has_value() &&
                          !old_session->receive_frame(kMaxFramePayloadBytes).has_value();
    }
    if (old_session_ended) {
      authorized = control->authorize_replication(replicate_to_destination(deployment)).has_value();
    }
    if (authorized) {
      auto intent = new_session->receive_frame(kMaxFramePayloadBytes);
      delivered = intent.has_value() &&
                  intent.value().header.message_type == MessageType::TRANSFER_INTENT;
    }
    control.reset();
  }
  ctx.check(prepared, "two sessions register the destination cluster");
  ctx.check(old_session_ended, "the older session is ended");
  ctx.check(authorized, "the cluster is still reachable through its newer session");
  ctx.check(delivered, "the transfer intent is delivered on the newer session");
}

CCSF_CASE(coordinator, a_connection_that_opens_with_an_illegal_frame_is_closed) {
  auto coordinator = Coordinator::start(coordinator_config(74));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool sent = false;
  bool closed = false;
  {
    auto served = std::make_unique<Served>(*coordinator.value());
    auto connection = TcpConnection::connect("127.0.0.1", coordinator.value()->port());
    if (connection.has_value()) {
      Frame unexpected;
      unexpected.header.message_type = MessageType::DATA_REQUEST;
      sent = connection.value()->send_frame(unexpected).has_value();
    }
    if (sent) {
      std::promise<bool> finished;
      std::future<bool> outcome = finished.get_future();
      std::thread reading([&connection, &finished]() {
        finished.set_value(!connection.value()->receive_frame(kMaxFramePayloadBytes).has_value());
      });
      const bool reacted = outcome.wait_for(kReactionBound) == std::future_status::ready;
      if (!reacted) {
        // A coordinator that kept the connection gives it up only when it is
        // destroyed, so the defect is reported rather than hanging the suite.
        served.reset();
        coordinator.value().reset();
      }
      reading.join();
      closed = reacted && outcome.get();
    }
    served.reset();
  }
  ctx.check(sent, "the frame is sent");
  ctx.check(closed, "a connection whose first frame is neither HELLO nor a control request is closed");
}

CCSF_CASE(coordinator, a_stopped_agent_has_ended_its_data_connections) {
  auto coordinator = Coordinator::start(coordinator_config(75));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool started = false;
  bool hosted = false;
  bool stopped = false;
  bool ended = false;
  {
    Served served(*coordinator.value());
    Deployment deployment;
    const ClusterRegistration shape = cluster_shape(deployment, deployment.source);
    ClusterAgentConfig config;
    config.coordinator_port = coordinator.value()->port();
    config.cluster_id = deployment.source;
    config.region = shape.region;
    config.site = shape.site;
    config.failure_domain = shape.failure_domain;
    config.location_descriptor = shape.location_descriptor;
    config.capabilities = shape.capabilities;
    config.capacity = shape.capacity;
    auto agent = ClusterAgent::start(config);
    started = agent.has_value();
    if (started) {
      std::promise<void> finished;
      std::future<void> done = finished.get_future();
      std::thread serving([&agent, &finished]() {
        (void)agent.value()->serve();
        finished.set_value();
      });
      auto data = TcpConnection::connect("127.0.0.1", agent.value()->data_port());
      if (data.has_value()) {
        // Hosting bytes over the data plane proves that a thread of the agent is
        // serving this connection, and it keeps serving it afterwards.
        HostStatePayload host;
        host.state_id = deployment.state;
        host.state_generation = deployment.generation;
        host.replica_id = ReplicaId::from_value(901);
        host.replica_generation = ReplicaGeneration::from_value(1);
        host.bytes = pattern_bytes(64);
        host.expected_digest = payload_digest(64);
        ByteWriter writer;
        encode(writer, host);
        Frame frame;
        frame.header.message_type = MessageType::HOST_STATE;
        frame.payload = writer.data();
        if (data.value()->send_frame(frame).has_value()) {
          auto reply = data.value()->receive_frame(kMaxFramePayloadBytes);
          hosted = reply.has_value() &&
                   reply.value().header.message_type == MessageType::HOST_STATE_ACK;
        }
      }
      agent.value()->request_stop();
      stopped = done.wait_for(kReactionBound) == std::future_status::ready;
      // Once serve() has returned the agent may be destroyed, so no thread of it
      // may still be serving a data connection.
      ended = stopped && agent.value()->data_connections() == 1U;
      if (data.has_value()) {
        data.value()->close();
      }
      if (!ended) {
        // A data thread that outlived serve() needs a moment to leave the agent
        // before the agent is destroyed.
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
      }
      serving.join();
    }
  }
  ctx.check(started, "the agent registers");
  ctx.check(hosted, "the agent serves a data connection");
  ctx.check(stopped, "serve() returns after a stop");
  ctx.check(ended, "the data connection has ended by the time serve() returns");
}

namespace {

/// A cluster agent that serves on its own thread until it is destroyed.
class ServedAgent {
 public:
  ServedAgent(const Coordinator& coordinator, Deployment& deployment, ClusterId cluster) {
    const ClusterRegistration shape = cluster_shape(deployment, cluster);
    ClusterAgentConfig config;
    config.coordinator_port = coordinator.port();
    config.cluster_id = cluster;
    config.region = shape.region;
    config.site = shape.site;
    config.failure_domain = shape.failure_domain;
    config.location_descriptor = shape.location_descriptor;
    config.capabilities = shape.capabilities;
    config.capacity = shape.capacity;
    auto started = ClusterAgent::start(config);
    if (started) {
      agent_ = std::move(started.value());
      done_ = finished_.get_future();
      thread_ = std::thread([this]() {
        (void)agent_->serve();
        finished_.set_value();
      });
    }
  }
  ~ServedAgent() {
    if (agent_ != nullptr) {
      agent_->request_stop();
      thread_.join();
    }
  }
  ServedAgent(const ServedAgent&) = delete;
  ServedAgent& operator=(const ServedAgent&) = delete;

  [[nodiscard]] bool started() const { return agent_ != nullptr; }
  [[nodiscard]] ClusterAgent& agent() { return *agent_; }
  /// Asks the agent to stop and waits until serve() has returned.
  void stop() {
    agent_->request_stop();
    done_.wait();
  }

 private:
  std::unique_ptr<ClusterAgent> agent_;
  std::promise<void> finished_;
  std::future<void> done_;
  std::thread thread_;
};

/// Hands bytes to an agent over its data plane.
bool host_bytes(std::uint16_t port, ReplicaId replica, const std::vector<std::byte>& bytes) {
  auto connection = TcpConnection::connect("127.0.0.1", port);
  if (!connection) {
    return false;
  }
  HostStatePayload host;
  host.replica_id = replica;
  host.replica_generation = ReplicaGeneration::from_value(1);
  host.expected_digest = sha256(bytes);
  host.bytes = bytes;
  ByteWriter writer;
  encode(writer, host);
  Frame frame;
  frame.header.message_type = MessageType::HOST_STATE;
  frame.payload = writer.data();
  if (!connection.value()->send_frame(frame)) {
    return false;
  }
  auto reply = connection.value()->receive_frame(kMaxFramePayloadBytes);
  return reply.has_value() && reply.value().header.message_type == MessageType::HOST_STATE_ACK;
}

/// Commits a state of the given bytes with an authoritative replica in the
/// source cluster, and returns that replica.
Result<ReplicaId> seed_bytes(CoordinatorClient& client, Deployment& deployment, StateId state,
                             std::uint64_t size, const Digest& digest) {
  StateGenerationSpec spec;
  spec.state_id = state;
  spec.generation = deployment.generation;
  spec.logical_size = SizeValue::of(size);
  spec.content_digest = digest;
  auto registered = client.register_state(spec);
  if (!registered) {
    return registered.error();
  }
  auto current = client.commit_state(state, deployment.generation,
                                     CommitId::from_value(deployment.ids.take()));
  if (!current) {
    return current.error();
  }
  ReplicaRegistration registration;
  registration.state_id = state;
  registration.state_generation = deployment.generation;
  registration.location.cluster_id = deployment.source;
  auto replica = client.register_replica(registration);
  if (!replica) {
    return replica.error();
  }
  TransferCompletion completion;
  completion.replica_id = replica.value().replica_id;
  completion.measured_digest = digest;
  auto completed = client.record_transfer_completion(completion);
  if (!completed) {
    return completed.error();
  }
  ReplicaVerification verification;
  verification.replica_id = replica.value().replica_id;
  verification.integrity_verified = true;
  verification.measured_digest = digest;
  auto verified = client.verify_replica(verification);
  if (!verified) {
    return verified.error();
  }
  ReplicaCommit commit;
  commit.replica_id = replica.value().replica_id;
  commit.commit_id = CommitId::from_value(deployment.ids.take());
  auto committed = client.commit_replica(commit);
  if (!committed) {
    return committed.error();
  }
  return replica.value().replica_id;
}

/// The state in which an operation answers a controller that awaits it.
std::string awaited_state(const Coordinator& coordinator, OperationId operation) {
  Client waiting = connect_client(coordinator);
  if (waiting == nullptr) {
    return "not connected";
  }
  auto record = waiting->await_operation(operation);
  return record ? to_string(record.value().state) : record.error().to_string();
}

/// Accepts one agent on "listener" the way a coordinator does and answers its
/// HELLO. The agent that connects has to be started on another thread.
std::unique_ptr<TcpConnection> accept_agent(TcpListener& listener) {
  auto accepted = listener.accept();
  if (!accepted || !accepted.value()->receive_frame(kMaxFramePayloadBytes)) {
    return nullptr;
  }
  HelloAckPayload ack;
  ack.accepted = 1;
  ack.incarnation = ClusterIncarnationId::from_value(1);
  ack.coordinator_epoch = CoordinatorEpoch::from_value(1);
  ByteWriter writer;
  encode(writer, ack);
  Frame reply;
  reply.header.message_type = MessageType::HELLO_ACK;
  reply.payload = writer.data();
  if (!accepted.value()->send_frame(reply)) {
    return nullptr;
  }
  return std::move(accepted.value());
}

}  // namespace

CCSF_CASE(coordinator, a_coordinator_without_its_port_leaves_the_state_alone) {
  CoordinatorConfig config = coordinator_config(80);
  config.persistence_directory = fresh_directory("coordinator-port");
  CoordinatorEpoch epoch;
  {
    auto first = Coordinator::start(config);
    ctx.check(first.has_value(), "the coordinator starts");
    epoch = first.value()->epoch();
  }
  auto occupant = Coordinator::start(coordinator_config(81));
  ctx.check(occupant.has_value(), "another coordinator takes a port");
  config.port = occupant.value()->port();
  ctx.check(!Coordinator::start(config).has_value(),
            "a coordinator cannot share the port of one that is running");
  config.port = 0;
  auto next = Coordinator::start(config);
  ctx.check(next.has_value(), "on a free port it starts");
  ctx.check(next.value()->epoch() == epoch.next(),
            "the failed start did not advance the epoch of the durable state");
}

CCSF_CASE(coordinator, a_controller_reports_transfer_progress) {
  auto coordinator = Coordinator::start(coordinator_config(82));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool prepared = false;
  bool reported = false;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    Deployment deployment;
    prepared = control != nullptr && register_cluster(*control, deployment, deployment.source) &&
               seed_source_replica(*control, deployment);
    if (prepared) {
      ReplicaRegistration registration;
      registration.state_id = deployment.state;
      registration.state_generation = deployment.generation;
      registration.location.cluster_id = deployment.source;
      auto registered = control->register_replica(registration);
      if (registered) {
        TransferProgress progress;
        progress.replica_id = registered.value().replica_id;
        progress.bytes_transferred = 512;
        auto recorded = control->record_transfer_progress(progress);
        reported = recorded.has_value() &&
                   recorded.value().lifecycle == ReplicaLifecycle::TRANSFERRING;
      }
    }
    control.reset();
  }
  ctx.check(prepared, "a state is prepared");
  ctx.check(reported, "the progress request of the control plane is served");
}

CCSF_CASE(coordinator, a_request_with_trailing_bytes_changes_nothing) {
  auto coordinator = Coordinator::start(coordinator_config(83));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool registered = false;
  bool refused = false;
  bool staged = false;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    StateGenerationSpec spec;
    spec.state_id = StateId::from_value(5);
    spec.generation = StateGeneration::from_value(1);
    spec.content_digest = digest_of("payload");
    registered = control != nullptr && control->register_state(spec).has_value();
    if (registered) {
      ByteWriter writer;
      writer.u64(5);
      writer.u64(1);
      writer.u64(77);
      writer.u8(0);
      refused = !control->call(ControlOperation::COMMIT_STATE, writer.data()).has_value();
      auto state = control->query_state(spec.state_id, spec.generation);
      staged = state.has_value() &&
               state.value().lifecycle == StateGenerationLifecycle::STAGED;
    }
    control.reset();
  }
  ctx.check(registered, "a state is registered");
  ctx.check(refused, "a commit request with bytes behind its arguments is refused");
  ctx.check(staged, "and commits nothing");
}

CCSF_CASE(coordinator, every_registered_cluster_can_be_listed) {
  auto coordinator = Coordinator::start(coordinator_config(84));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  for (std::uint64_t cluster = 1; cluster <= 1100U; ++cluster) {
    ClusterRegistration registration;
    registration.cluster_id = ClusterId::from_value(cluster);
    ctx.check(coordinator.value()->fabric().register_cluster(registration).has_value(),
              "a cluster registers");
  }
  std::size_t listed = 0;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    if (control != nullptr) {
      auto clusters = control->list_clusters();
      listed = clusters ? clusters.value().size() : 0U;
    }
    control.reset();
  }
  ctx.equal(listed, std::size_t{1100}, "a controller receives the whole list");
}

CCSF_CASE(coordinator, an_operation_whose_destination_is_lost_answers_its_controller) {
  auto coordinator = Coordinator::start(coordinator_config(85));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  std::string state = "not awaited";
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    Deployment deployment;
    if (control != nullptr && register_cluster(*control, deployment, deployment.source) &&
        register_cluster(*control, deployment, deployment.destination) &&
        seed_source_replica(*control, deployment)) {
      auto authorization =
          coordinator.value()->fabric().authorize_replication(replicate_to_destination(deployment));
      auto cluster = coordinator.value()->fabric().query_cluster(deployment.destination);
      if (authorization && cluster) {
        std::thread losing([&control, &deployment, &cluster]() {
          std::this_thread::sleep_for(std::chrono::milliseconds(200));
          (void)control->mark_cluster_unreachable(deployment.destination,
                                                  cluster.value().incarnation, "lost");
        });
        state = awaited_state(*coordinator.value(), authorization.value().operation_id);
        losing.join();
      }
    }
    control.reset();
  }
  ctx.equal(state, std::string("FAILED"),
            "a controller that awaits a transfer into a lost cluster is told that it failed");
}

CCSF_CASE(coordinator, an_agent_keeps_the_evidence_it_registered_with) {
  auto coordinator = Coordinator::start(coordinator_config(86));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool started = false;
  ClusterRecord record;
  std::uint64_t first_boot = 0;
  std::uint64_t second_boot = 0;
  {
    Served served(*coordinator.value());
    Deployment deployment;
    {
      ServedAgent agent(*coordinator.value(), deployment, deployment.source);
      started = agent.started();
      if (started) {
        record = coordinator.value()->fabric().query_cluster(deployment.source).value();
        first_boot = agent.agent().worker_boot_id().value();
      }
    }
    ServedAgent restarted(*coordinator.value(), deployment, deployment.source);
    if (restarted.started()) {
      second_boot = restarted.agent().worker_boot_id().value();
    }
  }
  ctx.check(started, "the agent starts");
  ctx.check(record.capabilities.has_storage_class("nvme") && record.capabilities.encryption_at_rest,
            "the storage classes and the encryption it registered are still known after its first "
            "evidence report");
  ctx.check(second_boot != 0U && first_boot != second_boot,
            "an agent that is started again has another worker boot identity");
}

CCSF_CASE(coordinator, transfers_authorized_together_all_complete) {
  auto coordinator = Coordinator::start(coordinator_config(87));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  std::vector<std::string> states;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    Deployment deployment;
    ServedAgent source(*coordinator.value(), deployment, deployment.source);
    ServedAgent destination(*coordinator.value(), deployment, deployment.destination);
    if (control != nullptr && source.started() && destination.started()) {
      const std::vector<std::byte> bytes = pattern_bytes(1U << 20U);
      std::vector<ReplicationRequest> requests;
      for (std::uint64_t index = 0; index < 4U; ++index) {
        const StateId state = StateId::from_value(400U + index);
        auto replica = seed_bytes(*control, deployment, state, bytes.size(), sha256(bytes));
        if (replica && host_bytes(source.agent().data_port(), replica.value(), bytes)) {
          ReplicationRequest request;
          request.state_id = state;
          request.state_generation = deployment.generation;
          request.destination_cluster = deployment.destination;
          requests.push_back(request);
        }
      }
      std::vector<OperationId> operations;
      for (const ReplicationRequest& request : requests) {
        auto authorization = control->authorize_replication(request);
        if (authorization) {
          operations.push_back(authorization.value().operation_id);
        }
      }
      for (const OperationId operation : operations) {
        states.push_back(awaited_state(*coordinator.value(), operation));
      }
    }
    control.reset();
  }
  ctx.equal(states, std::vector<std::string>(4, "PREPARED"),
            "an agent moves every transfer it was given, also those that arrived while it waited "
            "for an acknowledgement");
}

CCSF_CASE(coordinator, a_transfer_sent_before_an_acknowledgement_is_not_lost) {
  const SocketRuntime sockets;
  auto listener = TcpListener::bind("127.0.0.1", 0);
  auto silent = TcpListener::bind("127.0.0.1", 0);
  ctx.check(listener.has_value() && silent.has_value(), "the coordinator of this case listens");
  Deployment deployment;
  std::unique_ptr<ClusterAgent> agent;
  std::thread starting([&agent, &deployment, &listener]() {
    ClusterAgentConfig config;
    config.coordinator_port = listener.value()->port();
    config.cluster_id = deployment.destination;
    auto started = ClusterAgent::start(config);
    if (started) {
      agent = std::move(started.value());
      (void)agent->serve();
    }
  });
  MessageType answer = MessageType::INVALID;
  {
    auto connection = accept_agent(*listener.value());
    if (connection != nullptr && connection->receive_frame(kMaxFramePayloadBytes)) {
      // The evidence of the agent has arrived. Its first transfer goes out before
      // the acknowledgement, as it does when a controller is quick.
      TransferIntentPayload intent;
      intent.operation_id = OperationId::from_value(1);
      intent.source_host = "127.0.0.1";
      intent.source_data_port = silent.value()->port();
      ByteWriter intent_writer;
      encode(intent_writer, intent);
      Frame intent_frame;
      intent_frame.header.message_type = MessageType::TRANSFER_INTENT;
      intent_frame.payload = intent_writer.data();
      SimplePayload accepted;
      accepted.ok = 1;
      ByteWriter ack_writer;
      encode(ack_writer, accepted);
      Frame ack_frame;
      ack_frame.header.message_type = MessageType::EVIDENCE_ACK;
      ack_frame.payload = ack_writer.data();
      if (connection->send_frame(intent_frame) && connection->send_frame(ack_frame)) {
        auto reply = connection->receive_frame(kMaxFramePayloadBytes);
        answer = reply ? reply.value().header.message_type : MessageType::INVALID;
      }
    }
    // Closing the listeners and the connection ends the agent, whichever of them
    // it is waiting for.
    silent.value()->close();
  }
  starting.join();
  ctx.check(answer == MessageType::TRANSFER_INTENT_ACK,
            "the agent takes up the transfer it was sent while it waited for an acknowledgement");
}

CCSF_CASE(coordinator, an_agent_that_is_refused_is_told_why) {
  auto coordinator = Coordinator::start(coordinator_config(92));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  std::string reason;
  {
    Served served(*coordinator.value());
    ClusterAgentConfig config;
    config.coordinator_port = coordinator.value()->port();
    config.cluster_id = ClusterId::from_value(1);
    config.capacity.utilization_per_mille = 5000;
    auto started = ClusterAgent::start(config);
    reason = started ? "accepted" : started.error().to_string();
  }
  ctx.check(reason.find("utilization") != std::string::npos,
            "the refusal names what was wrong with the registration, not a closed connection: " +
                reason);
}

CCSF_CASE(coordinator, a_stop_ends_a_pull_from_a_silent_source) {
  auto coordinator = Coordinator::start(coordinator_config(88));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool pulling = false;
  bool stopped = false;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    Deployment deployment;
    auto silent = TcpListener::bind("127.0.0.1", 0);
    ServedAgent destination(*coordinator.value(), deployment, deployment.destination);
    if (control != nullptr && silent && destination.started()) {
      auto source = register_agent(*coordinator.value(), deployment, deployment.source,
                                   silent.value()->port());
      if (source != nullptr && seed_source_replica(*control, deployment) &&
          control->authorize_replication(replicate_to_destination(deployment))) {
        auto connection = silent.value()->accept();
        pulling = connection.has_value() &&
                  connection.value()->receive_frame(kMaxFramePayloadBytes).has_value();
        // The source stays connected and silent until the agent has stopped.
        destination.stop();
        stopped = true;
      }
    }
    control.reset();
  }
  ctx.check(pulling, "the destination asks a source that never answers");
  ctx.check(stopped, "a stop does not wait for that answer");
}

CCSF_CASE(coordinator, a_state_above_the_payload_bound_is_not_authorized) {
  auto coordinator = Coordinator::start(coordinator_config(89));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool prepared = false;
  bool refused = false;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    Deployment deployment;
    auto source = register_agent(*coordinator.value(), deployment, deployment.source);
    auto destination = register_agent(*coordinator.value(), deployment, deployment.destination);
    prepared = control != nullptr && source != nullptr && destination != nullptr &&
               seed_bytes(*control, deployment, deployment.state, kMaxFramePayloadBytes + 1U,
                          digest_of("large"))
                   .has_value();
    if (prepared) {
      refused = !control->authorize_replication(replicate_to_destination(deployment)).has_value();
    }
    control.reset();
  }
  ctx.check(prepared, "a state above the bound of the reference transfer is governed");
  ctx.check(refused, "its transfer is refused");
  ctx.check(coordinator.value()->status().counters.active_operations == 0U,
            "and leaves no operation behind");
}

CCSF_CASE(coordinator, a_report_of_an_older_epoch_is_refused) {
  auto coordinator = Coordinator::start(coordinator_config(90));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool delivered = false;
  bool answered = false;
  SimplePayload ack;
  {
    Served served(*coordinator.value());
    Client control = connect_client(*coordinator.value());
    Deployment deployment;
    auto source = register_agent(*coordinator.value(), deployment, deployment.source);
    auto destination = register_agent(*coordinator.value(), deployment, deployment.destination);
    if (control != nullptr && source != nullptr && destination != nullptr &&
        seed_source_replica(*control, deployment)) {
      auto authorization = control->authorize_replication(replicate_to_destination(deployment));
      delivered = authorization.has_value() &&
                  destination->receive_frame(kMaxFramePayloadBytes).has_value();
      if (delivered) {
        const CoordinatorEpoch minted_under = coordinator.value()->epoch();
        (void)coordinator.value()->fabric().advance_epoch();
        TransferReportPayload report;
        report.replica_id = authorization.value().destination_replica;
        report.bytes_transferred = 1;
        ByteWriter writer;
        encode(writer, report);
        Frame frame;
        frame.header.message_type = MessageType::TRANSFER_PROGRESS;
        frame.header.coordinator_epoch = minted_under;
        frame.payload = writer.data();
        if (destination->send_frame(frame)) {
          auto reply = destination->receive_frame(kMaxFramePayloadBytes);
          if (reply) {
            ByteReader reader(reply.value().payload_span());
            answered = decode(reader, &ack);
          }
        }
      }
    }
    control.reset();
  }
  ctx.check(delivered, "a transfer is in flight");
  ctx.check(answered, "the report is answered");
  ctx.check(ack.ok == 0U && ack.code == ErrorCode::STALE_EPOCH,
            "a report minted under the epoch before is refused as STALE_EPOCH");
}

CCSF_CASE(coordinator, long_details_do_not_make_a_message_undecodable) {
  TransferReportPayload report;
  report.failed = 1;
  report.detail = std::string(3000, 'x');
  ByteWriter writer;
  encode(writer, report);
  ByteReader reader(writer.data());
  TransferReportPayload received;
  ctx.check(decode(reader, &received) && received.failed == 1U && !received.detail.empty(),
            "a failure report with a long explanation still arrives");
}

CCSF_CASE(coordinator, the_data_plane_serves_empty_and_partial_requests) {
  auto coordinator = Coordinator::start(coordinator_config(91));
  ctx.check(coordinator.has_value(), "the coordinator starts");
  bool started = false;
  bool hosted = false;
  bool empty_known = false;
  std::size_t partial = 0;
  {
    Served served(*coordinator.value());
    Deployment deployment;
    ServedAgent agent(*coordinator.value(), deployment, deployment.source);
    started = agent.started();
    if (started) {
      const std::uint16_t port = agent.agent().data_port();
      hosted = host_bytes(port, ReplicaId::from_value(1), {}) &&
               host_bytes(port, ReplicaId::from_value(2), pattern_bytes(100));
      const auto request = [port](std::uint64_t replica, std::uint64_t offset,
                                  std::uint64_t length) {
        DataChunkPayload chunk;
        auto connection = TcpConnection::connect("127.0.0.1", port);
        DataRequestPayload wanted;
        wanted.replica_id = ReplicaId::from_value(replica);
        wanted.offset = offset;
        wanted.length = length;
        ByteWriter writer;
        encode(writer, wanted);
        Frame frame;
        frame.header.message_type = MessageType::DATA_REQUEST;
        frame.payload = writer.data();
        if (connection && connection.value()->send_frame(frame)) {
          auto reply = connection.value()->receive_frame(kMaxFramePayloadBytes);
          if (reply) {
            ByteReader reader(reply.value().payload_span());
            (void)decode(reader, &chunk, kMaxFramePayloadBytes);
          }
        }
        return chunk;
      };
      if (hosted) {
        const DataChunkPayload empty = request(1, 0, 0);
        empty_known = empty.last == 1U && empty.bytes.empty() && empty.digest.valid();
        partial = request(2, 10, 20).bytes.size();
      }
    }
  }
  ctx.check(started && hosted, "the agent hosts two replicas");
  ctx.check(empty_known, "a hosted replica without bytes is told from one that is not hosted");
  ctx.equal(partial, std::size_t{20}, "a request for a part receives that part");
}

#if defined(_WIN32)
CCSF_CASE(coordinator, a_program_refuses_arguments_it_cannot_read) {
  ProcessOptions options;
  options.executable = CCSF_TEST_COORDINATOR_PATH;
  options.arguments = {"--port", "0x"};
  auto child = ChildProcess::spawn(options);
  ctx.check(child.has_value(), "the coordinator program is started");
  auto line = child.value()->wait_for_line(
      [](const std::string& text) { return text.find("READY") != std::string::npos; });
  ctx.check(!line.has_value(), "it does not serve on a port nobody named");
  ctx.equal(child.value()->wait().value_or(-1), 2, "and ends with the code for wrong arguments");
}

CCSF_CASE(coordinator, a_child_process_receives_its_environment) {
  ProcessOptions options;
  options.executable = "C:\\Windows\\System32\\cmd.exe";
  options.arguments = {"/d", "/c", "set", "CCSF_CHILD_VALUE"};
  options.environment = {"CCSF_CHILD_VALUE=given"};
  auto child = ChildProcess::spawn(options);
  ctx.check(child.has_value(), "the child starts");
  auto line = child.value()->wait_for_line(
      [](const std::string& text) { return text == "CCSF_CHILD_VALUE=given"; });
  ctx.check(line.has_value(), "the child sees the variable it was given");
  (void)child.value()->wait();
}
#endif
