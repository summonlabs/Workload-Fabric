#include "workload_fabric/reference.hpp"

namespace wf {

// ---- ReferenceExecutionFabric ---------------------------------------------
Outcome ReferenceExecutionFabric::requestExecution(const ExecutionEpisodeId& episode, const std::string& intent) {
  std::lock_guard<std::mutex> g(mtx_);
  // A new attempt supersedes the former one; every attempt has its own handle.
  Entry& e = entries_[episode];
  e.handle.worker = WorkerId::fromU64(1);
  e.handle.boot = WorkerBootId::fromU64(++boots_);
  e.handle.attemptGeneration++;
  e.handle.intent = intent;
  e.state = ExecutionState::DISPATCHED;
  e.completed = false;
  return Outcome::ALLOW;
}

ReferenceExecutionFabric::Entry* ReferenceExecutionFabric::current(const ExecutionHandle& handle) {
  for (auto& [ep, entry] : entries_) {
    if (entry.handle.worker == handle.worker && entry.handle.boot == handle.boot && entry.handle.attemptGeneration == handle.attemptGeneration) return &entry;
  }
  return nullptr;
}

Outcome ReferenceExecutionFabric::change(const ExecutionHandle& handle, bool (*from)(ExecutionState), ExecutionState to) {
  std::lock_guard<std::mutex> g(mtx_);
  Entry* e = current(handle);
  if (!e) return Outcome::REJECT_EPISODE_INELIGIBLE;
  if (e->state == to) return Outcome::ALLOW;
  if (!from(e->state)) return Outcome::REJECT_INVALID_TRANSITION;
  e->state = to;
  return Outcome::ALLOW;
}

namespace {
bool running(ExecutionState s) { return s == ExecutionState::DISPATCHED || s == ExecutionState::RUNNING; }
bool paused(ExecutionState s) { return s == ExecutionState::SUSPENDED || s == ExecutionState::PREEMPTED; }
bool live(ExecutionState s) { return running(s) || paused(s); }
}  // namespace

Outcome ReferenceExecutionFabric::observeExecution(const ExecutionHandle& handle, ExecutionState& out) {
  std::lock_guard<std::mutex> g(mtx_);
  Entry* e = current(handle);
  if (!e) return Outcome::REJECT_EPISODE_INELIGIBLE;
  out = e->state;
  return Outcome::ALLOW;
}

Outcome ReferenceExecutionFabric::cancelExecution(const ExecutionHandle& handle) { return change(handle, live, ExecutionState::CANCELLED); }
Outcome ReferenceExecutionFabric::preemptExecution(const ExecutionHandle& handle) { return change(handle, running, ExecutionState::PREEMPTED); }
Outcome ReferenceExecutionFabric::resumeExecution(const ExecutionHandle& handle) { return change(handle, paused, ExecutionState::RUNNING); }

Outcome ReferenceExecutionFabric::observeCompletion(const ExecutionHandle& handle, bool& out_authoritative) {
  std::lock_guard<std::mutex> g(mtx_);
  out_authoritative = false;
  Entry* e = current(handle);
  if (!e) return Outcome::REJECT_EPISODE_INELIGIBLE;
  out_authoritative = e->completed;
  return Outcome::ALLOW;
}

std::optional<ExecutionHandle> ReferenceExecutionFabric::currentHandle(const ExecutionEpisodeId& episode) {
  std::lock_guard<std::mutex> g(mtx_);
  auto it = entries_.find(episode);
  if (it == entries_.end()) return std::nullopt;
  return it->second.handle;
}

void ReferenceExecutionFabric::reportCompletionForTest(const ExecutionEpisodeId& episode, std::uint64_t attemptGen) {
  std::lock_guard<std::mutex> g(mtx_);
  auto it = entries_.find(episode);
  // Only the live current attempt completes its episode.
  if (it == entries_.end() || it->second.handle.attemptGeneration != attemptGen || !live(it->second.state)) return;
  it->second.completed = true;
  it->second.state = ExecutionState::COMPLETED;
}

// ---- ReferenceBroker -------------------------------------------------------
std::optional<ResourceGrant> ReferenceBroker::requestGrant(const ResourceContract& contract) {
  ResourceGrant g;
  g.contractId = contract.id();
  g.contractGeneration = contract.generation();
  g.status = GrantStatus::GRANTED;
  g.released = false;
  // Mirror every required numeric dimension as a bound binding.
  for (const auto& r : contract.requirements()) {
    if (r.level != NeedLevel::REQUIRED) continue;
    // A dimension described by its spec is granted as that spec.
    if (!r.spec.empty()) g.bindings.push_back({r.kind, r.minValue > 0 ? r.minValue : 1.0, r.spec});
    else if (r.minValue > 0) g.bindings.push_back({r.kind, r.minValue, "ref"});
  }
  return g;
}
Outcome ReferenceBroker::bindGrant(WorkloadId workload, ResourceGrant grant) {
  std::lock_guard<std::mutex> g(mtx_);
  if (grant.released || (grant.status != GrantStatus::GRANTED && grant.status != GrantStatus::BOUND)) return Outcome::REJECT_STALE_RESOURCE_CONTRACT;
  auto it = bound_.find(workload);
  if (it != bound_.end() && !it->second.released && grant.contractGeneration < it->second.contractGeneration) return Outcome::REJECT_STALE_RESOURCE_CONTRACT;
  grant.status = GrantStatus::BOUND;
  bound_[workload] = std::move(grant);
  return Outcome::ALLOW;
}
Outcome ReferenceBroker::releaseGrant(WorkloadId workload, ResourceGrant grant) {
  std::lock_guard<std::mutex> g(mtx_);
  auto it = bound_.find(workload);
  if (it == bound_.end()) return Outcome::REJECT_RESOURCE_DOUBLE_RELEASE;
  if (it->second.released) return Outcome::REJECT_RESOURCE_DOUBLE_RELEASE;
  // A release names the grant that is held; an older one frees nothing.
  if (it->second.contractId != grant.contractId || it->second.contractGeneration != grant.contractGeneration) return Outcome::REJECT_STALE_RESOURCE_CONTRACT;
  it->second.released = true;
  it->second.status = GrantStatus::RELEASED;
  return Outcome::ALLOW;
}

// ---- ReferenceCheckpoint ---------------------------------------------------
std::optional<CheckpointRef> ReferenceCheckpoint::writeCheckpoint(const ExecutionEpisodeId& episode, const std::string& token) {
  (void)episode;
  std::lock_guard<std::mutex> g(mtx_);
  CheckpointRef ref = CheckpointRef::fromU64(next_.toU64() + 1);
  next_ = ref;
  store_[ref] = token;
  return ref;
}
std::optional<std::string> ReferenceCheckpoint::restoreCheckpoint(const ExecutionEpisodeId& target, CheckpointRef ref) {
  (void)target;
  std::lock_guard<std::mutex> g(mtx_);
  auto it = store_.find(ref);
  if (it == store_.end()) return std::nullopt;
  return it->second;
}
bool ReferenceCheckpoint::valid(CheckpointRef ref, CheckpointGeneration gen) {
  (void)gen;
  std::lock_guard<std::mutex> g(mtx_);
  return store_.find(ref) != store_.end();
}

}  // namespace wf
