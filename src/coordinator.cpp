#include "workload_fabric/coordinator.hpp"
#include <algorithm>
#include <utility>

namespace wf {

namespace {
Outcome explained(Explanation& why, const Workload& w, Outcome outcome, const char* detail) {
  why.outcome = outcome;
  why.from = why.to = w.state();
  why.workloadGeneration = w.generation();
  why.detail = detail;
  return outcome;
}
EngineResult refused(Outcome outcome, const char* detail) {
  EngineResult r;
  r.outcome = outcome;
  Explanation why;
  why.outcome = outcome;
  why.detail = detail;
  r.explanation = std::move(why);
  return r;
}
}  // namespace

WorkloadEngine::WorkloadEngine(StateStore* store) : store_(store) {
  if (!store_) return;
  for (const WorkloadId& id : store_->listIds()) {
    LoadResult stored = store_->load(id);
    if (!isAllow(stored.outcome) || !stored.workload) { unreadable_.insert(id); continue; }
    stored.workload->onCoordinatorRestart();
    for (const auto& e : stored.workload->episodes()) episodeCounter_ = std::max(episodeCounter_, e.id.toU64() + 1);
    workloads_.emplace(id, std::move(*stored.workload));
  }
}

bool WorkloadEngine::exists(const WorkloadId& id) const {
  std::lock_guard<std::mutex> g(mtx_);
  return workloads_.find(id) != workloads_.end();
}

Workload* WorkloadEngine::get(const WorkloadId& id) {
  auto it = workloads_.find(id);
  return it == workloads_.end() ? nullptr : &it->second;
}
Workload const* WorkloadEngine::get(const WorkloadId& id) const {
  auto it = workloads_.find(id);
  return it == workloads_.end() ? nullptr : &it->second;
}

// Runs one operation on a workload. With a store, the operation runs on a copy
// that becomes current only when it is saved, so nothing is reported as allowed
// that a coordinator restart would forget.
template <class Operation>
EngineResult WorkloadEngine::mutate(const WorkloadId& id, Operation&& operation) {
  std::lock_guard<std::mutex> g(mtx_);
  if (unreadable_.count(id)) return refused(Outcome::REJECT_UNKNOWN, "the stored record cannot be read");
  Workload* w = get(id);
  if (!w) return refused(Outcome::REJECT_WORKLOAD_NOT_FOUND, "no such workload");
  EngineResult r;
  Explanation why;
  if (!store_) {
    r.outcome = operation(*w, why, r);
  } else {
    Workload changed = *w;
    r.outcome = operation(changed, why, r);
    if (isAllow(r.outcome) && !isAllow(store_->save(changed))) {
      r = refused(Outcome::REJECT_UNKNOWN, "the change could not be saved");
      r.workloadGeneration = w->generation();
      return r;
    }
    *w = std::move(changed);
  }
  r.workloadGeneration = w->generation();
  r.explanation = std::move(why);
  return r;
}

EngineResult WorkloadEngine::create(const WorkloadId& id, const std::string& name, const std::string& intent, const Policy& policy) {
  std::lock_guard<std::mutex> g(mtx_);
  if (!id.valid()) return refused(Outcome::REJECT_UNKNOWN, "a workload needs an identity");
  if (!policyValid(policy)) return refused(Outcome::REJECT_UNKNOWN, "invalid policy");
  if (unreadable_.count(id)) return refused(Outcome::REJECT_UNKNOWN, "the stored record cannot be read");
  if (workloads_.find(id) != workloads_.end()) return refused(Outcome::REJECT_DUPLICATE_WORKLOAD, "workload exists");
  if (store_) {
    const Outcome stored = store_->load(id).outcome;
    if (isAllow(stored)) return refused(Outcome::REJECT_DUPLICATE_WORKLOAD, "workload exists in the store");
    if (stored != Outcome::REJECT_WORKLOAD_NOT_FOUND) return refused(Outcome::REJECT_UNKNOWN, "the stored record cannot be read");
  }
  Workload w = Workload::create(id, name, intent);
  Policy first = policy;
  if (!first.generation.valid()) first.generation = PolicyGeneration::fromU64(1);
  w.setPolicyForTest(first);
  if (store_ && !isAllow(store_->save(w))) return refused(Outcome::REJECT_UNKNOWN, "the workload could not be saved");
  EngineResult r;
  r.outcome = Outcome::ALLOW;
  r.workloadGeneration = w.generation();
  workloads_.emplace(id, std::move(w));
  return r;
}

EngineResult WorkloadEngine::validate(const WorkloadId& id) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.transition(WorkloadState::VALIDATING, w.generation(), "validate", &why); });
}

EngineResult WorkloadEngine::setPolicy(const WorkloadId& id, const Policy& policy) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) {
    if (isTerminal(w.state())) return explained(why, w, Outcome::REJECT_TERMINAL, "terminal workload");
    if (!policyValid(policy)) return explained(why, w, Outcome::REJECT_UNKNOWN, "invalid policy");
    if (policy.generation != w.policy().generation) return explained(why, w, Outcome::REVALIDATION_REQUIRED, "policy was edited from another generation");
    Policy edited = policy;
    edited.generation = next(policy.generation);
    w.setPolicyForTest(edited);
    return explained(why, w, Outcome::ALLOW, "policy set");
  });
}

EngineResult WorkloadEngine::addDependency(const WorkloadId& id, const DependencyDef& def) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) {
    if (isTerminal(w.state())) return explained(why, w, Outcome::REJECT_TERMINAL, "terminal workload");
    if (def.dependsOn == id) return explained(why, w, Outcome::REJECT_UNKNOWN_DEPENDENCY, "a workload cannot depend on itself");
    return explained(why, w, w.dependencies().define(def), "dependency");
  });
}

EngineResult WorkloadEngine::setDependencyStatus(const WorkloadId& id, std::size_t index, DependencyStatus status, DependencyGeneration observed) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) {
    if (isTerminal(w.state())) return explained(why, w, Outcome::REJECT_TERMINAL, "terminal workload");
    return explained(why, w, w.dependencies().setStatus(index, status, observed), "dependency status");
  });
}

EngineResult WorkloadEngine::addResourceRequirement(const WorkloadId& id, const ResourceRequirement& req) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) {
    if (isTerminal(w.state())) return explained(why, w, Outcome::REJECT_TERMINAL, "terminal workload");
    return explained(why, w, w.contract().add(req), "resource requirement");
  });
}

EngineResult WorkloadEngine::applyGrant(const WorkloadId& id, const ResourceGrant& grant) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) {
    if (isTerminal(w.state())) return explained(why, w, Outcome::REJECT_TERMINAL, "terminal workload");
    return explained(why, w, w.contract().applyGrant(grant), "resource grant");
  });
}

EngineResult WorkloadEngine::settle(const WorkloadId& id) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.settle(w.generation(), &why); });
}

EngineResult WorkloadEngine::setTotalUnits(const WorkloadId& id, std::uint64_t total) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) {
    if (isTerminal(w.state())) return explained(why, w, Outcome::REJECT_TERMINAL, "terminal workload");
    if (total < w.progress().completed) return explained(why, w, Outcome::REJECT_PROGRESS_REGRESSION, "total below the completed units");
    w.progress().totalKind = TotalKind::KNOWN;
    w.progress().total = total;
    return explained(why, w, Outcome::ALLOW, "total units");
  });
}

EngineResult WorkloadEngine::startEpisode(const WorkloadId& id, const OwnerId& owner, const OwnerGeneration& ownerGen) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult& r) {
    ExecutionEpisodeId ep(episodeCounter_++);
    const Outcome outcome = w.startEpisode(ep, owner, ownerGen, true, &why);
    if (isAllow(outcome)) r.episodeId = ep;
    return outcome;
  });
}

EngineResult WorkloadEngine::admitDispatch(const WorkloadId& id, const ExecutionEpisodeId& episode, const WorkerId& worker, const WorkerBootId& boot) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.admitDispatch(episode, worker, boot, &why); });
}

EngineResult WorkloadEngine::progress(const WorkloadId& id, const ExecutionEpisodeId& episode, const ExecutionEpisodeGeneration& epGen, std::uint64_t delta, bool durable) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.reportProgress(episode, epGen, delta, durable, &why); });
}

EngineResult WorkloadEngine::episodeCompleted(const WorkloadId& id, const ExecutionEpisodeId& episode) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.markEpisodeCompleted(episode, &why); });
}

EngineResult WorkloadEngine::episodeFailed(const WorkloadId& id, const ExecutionEpisodeId& episode) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.markEpisodeFailed(episode, &why); });
}

EngineResult WorkloadEngine::commitCompletion(const WorkloadId& id, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.commitCompletion(expecting, &why); });
}

EngineResult WorkloadEngine::finalize(const WorkloadId& id, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.finalize(expecting, &why); });
}

EngineResult WorkloadEngine::onWorkerLost(const WorkloadId& id, const WorkerId& worker, const WorkerBootId& boot, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.onWorkerLost(worker, boot, expecting, &why); });
}

EngineResult WorkloadEngine::planRestart(const WorkloadId& id, const std::string& reason, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.planRestart(expecting, reason, &why); });
}

EngineResult WorkloadEngine::requestSuspend(const WorkloadId& id, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.requestSuspend(expecting, &why); });
}

EngineResult WorkloadEngine::completeSuspend(const WorkloadId& id, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.completeSuspend(expecting, &why); });
}

EngineResult WorkloadEngine::requestResume(const WorkloadId& id, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.requestResume(expecting, &why); });
}

EngineResult WorkloadEngine::requestMigration(const WorkloadId& id, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.requestMigration(expecting, &why); });
}

EngineResult WorkloadEngine::commitMigration(const WorkloadId& id, const WorkloadGeneration& expecting, const WorkerId& targetWorker, const WorkerBootId& targetBoot) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) {
    return w.commitMigration(expecting, targetWorker, targetBoot, &why, ExecutionEpisodeId(episodeCounter_++));
  });
}

EngineResult WorkloadEngine::cancel(const WorkloadId& id, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.requestCancellationWorkloadScope(expecting, &why); });
}

EngineResult WorkloadEngine::completeCancellation(const WorkloadId& id, const WorkloadGeneration& expecting) {
  return mutate(id, [&](Workload& w, Explanation& why, EngineResult&) { return w.completeCancellation(expecting, &why); });
}

Workload WorkloadEngine::snapshot(const WorkloadId& id) const {
  std::lock_guard<std::mutex> g(mtx_);
  auto* w = const_cast<WorkloadEngine*>(this)->get(id);
  if (!w) return {};
  return *w;
}
std::vector<WorkloadId> WorkloadEngine::list() const {
  std::lock_guard<std::mutex> g(mtx_);
  std::vector<WorkloadId> out;
  for (auto& p : workloads_) out.push_back(p.first);
  return out;
}
std::optional<Workload> WorkloadEngine::find(const WorkloadId& id) const {
  std::lock_guard<std::mutex> g(mtx_);
  auto* w = const_cast<WorkloadEngine*>(this)->get(id);
  if (!w) return std::nullopt;
  return *w;
}

}  // namespace wf
