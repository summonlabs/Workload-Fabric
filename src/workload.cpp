#include "workload_fabric/workload.hpp"
#include <algorithm>
#include <chrono>

namespace wf {

namespace {
std::uint64_t nowMs() {
  return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
}

// The states before any execution: nothing has to be turned down to cancel.
bool waiting(WorkloadState s) noexcept {
  return s == WorkloadState::CREATED || s == WorkloadState::VALIDATING || s == WorkloadState::BLOCKED ||
      s == WorkloadState::WAITING_FOR_DEPENDENCIES || s == WorkloadState::WAITING_FOR_RESOURCES || s == WorkloadState::READY;
}

// The states in which a dispatched episode still advances the workload.
bool executing(WorkloadState s) noexcept {
  return s == WorkloadState::RUNNING || s == WorkloadState::DEGRADED || s == WorkloadState::SUSPEND_REQUESTED ||
      s == WorkloadState::SUSPENDING || s == WorkloadState::PREEMPTION_REQUESTED || s == WorkloadState::MIGRATION_PENDING;
}
}  // namespace

Workload Workload::create(WorkloadId id, std::string name, std::string intent) {
  Workload w;
  w.id_ = id;
  w.name_ = std::move(name);
  w.intent_ = std::move(intent);
  w.generation_ = WorkloadGeneration::fromU64(1);
  w.revision_ = WorkloadRevision::fromU64(1);
  w.epoch_ = CoordinatorEpoch::fromU64(1);
  w.state_ = WorkloadState::CREATED;
  w.policy_.generation = PolicyGeneration::fromU64(1);
  return w;
}

void Workload::record(WorkloadState from, WorkloadState to, const std::string& reason, Outcome outcome) {
  TransitionRecord r;
  r.from = from; r.to = to;
  r.generation = generation_;
  r.timestampMs = nowMs();
  r.reason = reason;
  r.outcome = outcome;
  history_.push_back(std::move(r));
  if (isAllow(outcome)) revision_ = next(revision_);
}

Episode* Workload::currentEpisode() noexcept {
  for (auto& e : episodes_) { if (e.authoritative) return &e; }
  return episodes_.empty() ? nullptr : &episodes_.back();
}

Episode const* Workload::currentEpisode() const noexcept {
  for (auto& e : episodes_) { if (e.authoritative) return &e; }
  return episodes_.empty() ? nullptr : &episodes_.back();
}

Episode* Workload::findEpisode(ExecutionEpisodeId id) noexcept {
  for (auto e = episodes_.rbegin(); e != episodes_.rend(); ++e) { if (e->id == id) return &*e; }
  return nullptr;
}

bool Workload::olderThan(WorkloadState entered, std::uint32_t seconds) const noexcept {
  if (seconds == 0) return false;
  for (auto r = history_.rbegin(); r != history_.rend(); ++r) {
    if (r->to != entered || r->from == entered || !isAllow(r->outcome)) continue;
    const std::uint64_t now = nowMs();
    return r->timestampMs != 0 && now > r->timestampMs && now - r->timestampMs > std::uint64_t{seconds} * 1000;
  }
  return false;
}

bool Workload::leaseExpired() const noexcept {
  return state_ == WorkloadState::SUSPENDED && olderThan(WorkloadState::SUSPENDED, policy_.suspension.maxSuspendedSeconds);
}

Outcome Workload::answer(Outcome outcome, WorkloadState to, std::string detail, Explanation* explain) const {
  if (explain) {
    explain->outcome = outcome;
    explain->from = state_;
    explain->to = to;
    explain->workloadGeneration = generation_;
    explain->detail = std::move(detail);
  }
  return outcome;
}

Outcome Workload::stale(WorkloadGeneration expecting, Explanation* explain) const {
  return answer(Outcome::REJECT_STALE_WORKLOAD_GENERATION, state_, "stale generation " + std::to_string(expecting.toU64()) + " (current " + std::to_string(generation_.toU64()) + ")", explain);
}

Outcome Workload::terminal(Explanation* explain) const {
  return answer(Outcome::REJECT_TERMINAL, state_, "terminal state " + std::string(workloadStateName(state_)) + " cannot reopen", explain);
}

Outcome Workload::checkReady(WorkloadState to, Explanation* explain) const {
  const Explanation why = explainBlocked();
  return answer(why.outcome, to, why.detail, explain);
}

Outcome Workload::guardedTransition(WorkloadState to, WorkloadGeneration expecting, const std::string& reason, Explanation* explain) {
  // A refusal is recorded in the history and changes nothing else.
  auto refuse = [&](Outcome outcome, std::string detail) {
    answer(outcome, to, std::move(detail), explain);
    record(state_, to, reason, outcome);
    return outcome;
  };
  if (expecting != generation_) return refuse(Outcome::REJECT_STALE_WORKLOAD_GENERATION, "stale generation " + std::to_string(expecting.toU64()) + " (current " + std::to_string(generation_.toU64()) + ")");
  if (state_ == to) return answer(Outcome::ALLOW, to, "", explain);
  if (isTerminal(state_)) return refuse(Outcome::REJECT_TERMINAL, "terminal state " + std::string(workloadStateName(state_)) + " cannot reopen");
  if (!canTransition(state_, to)) return refuse(Outcome::REJECT_INVALID_TRANSITION, "no edge " + std::string(workloadStateName(state_)) + " -> " + std::string(workloadStateName(to)));
  // Zero-work completion gate: CREATED -> COMPLETED without any execution/proof
  // must reject unless the workload type explicitly allows zero-work completion.
  if (to == WorkloadState::COMPLETED && state_ == WorkloadState::CREATED && !policy_.completion.allowZeroWorkCompletion) {
    return refuse(Outcome::REJECT_COMPLETION_POLICY, "zero-work completion not allowed by policy");
  }
  // READY means that every precondition holds now, whichever state it is entered from.
  if (to == WorkloadState::READY) {
    const Explanation why = explainBlocked();
    if (!isAllow(why.outcome)) return refuse(why.outcome, why.detail);
  }
  // RUNNING needs an episode that a live worker executes.
  if (to == WorkloadState::RUNNING) {
    Episode* cur = currentEpisode();
    const bool resumed = cur && state_ == WorkloadState::SUSPENDED && cur->state == EpisodeState::SUSPENDED;
    if (!cur || cur->workerLost || (cur->state != EpisodeState::RUNNING && !resumed)) return refuse(Outcome::REJECT_EPISODE_INELIGIBLE, "no episode is running");
    if (resumed) cur->state = EpisodeState::RUNNING;
  }
  WorkloadState from = state_;
  state_ = to;
  record(from, to, reason, Outcome::ALLOW);
  answer(Outcome::ALLOW, to, reason, explain);
  if (explain) explain->from = from;
  return Outcome::ALLOW;
}

Outcome Workload::transition(WorkloadState to, WorkloadGeneration expecting, const std::string& reason, Explanation* explain) {
  if (expecting == generation_ && state_ != to && canTransition(state_, to)) {
    // The guarded operations own these edges: a restart is counted by
    // planRestart(), and completion is decided by the completion policy.
    const bool restart = to == WorkloadState::RESTART_PENDING ||
        (to == WorkloadState::READY && (state_ == WorkloadState::RECOVERING || state_ == WorkloadState::FAILED_RECOVERABLE));
    if (restart) {
      record(state_, to, reason, Outcome::REJECT_RESTART_LIMIT);
      return answer(Outcome::REJECT_RESTART_LIMIT, to, "a restart has to be planned with planRestart()", explain);
    }
    const bool completes = to == WorkloadState::COMPLETING || (to == WorkloadState::COMPLETED && state_ != WorkloadState::CREATED);
    if (completes && !completionCriteriaMet()) {
      record(state_, to, reason, Outcome::REJECT_COMPLETION_POLICY);
      return answer(Outcome::REJECT_COMPLETION_POLICY, to, "completion criteria not met", explain);
    }
  }
  return guardedTransition(to, expecting, reason, explain);
}

Outcome Workload::settle(WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (isTerminal(state_)) return terminal(explain);
  if (isCancelling(state_)) return answer(Outcome::REJECT_CANCELLED, state_, "workload is being cancelled", explain);
  // Settling belongs to the states before execution. It never ends an episode,
  // a suspension or a recovery.
  switch (state_) {
    case WorkloadState::CREATED:
    case WorkloadState::VALIDATING:
    case WorkloadState::BLOCKED:
    case WorkloadState::WAITING_FOR_DEPENDENCIES:
    case WorkloadState::WAITING_FOR_RESOURCES:
    case WorkloadState::READY:
    case WorkloadState::RESTART_PENDING:
      break;
    default:
      return answer(Outcome::REJECT_INVALID_TRANSITION, state_, "cannot settle from " + std::string(workloadStateName(state_)), explain);
  }
  WorkloadState target = WorkloadState::READY;
  if (!depsReady()) target = WorkloadState::WAITING_FOR_DEPENDENCIES;
  else if (!contractSatisfied()) target = WorkloadState::WAITING_FOR_RESOURCES;
  if (state_ == WorkloadState::RESTART_PENDING && target != WorkloadState::READY) return checkReady(target, explain);
  return guardedTransition(target, expecting, "settle", explain);
}

Outcome Workload::startEpisode(ExecutionEpisodeId id, OwnerId owner, OwnerGeneration ownerGen, bool advanceGeneration, Explanation* explain) {
  // Cancellation at workload scope must stop new episodes outright.
  if (cancelledFinal_ || isCancelling(state_)) return answer(Outcome::REJECT_CANCELLED, WorkloadState::STARTING, "workload cancelled; no new episodes", explain);
  if (isTerminal(state_)) return terminal(explain);
  if (!id.valid() || findEpisode(id)) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, WorkloadState::STARTING, "episode id " + std::to_string(id.toU64()) + " is invalid or already used", explain);
  const bool resumeEligible = state_ == WorkloadState::READY || state_ == WorkloadState::RESTART_PENDING ||
      state_ == WorkloadState::SUSPENDED || state_ == WorkloadState::PREEMPTED || state_ == WorkloadState::RECOVERING;
  if (!resumeEligible) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, WorkloadState::STARTING, "cannot start episode from " + std::string(workloadStateName(state_)), explain);
  // A new episode after a loss or a failure is a restart: planRestart() has to
  // have counted it against the restart policy.
  const Episode* cur = currentEpisode();
  const bool planned = cur && lastSourceEpisode_ == cur->id;
  if (state_ == WorkloadState::RECOVERING || (cur && !planned && (cur->state == EpisodeState::LOST || cur->state == EpisodeState::FAILED))) {
    return answer(Outcome::REJECT_RESTART_LIMIT, WorkloadState::STARTING, "a restart has to be planned with planRestart()", explain);
  }
  if (owner == owner_ && ownerGen < ownerGeneration_) return answer(Outcome::REJECT_STALE_EPOCH, WorkloadState::STARTING, "stale owner generation " + std::to_string(ownerGen.toU64()) + " (current " + std::to_string(ownerGeneration_.toU64()) + ")", explain);
  if (leaseExpired()) return answer(Outcome::REJECT_NOT_RESUMABLE, WorkloadState::STARTING, "suspension lease expired", explain);
  // Dependencies and the grant may have changed since the workload became READY.
  if (Outcome ready = checkReady(WorkloadState::STARTING, explain); !isAllow(ready)) return ready;
  // A non-READY resume (restart / resume / recover) must first become READY so the
  // transition table stays explicit; only then may an episode start.
  if (state_ != WorkloadState::READY) {
    Outcome pre = guardedTransition(WorkloadState::READY, generation_, "resume eligible", explain);
    if (!isAllow(pre)) return pre;
  }
  Outcome t = guardedTransition(WorkloadState::STARTING, generation_, "start episode", explain);
  if (!isAllow(t)) return t;
  if (planned && !policy_.restart.carryProgressForward) { progress_.completed = 0; progress_.checkpointed = 0; progress_.lastAuthoritativeGeneration++; }

  // The new episode takes over authoritative progress advancement.
  for (auto& e : episodes_) e.authoritative = false;
  Episode ep;
  ep.id = id;
  ep.generation = ExecutionEpisodeGeneration::fromU64(1);
  ep.state = EpisodeState::ADMITTED;
  ep.owner = owner;
  ep.ownerGeneration = ownerGen;
  ep.restartGeneration = restartGen_;
  ep.intent = intent_;
  ep.authoritative = true;
  ep.progress = progress_;  // carry forward known durable progress
  episodes_.push_back(std::move(ep));
  owner_ = owner;
  ownerGeneration_ = ownerGen;
  authorityUnconfirmed_ = false;

  if (advanceGeneration) generation_ = next(generation_);
  return Outcome::ALLOW;
}

Outcome Workload::admitDispatch(ExecutionEpisodeId episode, WorkerId worker, WorkerBootId boot, Explanation* explain) {
  Episode* ep = findEpisode(episode);
  if (!ep || !ep->authoritative) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "not the current episode", explain);
  if (isTerminal(state_)) return terminal(explain);
  if (cancelledFinal_ || isCancelling(state_)) return answer(Outcome::REJECT_CANCELLED, state_, "workload cancelled; no dispatch", explain);
  if (!worker.valid() || !boot.valid()) return answer(Outcome::REJECT_STALE_BOOT, state_, "dispatch names no worker incarnation", explain);
  // After a coordinator restart the recorded worker has to report again before
  // its episode goes on.
  if (authorityUnconfirmed_ && ep->state == EpisodeState::RUNNING) {
    if (ep->worker != worker || ep->boot != boot) return answer(Outcome::REJECT_STALE_BOOT, state_, "worker/boot mismatch for current episode", explain);
    authorityUnconfirmed_ = false;
    return answer(Outcome::ALLOW, state_, "episode confirmed after coordinator restart", explain);
  }
  if (ep->state != EpisodeState::ADMITTED && ep->state != EpisodeState::PREEMPTED) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "episode is " + std::string(episodeStateName(ep->state)), explain);
  if (state_ != WorkloadState::STARTING && state_ != WorkloadState::PREEMPTED) return answer(Outcome::REJECT_NOT_RUNNABLE, state_, "cannot dispatch from " + std::string(workloadStateName(state_)), explain);
  // The contract may have advanced since the episode was started.
  if (Outcome ready = checkReady(WorkloadState::RUNNING, explain); !isAllow(ready)) return ready;
  ep->worker = worker;
  ep->boot = boot;
  ep->state = EpisodeState::RUNNING;
  return guardedTransition(WorkloadState::RUNNING, generation_, "dispatch", explain);
}

Outcome Workload::reportProgress(ExecutionEpisodeId episode, ExecutionEpisodeGeneration episodeGen, uint64_t delta, bool durable, Explanation* explain) {
  Episode* ep = findEpisode(episode);
  if (!ep) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "unknown episode", explain);
  if (episodeGen != ep->generation) return answer(Outcome::REJECT_STALE_EPISODE, state_, "stale episode generation", explain);
  if (!ep->authoritative) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "episode not authoritative", explain);
  // An episode whose worker was declared lost stays the current episode until a
  // restart replaces it, but its incarnation no longer reports progress.
  if (ep->workerLost || ep->state == EpisodeState::LOST) return answer(Outcome::REJECT_STALE_BOOT, state_, "episode's worker was declared lost", explain);
  if (cancelledFinal_ || isCancelling(state_)) return answer(Outcome::REJECT_CANCELLED, state_, "workload cancelled", explain);
  if (isTerminal(state_)) return terminal(explain);
  if (authorityUnconfirmed_) return answer(Outcome::REVALIDATION_REQUIRED, state_, "episode not confirmed since the coordinator restart", explain);
  if (ep->state != EpisodeState::RUNNING || !executing(state_)) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "episode is " + std::string(episodeStateName(ep->state)) + " in " + std::string(workloadStateName(state_)), explain);
  // A double-count or over-commit past a KNOWN total is rejected, never trusted.
  if (progress_.totalKind == TotalKind::KNOWN && (progress_.completed > progress_.total || delta > progress_.total - progress_.completed)) return answer(Outcome::REJECT_PROGRESS_DOUBLE_COUNT, state_, "progress past the known total", explain);
  if (!progress_.advance(delta, durable)) return answer(Outcome::REJECT_UNKNOWN, state_, "progress overflows", explain);
  ep->progress.completed += delta;
  if (durable) ep->progress.checkpointed = ep->progress.completed;
  return answer(Outcome::ALLOW, state_, "progress", explain);
}

bool Workload::completionCriteriaMet() const noexcept {
  const Episode* cur = currentEpisode();
  // Units that exist only in a worker's memory do not complete a workload whose
  // policy asks for a durable result.
  const std::uint64_t done = policy_.completion.requireDurableArtifact ? progress_.checkpointed : progress_.completed;
  const bool worked = done > 0 || policy_.completion.allowZeroWorkCompletion;
  switch (policy_.completion.kind) {
    case CompletionKind::SINGLE_RESULT:
      return cur != nullptr && cur->completed;
    case CompletionKind::ALL_PHASES:
      return cur != nullptr && cur->completed && progress_.totalKind == TotalKind::KNOWN && done >= progress_.total;
    case CompletionKind::REQUIRED_UNITS:
      if (policy_.completion.requiredUnits > 0) return done >= policy_.completion.requiredUnits;
      return worked && progress_.totalKind == TotalKind::KNOWN && done >= progress_.total;
    case CompletionKind::EXPLICIT_FINALIZE:
      return false;  // only finalize() satisfies this policy
  }
  return false;
}

Outcome Workload::commitSuccess(WorkloadGeneration expecting, const std::string& reason, const std::string& result, Explanation* explain) {
  Outcome a = guardedTransition(WorkloadState::COMPLETING, expecting, reason, explain);
  if (!isAllow(a)) return a;
  if (Episode* cur = currentEpisode(); cur && !cur->workerLost) { cur->completed = true; cur->state = EpisodeState::COMPLETED; }
  // Complete the race: a legitimately satisfied completion wins and rejects the cancel.
  cancellationWasRejected_ = cancellationRequested_;
  cancellationRequested_ = false;
  completionGen_ = next(completionGen_);
  return guardedTransition(WorkloadState::COMPLETED, generation_, result, explain);
}

Outcome Workload::commitCompletion(WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (isTerminal(state_)) return terminal(explain);
  if (cancellationRequested_ && policy_.cancelRace == CancelRaceSemantics::CANCEL_FIRST) return answer(Outcome::REJECT_CANCELLED, WorkloadState::COMPLETING, "cancellation requested before completion; CANCEL_FIRST", explain);
  if (!completionCriteriaMet()) return answer(Outcome::REJECT_COMPLETION_POLICY, WorkloadState::COMPLETING, "completion criteria not met", explain);
  return commitSuccess(expecting, "completion criteria met", "workload completed", explain);
}

Outcome Workload::finalize(WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (policy_.completion.kind != CompletionKind::EXPLICIT_FINALIZE) return answer(Outcome::REJECT_COMPLETION_POLICY, WorkloadState::COMPLETING, "completion policy is not EXPLICIT_FINALIZE", explain);
  if (isTerminal(state_)) return terminal(explain);
  if (cancellationRequested_ && policy_.cancelRace == CancelRaceSemantics::CANCEL_FIRST) return answer(Outcome::REJECT_CANCELLED, WorkloadState::COMPLETING, "cancellation requested before completion; CANCEL_FIRST", explain);
  return commitSuccess(expecting, "explicit finalize", "finalized", explain);
}

Outcome Workload::cancelBeforeExecution(WorkloadGeneration expecting, Explanation* explain) {
  Outcome a = guardedTransition(WorkloadState::CANCELLED, expecting, "cancelled before execution", explain);
  if (isAllow(a)) { cancellationRequested_ = true; cancelledFinal_ = true; }
  return a;
}

Outcome Workload::requestCancellationWorkloadScope(WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (isTerminal(state_)) return terminal(explain);
  if (isCancelling(state_)) { cancellationRequested_ = true; return answer(Outcome::ALLOW, state_, "cancellation already requested", explain); }
  // Nothing executes yet: there is nothing to turn down.
  if (waiting(state_)) return cancelBeforeExecution(expecting, explain);
  Outcome a = guardedTransition(WorkloadState::CANCELLATION_REQUESTED, expecting, "cancellation requested", explain);
  if (isAllow(a)) cancellationRequested_ = true;
  return a;
}

Outcome Workload::completeCancellation(WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (state_ == WorkloadState::CANCELLED) { cancelledFinal_ = true; return answer(Outcome::ALLOW, state_, "already cancelled", explain); }
  if (isTerminal(state_)) return terminal(explain);
  if (waiting(state_)) return cancelBeforeExecution(expecting, explain);
  if (!isCancelling(state_)) {
    Outcome a = guardedTransition(WorkloadState::CANCELLATION_REQUESTED, expecting, "cancelling", explain);
    if (!isAllow(a)) return a;
  }
  if (state_ == WorkloadState::CANCELLATION_REQUESTED) {
    Outcome b = guardedTransition(WorkloadState::CANCELLING, generation_, "cancelling", explain);
    if (!isAllow(b)) return b;
  }
  cancelledFinal_ = true;
  cancellationRequested_ = true;
  if (Episode* cur = currentEpisode(); cur && cur->state != EpisodeState::COMPLETED && cur->state != EpisodeState::FAILED && cur->state != EpisodeState::LOST) {
    cur->cancelled = true;
    cur->state = EpisodeState::CANCELLED;
  }
  return guardedTransition(WorkloadState::CANCELLED, generation_, "cancelled", explain);
}

void Workload::dropVolatileProgress(Episode* ep) noexcept {
  if (progress_.completed <= progress_.checkpointed) return;
  progress_.completed = progress_.checkpointed;
  progress_.provenance = ProgressProvenance::RECONSTRUCTED;
  progress_.lastAuthoritativeGeneration++;
  if (ep && ep->progress.completed > progress_.completed) ep->progress.completed = progress_.completed;
}

Outcome Workload::onWorkerLost(WorkerId worker, WorkerBootId boot, WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (isTerminal(state_)) return terminal(explain);
  Episode* ep = currentEpisode();
  if (!ep) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "no episode", explain);
  // A fresh WorkerBootId must never regain authority: only the currently-recorded
  // boot is lost, and a stale boot report is rejected outright.
  if (!boot.valid() || ep->worker != worker || ep->boot != boot) return answer(Outcome::REJECT_STALE_BOOT, state_, "worker/boot mismatch for current episode", explain);
  // An episode that already ended or was suspended needs its worker no longer.
  if (ep->state != EpisodeState::RUNNING) return answer(Outcome::ALLOW, state_, "episode is " + std::string(episodeStateName(ep->state)), explain);
  ep->workerLost = true;
  ep->state = EpisodeState::LOST;
  // What the worker had not made durable is gone with it.
  dropVolatileProgress(ep);
  if (state_ == WorkloadState::RUNNING || state_ == WorkloadState::DEGRADED) return guardedTransition(WorkloadState::RECOVERING, expecting, "worker lost", explain);
  return answer(Outcome::ALLOW, state_, "worker lost", explain);
}

Outcome Workload::markEpisodeCompleted(ExecutionEpisodeId id, Explanation* explain) {
  Episode* e = findEpisode(id);
  if (!e) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "unknown episode", explain);
  // A lost worker's completion report does not count (see reportProgress).
  if (e->workerLost || e->state == EpisodeState::LOST) return answer(Outcome::REJECT_STALE_BOOT, state_, "episode's worker was declared lost", explain);
  if (!e->authoritative) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "episode not authoritative", explain);
  if (isTerminal(state_)) return terminal(explain);
  if (e->state == EpisodeState::COMPLETED) return answer(Outcome::ALLOW, state_, "episode already completed", explain);
  if (authorityUnconfirmed_) return answer(Outcome::REVALIDATION_REQUIRED, state_, "episode not confirmed since the coordinator restart", explain);
  if (e->state != EpisodeState::RUNNING) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "episode is " + std::string(episodeStateName(e->state)), explain);
  e->completed = true;
  e->state = EpisodeState::COMPLETED;
  return answer(Outcome::ALLOW, state_, "episode completed", explain);
}

Outcome Workload::markEpisodeFailed(ExecutionEpisodeId id, Explanation* explain) {
  Episode* e = findEpisode(id);
  if (!e || !e->authoritative) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "not the current episode", explain);
  if (isTerminal(state_)) return terminal(explain);
  if (e->state == EpisodeState::FAILED) return answer(Outcome::ALLOW, state_, "episode already failed", explain);
  if (e->state != EpisodeState::RUNNING && e->state != EpisodeState::ADMITTED) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, state_, "episode is " + std::string(episodeStateName(e->state)), explain);
  e->failed = true;
  e->state = EpisodeState::FAILED;
  dropVolatileProgress(e);
  // The workload failed with it, recoverably: planRestart() decides whether it goes on.
  if (canTransition(state_, WorkloadState::FAILED_RECOVERABLE)) return guardedTransition(WorkloadState::FAILED_RECOVERABLE, generation_, "episode failed", explain);
  return answer(Outcome::ALLOW, state_, "episode failed", explain);
}

ExecutionEpisodeId Workload::currentEpisodeId() const noexcept {
  if (auto* e = currentEpisode()) return e->id;
  return {};
}

Outcome Workload::planRestart(WorkloadGeneration expecting, const std::string& reason, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (isTerminal(state_)) return answer(Outcome::REJECT_TERMINAL, WorkloadState::RESTART_PENDING, "terminal workload cannot restart", explain);
  const RestartPolicy& rp = policy_.restart;
  // Whether the trigger class is allowed by the restart kind.
  bool classAllowed = false;
  const bool knownFailure = reason != "WORKER_LOSS" && reason != "INFRASTRUCTURE_LOSS" && reason != "AMBIGUOUS_EXECUTION";
  switch (rp.kind) {
    case RestartKind::ALWAYS_WITH_LIMIT: classAllowed = true; break;
    case RestartKind::ON_KNOWN_FAILURE: classAllowed = knownFailure; break;
    case RestartKind::ON_WORKER_LOSS: classAllowed = (reason == "WORKER_LOSS"); break;
    case RestartKind::ON_INFRASTRUCTURE_FAILURE: classAllowed = (reason == "INFRASTRUCTURE_LOSS" || reason == "WORKER_LOSS"); break;
    case RestartKind::ON_AMBIGUOUS_EXECUTION: classAllowed = (reason == "AMBIGUOUS_EXECUTION"); break;
    case RestartKind::NEVER: classAllowed = false; break;
    case RestartKind::MANUAL_ONLY: classAllowed = (reason == "MANUAL"); break;
  }
  if (!classAllowed || !restartAllowed(restartCount_, rp.maxRestarts)) {
    return answer(Outcome::REJECT_RESTART_LIMIT, WorkloadState::RESTART_PENDING, "restart not allowed (count=" + std::to_string(restartCount_) + " max=" + std::to_string(rp.maxRestarts) + " kind=" + std::string(restartKindName(rp.kind)) + ")", explain);
  }
  if (state_ == WorkloadState::RECOVERING && olderThan(WorkloadState::RECOVERING, rp.maxRecoverySeconds)) {
    return answer(Outcome::REJECT_RESTART_LIMIT, WorkloadState::RESTART_PENDING, "recovery took longer than " + std::to_string(rp.maxRecoverySeconds) + " s", explain);
  }
  // A refused restart consumes no slot: the transition decides first.
  Outcome a = guardedTransition(WorkloadState::RESTART_PENDING, expecting, "restart pending", explain);
  if (!isAllow(a)) return a;
  restartCount_++;
  restartGen_ = next(restartGen_);
  lastRestartReason_ = reason;
  if (Episode* e = currentEpisode()) lastSourceEpisode_ = e->id;
  return a;
}

Outcome Workload::requestSuspend(WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (!policy_.suspension.allowed) return answer(Outcome::REJECT_DEGRADED_POLICY, WorkloadState::SUSPEND_REQUESTED, "suspension not allowed by policy", explain);
  if (state_ == WorkloadState::SUSPEND_REQUESTED) return answer(Outcome::ALLOW, state_, "suspension already requested", explain);
  if (!isActivelyRunning(state_)) return answer(Outcome::REJECT_NOT_SUSPENDED, WorkloadState::SUSPEND_REQUESTED, "not in a suspendable state", explain);
  return guardedTransition(WorkloadState::SUSPEND_REQUESTED, expecting, "suspend requested", explain);
}

Outcome Workload::completeSuspend(WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (state_ == WorkloadState::SUSPENDED) return answer(Outcome::ALLOW, state_, "already suspended", explain);
  if (state_ != WorkloadState::SUSPEND_REQUESTED && state_ != WorkloadState::SUSPENDING) return answer(Outcome::REJECT_NOT_RESUMABLE, WorkloadState::SUSPENDED, "no suspension was requested", explain);
  // The worker is released now, and its volatile progress with it.
  if (policy_.suspension.requireDurableState && progress_.completed > progress_.checkpointed) return answer(Outcome::DEFER, WorkloadState::SUSPENDED, "progress is not durable yet", explain);
  if (state_ == WorkloadState::SUSPEND_REQUESTED) {
    Outcome a = guardedTransition(WorkloadState::SUSPENDING, expecting, "suspending", explain);
    if (!isAllow(a)) return a;
  }
  if (Episode* e = currentEpisode()) { dropVolatileProgress(e); if (!e->completed) e->state = EpisodeState::SUSPENDED; }
  return guardedTransition(WorkloadState::SUSPENDED, generation_, "suspended", explain);
}

Outcome Workload::requestResume(WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (state_ != WorkloadState::SUSPENDED && state_ != WorkloadState::PREEMPTED) return answer(Outcome::REJECT_NOT_SUSPENDED, WorkloadState::READY, "workload is not suspended or preempted", explain);
  if (leaseExpired()) return answer(Outcome::REJECT_NOT_RESUMABLE, WorkloadState::READY, "suspension lease expired", explain);
  return guardedTransition(WorkloadState::READY, expecting, "resume eligible", explain);
}

Outcome Workload::requestMigration(WorkloadGeneration expecting, Explanation* explain) {
  if (expecting != generation_) return stale(expecting, explain);
  if (policy_.migration.eligibility == MigrationEligibility::NONE) return answer(Outcome::REJECT_MIGRATION_INELIGIBLE, WorkloadState::MIGRATION_PENDING, "migration not eligible per policy", explain);
  if (state_ == WorkloadState::MIGRATION_PENDING) return answer(Outcome::ALLOW, state_, "migration already requested", explain);
  if (!isActivelyRunning(state_)) return answer(Outcome::REJECT_MIGRATION_INELIGIBLE, WorkloadState::MIGRATION_PENDING, "cannot migrate from " + std::string(workloadStateName(state_)), explain);
  Outcome a = guardedTransition(WorkloadState::MIGRATION_PENDING, expecting, "migration requested", explain);
  if (!isAllow(a)) return a;
  migrationId_ = MigrationId::fromU64(migrationId_.toU64() + 1);
  migrationGen_ = next(migrationGen_);
  return a;
}

Outcome Workload::commitMigration(WorkloadGeneration expecting, WorkerId targetWorker, WorkerBootId targetBoot, Explanation* explain, ExecutionEpisodeId targetEpisode) {
  if (expecting != generation_) return stale(expecting, explain);
  if (state_ != WorkloadState::MIGRATION_PENDING && state_ != WorkloadState::MIGRATING) return answer(Outcome::REJECT_MIGRATION_INELIGIBLE, WorkloadState::MIGRATING, "no migration was requested", explain);
  if (policy_.migration.eligibility != MigrationEligibility::CHECKPOINT_AND_RESUME) return answer(Outcome::REJECT_MIGRATION_INELIGIBLE, WorkloadState::MIGRATING, "eligibility=" + std::string(migrationEligibilityName(policy_.migration.eligibility)), explain);
  if (!targetWorker.valid() || !targetBoot.valid()) return answer(Outcome::REJECT_STALE_BOOT, WorkloadState::MIGRATING, "migration names no target incarnation", explain);
  if (targetEpisode.valid() && findEpisode(targetEpisode)) return answer(Outcome::REJECT_EPISODE_INELIGIBLE, WorkloadState::MIGRATING, "target episode id is already used", explain);
  if (!contractSatisfied()) return checkReady(WorkloadState::MIGRATING, explain);
  if (policy_.migration.requireCheckpoint && progress_.completed > progress_.checkpointed) {
    if (!policy_.migration.allowLossy) return answer(Outcome::DEFER, WorkloadState::MIGRATING, "progress is not checkpointed yet", explain);
    dropVolatileProgress(currentEpisode());
  }
  if (state_ == WorkloadState::MIGRATION_PENDING) {
    Outcome a = guardedTransition(WorkloadState::MIGRATING, expecting, "migrating", explain);
    if (!isAllow(a)) return a;
  }
  // Quiesce source: exactly one lineage may advance authoritative progress. The
  // source episode loses authority; a NEW target episode becomes authoritative.
  Episode target;
  std::uint64_t highest = 1999;
  for (auto& e : episodes_) { e.authoritative = false; highest = std::max(highest, e.id.toU64()); }
  target.id = targetEpisode.valid() ? targetEpisode : ExecutionEpisodeId::fromU64(highest + 1);
  target.generation = ExecutionEpisodeGeneration::fromU64(1);
  target.state = EpisodeState::RUNNING;
  target.worker = targetWorker;
  target.boot = targetBoot;
  target.owner = owner_;
  target.ownerGeneration = ownerGeneration_;
  target.restartGeneration = restartGen_;
  target.migrationId = migrationId_;
  target.migrationGeneration = migrationGen_;
  target.intent = intent_;
  target.authoritative = true;
  target.progress = progress_;  // carry durable progress
  episodes_.push_back(std::move(target));
  authorityUnconfirmed_ = false;
  generation_ = next(generation_);  // migration is an authoritative incarnation boundary
  return guardedTransition(WorkloadState::RUNNING, generation_, "migration committed", explain);
}

void Workload::onCoordinatorRestart() noexcept {
  epoch_ = next(epoch_);
  const Episode* cur = currentEpisode();
  authorityUnconfirmed_ = cur && cur->state == EpisodeState::RUNNING && !isTerminal(state_);
}

Explanation Workload::explainBlocked() const {
  Explanation e;
  if (!depsReady()) { e.outcome = Outcome::BLOCKED_DEPENDENCY; e.from = state_; if (auto i = deps_.firstUnmetRequired()) { e.detail = "required dependency[" + std::to_string(*i) + "] not satisfied"; } else { e.detail = "required dependencies not satisfied"; } }
  else if (!contractSatisfied()) { e.outcome = Outcome::BLOCKED_RESOURCE_CONTRACT; e.from = state_; if (auto r = contract_.firstUnsatisfiedRequired()) { e.detail = "unmet resource " + std::string(resourceKindName(r->kind)); } else { e.detail = "resource contract not satisfied"; } }
  else { e.outcome = Outcome::ALLOW; e.from = state_; e.detail = "not blocked"; }
  return e;
}

Explanation Workload::explainRestartAllowed() const {
  Explanation e; e.from = state_;
  if (isTerminal(state_)) { e.outcome = Outcome::REJECT_TERMINAL; e.detail = "terminal workload cannot restart"; }
  else if (policy_.restart.kind == RestartKind::NEVER) { e.outcome = Outcome::REJECT_RESTART_LIMIT; e.detail = "kind=NEVER"; }
  else if (!restartAllowed(restartCount_, policy_.restart.maxRestarts)) { e.outcome = Outcome::REJECT_RESTART_LIMIT; e.detail = "count=" + std::to_string(restartCount_) + " max=" + std::to_string(policy_.restart.maxRestarts); }
  else { e.outcome = Outcome::ALLOW; e.detail = "count=" + std::to_string(restartCount_) + " max=" + std::to_string(policy_.restart.maxRestarts); }
  return e;
}

Explanation Workload::explainMigrationAllowed() const {
  Explanation e; e.from = state_;
  if (policy_.migration.eligibility == MigrationEligibility::NONE) { e.outcome = Outcome::REJECT_MIGRATION_INELIGIBLE; e.detail = "eligibility=NONE"; }
  else { e.outcome = Outcome::ALLOW; e.detail = "eligibility=" + std::string(migrationEligibilityName(policy_.migration.eligibility)); }
  return e;
}

}  // namespace wf
