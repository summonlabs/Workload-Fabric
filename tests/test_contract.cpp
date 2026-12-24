// Contract tests: each case drives one rule that the headers or the README
// state. Run without arguments for all cases, or with "--only <case>".
#include "workload_fabric/coordinator.hpp"
#include "workload_fabric/persistence.hpp"
#include "workload_fabric/protocol.hpp"
#include "workload_fabric/reference.hpp"
#include "workload_fabric/transport.hpp"
#include "workload_fabric/worker.hpp"
#include <winsock2.h>
#include <ws2tcpip.h>
#undef OPTIONAL
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace wf;

static int g_failed = 0;
static std::string g_self;
#define CHECK(cond) do { if (!(cond)) { ++g_failed; std::printf("  FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); std::fflush(stdout); } } while (0)

static const ExecutionEpisodeGeneration G1 = ExecutionEpisodeGeneration::fromU64(1);
static const OwnerGeneration O1 = OwnerGeneration::fromU64(1);

static Policy pol() {
  Policy p;
  p.restart.kind = RestartKind::ALWAYS_WITH_LIMIT;
  p.restart.maxRestarts = 2;
  p.migration.eligibility = MigrationEligibility::CHECKPOINT_AND_RESUME;
  p.generation = PolicyGeneration::fromU64(1);
  return p;
}
static ResourceGrant grantFor(const ResourceContract& c, double amount = 1) {
  ResourceGrant g;
  g.contractId = c.id();
  g.contractGeneration = c.generation();
  g.status = GrantStatus::GRANTED;
  g.bindings.push_back({ResourceKind::ACCELERATOR_COUNT, amount, "gpu0"});
  return g;
}
static Workload fresh(const Policy& p = pol()) {
  Workload w = Workload::create(WorkloadId(1), "w", "compute");
  w.setPolicyForTest(p);
  w.contract().setIdForTest(ResourceContractId(10));
  w.contract().add({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""});
  w.contract().applyGrant(grantFor(w.contract()));
  return w;
}
static Workload ready(const Policy& p = pol()) {
  Workload w = fresh(p);
  w.transition(WorkloadState::VALIDATING, w.generation(), "v");
  w.settle(w.generation());
  return w;
}
static Workload starting(const Policy& p = pol()) {
  Workload w = ready(p);
  w.startEpisode(ExecutionEpisodeId(100), OwnerId(1), O1, true);
  return w;
}
static Workload running(const Policy& p = pol()) {
  Workload w = starting(p);
  w.admitDispatch(ExecutionEpisodeId(100), WorkerId(1), WorkerBootId(50));
  if (w.state() != WorkloadState::RUNNING) { ++g_failed; std::printf("  FAIL setup\n"); }
  return w;
}
static Outcome lose(Workload& w) { return w.onWorkerLost(WorkerId(1), WorkerBootId(50), w.generation()); }
static Outcome report(Workload& w, std::uint64_t units, bool durable) { return w.reportProgress(w.currentEpisodeId(), G1, units, durable); }

// ---- restart ---------------------------------------------------------------
static void restart_needs_a_plan() {
  Policy p = pol(); p.restart.kind = RestartKind::NEVER; p.restart.maxRestarts = 0;
  Workload w = running(p);
  CHECK(isAllow(lose(w)));
  CHECK(w.planRestart(w.generation(), "WORKER_LOSS") == Outcome::REJECT_RESTART_LIMIT);
  CHECK(!isAllow(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), O1, true)));
  CHECK(w.state() == WorkloadState::RECOVERING);
  CHECK(w.episodes().size() == 1);
}
static void settle_does_not_restart() {
  Workload w = running();
  CHECK(isAllow(lose(w)));
  CHECK(!isAllow(w.settle(w.generation())));
  CHECK(w.state() == WorkloadState::RECOVERING);
}
static void transition_does_not_restart() {
  Workload w = running();
  CHECK(isAllow(lose(w)));
  CHECK(!isAllow(w.transition(WorkloadState::READY, w.generation(), "x")));
  CHECK(!isAllow(w.transition(WorkloadState::RESTART_PENDING, w.generation(), "x")));
  CHECK(w.state() == WorkloadState::RECOVERING);
  CHECK(w.restartCount() == 0);
}
static void refused_restart_uses_no_slot() {
  Workload w = running();
  CHECK(!isAllow(w.planRestart(w.generation(), "x")));
  CHECK(w.restartCount() == 0);
  CHECK(!w.restartGeneration().valid());
}
static void failed_episode_restarts() {
  Policy p = pol(); p.restart.kind = RestartKind::ON_KNOWN_FAILURE;
  Workload w = running(p);
  CHECK(isAllow(w.markEpisodeFailed(ExecutionEpisodeId(100))));
  CHECK(w.state() == WorkloadState::FAILED_RECOVERABLE);
  CHECK(isAllow(w.planRestart(w.generation(), "OUT_OF_MEMORY")));
  CHECK(isAllow(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), O1, true)));
  CHECK(w.state() == WorkloadState::STARTING);
}
static void failed_workload_can_be_cancelled() {
  Workload w = running();
  CHECK(isAllow(w.transition(WorkloadState::FAILED_RECOVERABLE, w.generation(), "failed")));
  CHECK(isAllow(w.completeCancellation(w.generation())));
  CHECK(w.state() == WorkloadState::CANCELLED);
}
static void failed_episode_reports_nothing() {
  Workload w = running();
  CHECK(isAllow(w.markEpisodeFailed(ExecutionEpisodeId(100))));
  CHECK(!isAllow(report(w, 3, true)));
  CHECK(w.progress().completed == 0);
  CHECK(!isAllow(w.markEpisodeCompleted(ExecutionEpisodeId(100))));
  CHECK(!w.episodes().front().completed);
}
static void manual_restart() {
  Policy p = pol(); p.restart.kind = RestartKind::MANUAL_ONLY;
  Workload w = running(p);
  CHECK(isAllow(lose(w)));
  CHECK(!isAllow(w.planRestart(w.generation(), "WORKER_LOSS")));
  CHECK(isAllow(w.planRestart(w.generation(), "MANUAL")));
}
static void ambiguous_execution_is_no_known_failure() {
  Policy p = pol(); p.restart.kind = RestartKind::ON_KNOWN_FAILURE;
  Workload w = running(p);
  CHECK(isAllow(lose(w)));
  CHECK(w.planRestart(w.generation(), "AMBIGUOUS_EXECUTION") == Outcome::REJECT_RESTART_LIMIT);
  CHECK(w.planRestart(w.generation(), "INFRASTRUCTURE_LOSS") == Outcome::REJECT_RESTART_LIMIT);
}
static void explained_restart_follows_the_kind() {
  Policy p = pol(); p.restart.kind = RestartKind::NEVER;
  Workload w = running(p);
  CHECK(w.explainRestartAllowed().outcome == Outcome::REJECT_RESTART_LIMIT);
}
static void recovery_bound_is_enforced() {
  Policy p = pol(); p.restart.maxRecoverySeconds = 1;
  Workload w = running(p);
  CHECK(isAllow(lose(w)));
  std::this_thread::sleep_for(std::chrono::milliseconds(1200));
  CHECK(w.planRestart(w.generation(), "WORKER_LOSS") == Outcome::REJECT_RESTART_LIMIT);
  CHECK(w.restartCount() == 0);
}

// ---- readiness and dispatch ------------------------------------------------
static void stale_grant_starts_nothing() {
  Workload w = ready();
  CHECK(isAllow(w.contract().add({ResourceKind::HOST_MEMORY, NeedLevel::REQUIRED, 512, 0, ""})));
  CHECK(w.contract().grant().status == GrantStatus::STALE);
  CHECK(w.startEpisode(ExecutionEpisodeId(100), OwnerId(1), O1, true) == Outcome::BLOCKED_RESOURCE_CONTRACT);
  CHECK(w.state() == WorkloadState::READY);
  CHECK(w.episodes().empty());
}
static void stale_grant_dispatches_nothing() {
  Workload w = starting();
  CHECK(isAllow(w.contract().add({ResourceKind::HOST_MEMORY, NeedLevel::REQUIRED, 512, 0, ""})));
  CHECK(w.admitDispatch(ExecutionEpisodeId(100), WorkerId(1), WorkerBootId(50)) == Outcome::BLOCKED_RESOURCE_CONTRACT);
  CHECK(w.episodes().front().state == EpisodeState::ADMITTED);
}
static void lost_dependency_starts_nothing() {
  Workload w = fresh();
  CHECK(isAllow(w.dependencies().define({WorkloadId(2), DependencyRequirement::REQUIRED, DependencyReady::COMPLETED, ""})));
  CHECK(isAllow(w.dependencies().setStatus(0, DependencyStatus::SATISFIED, DependencyGeneration::fromU64(1))));
  w.transition(WorkloadState::VALIDATING, w.generation(), "v");
  CHECK(isAllow(w.settle(w.generation())));
  CHECK(isAllow(w.dependencies().setStatus(0, DependencyStatus::INVALIDATED, DependencyGeneration::fromU64(2))));
  CHECK(w.startEpisode(ExecutionEpisodeId(100), OwnerId(1), O1, true) == Outcome::BLOCKED_DEPENDENCY);
}
static void ready_means_ready() {
  Workload w = Workload::create(WorkloadId(1), "w", "x");
  CHECK(isAllow(w.contract().add({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""})));
  CHECK(isAllow(w.transition(WorkloadState::VALIDATING, w.generation(), "v")));
  CHECK(w.transition(WorkloadState::READY, w.generation(), "x") == Outcome::BLOCKED_RESOURCE_CONTRACT);
  CHECK(w.state() == WorkloadState::VALIDATING);
}
static void nothing_required_is_ready() {
  Workload w = Workload::create(WorkloadId(1), "w", "x");
  CHECK(isAllow(w.transition(WorkloadState::VALIDATING, w.generation(), "v")));
  CHECK(isAllow(w.settle(w.generation())));
  CHECK(w.state() == WorkloadState::READY);
}
static void cancelled_dispatch_is_refused() {
  Workload w = starting();
  CHECK(isAllow(w.requestCancellationWorkloadScope(w.generation())));
  CHECK(w.admitDispatch(ExecutionEpisodeId(100), WorkerId(1), WorkerBootId(50)) == Outcome::REJECT_CANCELLED);
  CHECK(w.episodes().front().state != EpisodeState::RUNNING);
}
static void dispatch_names_an_incarnation() {
  Workload w = starting();
  CHECK(!isAllow(w.admitDispatch(ExecutionEpisodeId(100), WorkerId(1), WorkerBootId{})));
  CHECK(w.state() == WorkloadState::STARTING);
}
static void undispatched_episode_has_no_worker_to_lose() {
  Workload w = starting();
  CHECK(!isAllow(w.onWorkerLost(WorkerId{}, WorkerBootId{}, w.generation())));
  CHECK(isAllow(w.admitDispatch(ExecutionEpisodeId(100), WorkerId(1), WorkerBootId(50))));
}
static void settle_keeps_a_started_episode() {
  Workload w = starting();
  CHECK(!isAllow(w.settle(w.generation())));
  CHECK(w.state() == WorkloadState::STARTING);
}
static void settle_does_not_resume() {
  Workload w = running();
  CHECK(isAllow(w.requestSuspend(w.generation())));
  CHECK(isAllow(w.completeSuspend(w.generation())));
  CHECK(!isAllow(w.settle(w.generation())));
  CHECK(w.state() == WorkloadState::SUSPENDED);
}
static void episode_ids_are_used_once() {
  Workload w = running();
  CHECK(isAllow(lose(w)));
  CHECK(isAllow(w.planRestart(w.generation(), "WORKER_LOSS")));
  CHECK(!isAllow(w.startEpisode(ExecutionEpisodeId(100), OwnerId(1), O1, true)));
  CHECK(!isAllow(w.startEpisode(ExecutionEpisodeId{}, OwnerId(1), O1, true)));
  CHECK(isAllow(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), O1, true)));
}
static void stale_owner_starts_nothing() {
  Workload w = ready();
  CHECK(isAllow(w.startEpisode(ExecutionEpisodeId(100), OwnerId(1), OwnerGeneration::fromU64(5), true)));
  w.admitDispatch(ExecutionEpisodeId(100), WorkerId(1), WorkerBootId(50));
  CHECK(isAllow(lose(w)));
  CHECK(isAllow(w.planRestart(w.generation(), "WORKER_LOSS")));
  CHECK(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), OwnerGeneration::fromU64(4), true) == Outcome::REJECT_STALE_EPOCH);
  CHECK(isAllow(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), OwnerGeneration::fromU64(6), true)));
}

// ---- cancellation and completion -------------------------------------------
static void waiting_workload_can_be_cancelled() {
  Workload a = ready();
  CHECK(isAllow(a.requestCancellationWorkloadScope(a.generation())));
  CHECK(a.state() == WorkloadState::CANCELLED);
  CHECK(isAllow(a.completeCancellation(a.generation())));
  Workload b = fresh();
  CHECK(isAllow(b.completeCancellation(b.generation())));
  CHECK(b.state() == WorkloadState::CANCELLED);
}
static void cancelling_workload_finishes() {
  Workload w = running();
  CHECK(isAllow(w.requestCancellationWorkloadScope(w.generation())));
  CHECK(isAllow(w.transition(WorkloadState::CANCELLING, w.generation(), "x")));
  CHECK(isAllow(w.completeCancellation(w.generation())));
  CHECK(w.state() == WorkloadState::CANCELLED);
  CHECK(w.episodes().front().cancelled);
  CHECK(w.episodes().front().state == EpisodeState::CANCELLED);
}
static void cancel_first_stops_finalize() {
  Policy p = pol(); p.completion.kind = CompletionKind::EXPLICIT_FINALIZE; p.cancelRace = CancelRaceSemantics::CANCEL_FIRST;
  Workload w = running(p);
  CHECK(isAllow(w.requestCancellationWorkloadScope(w.generation())));
  CHECK(w.finalize(w.generation()) == Outcome::REJECT_CANCELLED);
  CHECK(w.state() == WorkloadState::CANCELLATION_REQUESTED);
}
static void refused_completion_changes_nothing() {
  Workload w = running();
  CHECK(isAllow(w.markEpisodeCompleted(ExecutionEpisodeId(100))));
  CHECK(isAllow(w.requestCancellationWorkloadScope(w.generation())));
  CHECK(isAllow(w.transition(WorkloadState::CANCELLING, w.generation(), "x")));
  CHECK(!isAllow(w.commitCompletion(w.generation())));
  CHECK(w.cancellationRequested());
  CHECK(!w.completionGeneration().valid());
}
static void transition_does_not_complete() {
  Workload w = running();
  CHECK(w.transition(WorkloadState::COMPLETING, w.generation(), "x") == Outcome::REJECT_COMPLETION_POLICY);
  CHECK(w.state() == WorkloadState::RUNNING);
}
static void volatile_units_do_not_complete() {
  Policy p = pol(); p.completion.kind = CompletionKind::REQUIRED_UNITS;
  Workload w = running(p);
  w.progress().totalKind = TotalKind::KNOWN; w.progress().total = 10;
  CHECK(isAllow(report(w, 10, false)));
  CHECK(w.commitCompletion(w.generation()) == Outcome::REJECT_COMPLETION_POLICY);
  CHECK(isAllow(report(w, 0, true)));
  CHECK(isAllow(w.commitCompletion(w.generation())));
}
static void required_units_come_from_the_policy() {
  Policy p = pol(); p.completion.kind = CompletionKind::REQUIRED_UNITS; p.completion.requiredUnits = 5;
  Workload w = running(p);
  CHECK(isAllow(report(w, 4, true)));
  CHECK(w.commitCompletion(w.generation()) == Outcome::REJECT_COMPLETION_POLICY);
  CHECK(isAllow(report(w, 1, true)));
  CHECK(isAllow(w.commitCompletion(w.generation())));
}
static void completed_result_outlives_its_worker() {
  Workload w = running();
  CHECK(isAllow(w.markEpisodeCompleted(ExecutionEpisodeId(100))));
  CHECK(isAllow(lose(w)));
  CHECK(isAllow(w.commitCompletion(w.generation())));
  CHECK(w.state() == WorkloadState::COMPLETED);
}
static void terminal_record_is_final() {
  Workload w = running();
  CHECK(isAllow(w.markEpisodeCompleted(ExecutionEpisodeId(100))));
  CHECK(isAllow(w.commitCompletion(w.generation())));
  CHECK(lose(w) == Outcome::REJECT_TERMINAL);
  CHECK(!isAllow(w.markEpisodeFailed(ExecutionEpisodeId(100))));
  CHECK(w.episodes().front().state == EpisodeState::COMPLETED);
  CHECK(!w.episodes().front().failed);
}
static void refusals_keep_the_revision() {
  Workload w = running();
  const auto before = w.revision();
  CHECK(!isAllow(w.transition(WorkloadState::READY, w.generation(), "x")));
  CHECK(w.revision() == before);
}

// ---- progress --------------------------------------------------------------
static void volatile_progress_dies_with_the_worker() {
  Workload w = running();
  CHECK(isAllow(report(w, 6, true)));
  CHECK(isAllow(report(w, 4, false)));
  CHECK(isAllow(lose(w)));
  CHECK(w.progress().completed == 6);
  CHECK(isAllow(w.planRestart(w.generation(), "WORKER_LOSS")));
  CHECK(isAllow(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), O1, true)));
  CHECK(w.episodes().back().progress.completed == 6);
}
static void restart_from_scratch() {
  Policy p = pol(); p.restart.carryProgressForward = false;
  Workload w = running(p);
  CHECK(isAllow(report(w, 6, true)));
  CHECK(isAllow(lose(w)));
  CHECK(isAllow(w.planRestart(w.generation(), "WORKER_LOSS")));
  CHECK(isAllow(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), O1, true)));
  CHECK(w.progress().completed == 0);
  CHECK(w.progress().checkpointed == 0);
}
static void suspension_waits_for_durable_state() {
  Workload w = running();
  CHECK(isAllow(report(w, 4, false)));
  CHECK(isAllow(w.requestSuspend(w.generation())));
  CHECK(w.completeSuspend(w.generation()) == Outcome::DEFER);
  CHECK(isAllow(report(w, 0, true)));
  CHECK(isAllow(w.completeSuspend(w.generation())));
  CHECK(w.progress().completed == 4);
}
static void suspended_worker_reports_nothing() {
  Workload w = running();
  CHECK(isAllow(w.requestSuspend(w.generation())));
  CHECK(isAllow(w.completeSuspend(w.generation())));
  CHECK(!isAllow(report(w, 5, true)));
  CHECK(!isAllow(w.markEpisodeCompleted(ExecutionEpisodeId(100))));
  CHECK(w.progress().completed == 0);
}
static void repeated_suspend_request() {
  Workload w = running();
  CHECK(isAllow(w.requestSuspend(w.generation())));
  CHECK(isAllow(w.requestSuspend(w.generation())));
}
static void suspension_keeps_the_loss() {
  Workload w = running();
  CHECK(isAllow(w.requestSuspend(w.generation())));
  CHECK(isAllow(lose(w)));
  CHECK(isAllow(w.completeSuspend(w.generation())));
  CHECK(w.episodes().front().workerLost);
  CHECK(isAllow(w.requestResume(w.generation())));
  CHECK(isAllow(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), O1, true)));
}
static void suspension_lease_ends() {
  Policy p = pol(); p.suspension.maxSuspendedSeconds = 1;
  Workload w = running(p);
  CHECK(isAllow(w.requestSuspend(w.generation())));
  CHECK(isAllow(w.completeSuspend(w.generation())));
  std::this_thread::sleep_for(std::chrono::milliseconds(1200));
  CHECK(w.requestResume(w.generation()) == Outcome::REJECT_NOT_RESUMABLE);
  CHECK(!isAllow(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), O1, true)));
}
static void recovered_progress_stays_within_the_total() {
  Progress p; p.totalKind = TotalKind::KNOWN; p.total = 10;
  CHECK(!p.reconcile(11, true, ProgressProvenance::RECONSTRUCTED));
  CHECK(p.completed == 0);
  CHECK(p.reconcile(10, true, ProgressProvenance::RECONSTRUCTED));
}

// ---- migration -------------------------------------------------------------
static void plan_only_does_not_migrate() {
  Policy p = pol(); p.migration.eligibility = MigrationEligibility::PLAN_ONLY;
  Workload w = running(p);
  CHECK(isAllow(w.requestMigration(w.generation())));
  CHECK(w.commitMigration(w.generation(), WorkerId(2), WorkerBootId(60)) == Outcome::REJECT_MIGRATION_INELIGIBLE);
  CHECK(w.episodes().size() == 1);
}
static void migration_waits_for_the_checkpoint() {
  Workload w = running();
  CHECK(isAllow(report(w, 6, true)));
  CHECK(isAllow(report(w, 4, false)));
  CHECK(isAllow(w.requestMigration(w.generation())));
  CHECK(w.commitMigration(w.generation(), WorkerId(2), WorkerBootId(60)) == Outcome::DEFER);
  Policy lossy = pol(); lossy.migration.allowLossy = true;
  w.setPolicyForTest(lossy);
  CHECK(isAllow(w.commitMigration(w.generation(), WorkerId(2), WorkerBootId(60))));
  CHECK(w.progress().completed == 6);
}
static void migration_names_an_incarnation() {
  Workload w = running();
  CHECK(isAllow(w.requestMigration(w.generation())));
  CHECK(!isAllow(w.commitMigration(w.generation(), WorkerId(2), WorkerBootId{})));
  CHECK(w.state() == WorkloadState::MIGRATION_PENDING);
}
static void migration_after_a_reload() {
  Workload w = running();
  CHECK(isAllow(w.requestMigration(w.generation())));
  CHECK(isAllow(w.commitMigration(w.generation(), WorkerId(2), WorkerBootId(60))));
  Outcome st = Outcome::UNKNOWN;
  Workload r = decodeWorkload(encodeWorkload(w), st);
  CHECK(isAllow(st));
  CHECK(isAllow(r.requestMigration(r.generation())));
  CHECK(isAllow(r.commitMigration(r.generation(), WorkerId(3), WorkerBootId(70))));
  CHECK(r.episodes().size() == 3 && r.episodes()[1].id != r.episodes()[2].id);
  CHECK(isAllow(report(r, 1, true)));
}
static void migration_keeps_the_owner() {
  Workload w = running();
  CHECK(isAllow(w.requestMigration(w.generation())));
  CHECK(isAllow(w.commitMigration(w.generation(), WorkerId(2), WorkerBootId(60))));
  CHECK(w.episodes().back().owner == OwnerId(1));
  CHECK(w.episodes().back().ownerGeneration == O1);
  CHECK(w.episodes().back().migrationId == w.migrationId());
}
static void repeated_migration_request() {
  Workload a = starting();
  CHECK(!isAllow(a.requestMigration(a.generation())));
  CHECK(!a.migrationId().valid());
  Workload w = running();
  CHECK(isAllow(w.requestMigration(w.generation())));
  const auto id = w.migrationId();
  CHECK(isAllow(w.requestMigration(w.generation())));
  CHECK(w.migrationId() == id);
}
static void migrated_episodes_are_distinct() {
  WorkloadEngine eng;
  std::vector<ExecutionEpisodeId> ids;
  for (std::uint64_t i = 1; i <= 2; ++i) {
    const WorkloadId id(i);
    CHECK(isAllow(eng.create(id, "w", "x", pol()).outcome));
    ResourceGrant g; g.status = GrantStatus::GRANTED;
    CHECK(isAllow(eng.applyGrant(id, g).outcome));
    CHECK(isAllow(eng.validate(id).outcome));
    CHECK(isAllow(eng.settle(id).outcome));
    const auto started = eng.startEpisode(id, OwnerId(1), O1);
    CHECK(started.episodeId.has_value());
    if (!started.episodeId) return;
    CHECK(isAllow(eng.admitDispatch(id, *started.episodeId, WorkerId(1), WorkerBootId(1)).outcome));
    const auto gen = eng.snapshot(id).generation();
    CHECK(isAllow(eng.requestMigration(id, gen).outcome));
    CHECK(isAllow(eng.commitMigration(id, gen, WorkerId(2), WorkerBootId(2)).outcome));
    ids.push_back(eng.snapshot(id).currentEpisodeId());
  }
  CHECK(ids.size() == 2 && ids[0] != ids[1]);
}

// ---- contract, dependencies, priority --------------------------------------
static ResourceContract contract(ResourceRequirement r) {
  ResourceContract c(ResourceContractId(10), ResourceContractGeneration::fromU64(1));
  CHECK(isAllow(c.add(std::move(r))));
  return c;
}
static void late_stale_grant_displaces_nothing() {
  ResourceContract c = contract({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""});
  ResourceGrant old = grantFor(c); old.contractGeneration = c.generation().previous();
  CHECK(isAllow(c.applyGrant(grantFor(c))));
  CHECK(!isAllow(c.applyGrant(old)));
  CHECK(c.satisfied());
}
static void expired_grant_does_not_bind() {
  for (GrantStatus s : {GrantStatus::EXPIRED, GrantStatus::RELEASED, GrantStatus::REQUESTED}) {
    ResourceContract c = contract({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""});
    ResourceGrant g = grantFor(c); g.status = s;
    (void)c.applyGrant(g);
    CHECK(!c.satisfied());
  }
}
static void grant_for_another_contract() {
  ResourceContract c = contract({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""});
  ResourceGrant g = grantFor(c); g.contractId = ResourceContractId(11);
  CHECK(!isAllow(c.applyGrant(g)));
  CHECK(!c.satisfied());
}
static void grant_amounts_are_numbers() {
  ResourceContract c = contract({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""});
  CHECK(!isAllow(c.applyGrant(grantFor(c, std::numeric_limits<double>::quiet_NaN()))));
  CHECK(!isAllow(c.applyGrant(grantFor(c, -1))));
  CHECK(!c.satisfied());
}
static void amount_without_maximum_is_exact() {
  ResourceContract c = contract({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""});
  CHECK(isAllow(c.applyGrant(grantFor(c, 2))));
  CHECK(!c.satisfied());
  ResourceContract range = contract({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 4, ""});
  CHECK(isAllow(range.applyGrant(grantFor(range, 2))));
  CHECK(range.satisfied());
}
static void capability_class_has_to_match() {
  ResourceContract c = contract({ResourceKind::ACCELERATOR_CAPABILITY_CLASS, NeedLevel::REQUIRED, 0, 0, "sm_120"});
  ResourceGrant g = grantFor(c);
  g.bindings = {{ResourceKind::ACCELERATOR_CAPABILITY_CLASS, 1, "sm_90"}};
  CHECK(isAllow(c.applyGrant(g)));
  CHECK(!c.satisfied());
  g.bindings[0].qualifier = "sm_120";
  CHECK(isAllow(c.applyGrant(g)));
  CHECK(c.satisfied());
  ReferenceBroker broker;
  const auto granted = broker.requestGrant(c);
  CHECK(granted && isAllow(c.applyGrant(*granted)) && c.satisfied());
}
static void nothing_held_nothing_released() {
  ResourceContract c = contract({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""});
  CHECK(c.releaseGrant(c.generation()) == Outcome::REJECT_RESOURCE_DOUBLE_RELEASE);
}
static void impossible_requirements_are_refused() {
  ResourceContract c(ResourceContractId(10), ResourceContractGeneration::fromU64(1));
  CHECK(!isAllow(c.add({ResourceKind::DEVICE_MEMORY, NeedLevel::REQUIRED, std::numeric_limits<double>::quiet_NaN(), 0, ""})));
  CHECK(!isAllow(c.add({ResourceKind::DEVICE_MEMORY, NeedLevel::REQUIRED, 8, 4, ""})));
  CHECK(!isAllow(c.setRequirements({{ResourceKind::STORAGE, NeedLevel::REQUIRED, 1, 0, ""}, {ResourceKind::STORAGE, NeedLevel::PROHIBITED, 0, 0, ""}})));
  CHECK(c.requirements().empty());
  CHECK(c.generation().toU64() == 1);
}
static void dependency_needs_a_generation() {
  DependencySet d(DependencySetId(1), DependencyGeneration::fromU64(1));
  CHECK(isAllow(d.define({WorkloadId(2), DependencyRequirement::REQUIRED, DependencyReady::COMPLETED, ""})));
  CHECK(d.setStatus(0, DependencyStatus::SATISFIED, DependencyGeneration{}) == Outcome::REJECT_STALE_DEPENDENCY);
  CHECK(!d.ready());
  CHECK(!isAllow(d.define({WorkloadId{}, DependencyRequirement::REQUIRED, DependencyReady::COMPLETED, ""})));
}
static void priority_does_not_overflow() {
  Priority p;
  p.setBase(PriorityClass(1), PriorityTier::NORMAL, std::numeric_limits<int>::max());
  p.promote(std::numeric_limits<int>::max());
  p.promote(5);
  p.markStarved();
  CHECK(p.promotion() == std::numeric_limits<int>::max());
  CHECK(p.effectiveValue() == std::numeric_limits<int>::max());
}
static void critical_work_is_not_preempted() {
  Priority p;
  p.setBase(PriorityClass(1), PriorityTier::CRITICAL, 0);
  CHECK(!p.mayBePreempted());
  p.setBase(PriorityClass(1), PriorityTier::HIGH, 0);
  CHECK(p.mayBePreempted());
}

// ---- persistence -----------------------------------------------------------
static std::filesystem::path scratch(const char* name) {
  const auto dir = std::filesystem::temp_directory_path() / ("wf-contract-" + std::to_string(GetCurrentProcessId()) + "-" + name);
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir);
  return dir;
}
static void trailing_bytes_are_refused() {
  auto bytes = encodeWorkload(ready());
  bytes.push_back(0);
  Outcome st = Outcome::UNKNOWN;
  (void)decodeWorkload(bytes, st);
  CHECK(!isAllow(st));
}
static void reload_keeps_identities() {
  Workload w = ready();
  w.dependencies().setIdForTest(DependencySetId(20));
  CHECK(isAllow(w.dependencies().define({WorkloadId(2), DependencyRequirement::OPTIONAL, DependencyReady::READY, ""})));
  Outcome st = Outcome::UNKNOWN;
  const Workload r = decodeWorkload(encodeWorkload(w), st);
  CHECK(isAllow(st));
  CHECK(r.contract().id() == ResourceContractId(10));
  CHECK(r.contract().generation() == w.contract().generation());
  CHECK(r.dependencies().id() == DependencySetId(20));
  CHECK(r.dependencies().generation() == w.dependencies().generation());
}
static std::vector<std::uint8_t> sealed(const std::vector<std::uint8_t>& payload) {
  detail::Writer w;
  w.u32(kPersistenceMagic); w.u32(kPersistenceFormatVersion); w.u64(payload.size());
  w.raw(payload.data(), payload.size());
  w.u64(detail::fnv1a64(payload.data(), payload.size()));
  return w.take();
}
static void impossible_counts_are_refused() {
  Workload w = ready();
  const std::string key = "dependency-key";
  w.dependencies().addDefForTest({WorkloadId(2), DependencyRequirement::OPTIONAL, DependencyReady::ARTIFACT_READY, key});
  detail::Writer pw;
  w.encode(pw);
  auto payload = pw.take();
  auto at = std::search(payload.begin(), payload.end(), key.begin(), key.end());
  CHECK(at != payload.end());
  if (at == payload.end()) return;
  at += static_cast<std::ptrdiff_t>(key.size()) + 3;
  CHECK(*at == 1);   // the number of dependency states
  *at = 2;
  Outcome st = Outcome::UNKNOWN;
  (void)decodeWorkload(sealed(payload), st);
  CHECK(!isAllow(st));
}
static void store_lists_only_its_records() {
  const auto dir = scratch("list");
  FileStateStore store(dir.string());
  CHECK(isAllow(store.save(fresh())));
  for (const char* name : {"wf-5.bin.tmp-1-2", "wf-7x.bin", "wf-9.txt", "wf-008.bin"}) std::ofstream(dir / name) << "x";
  const auto ids = store.listIds();
  CHECK(ids.size() == 1 && ids[0] == WorkloadId(1));
  std::filesystem::remove_all(dir);
}
static void store_refuses_a_foreign_record() {
  const auto dir = scratch("foreign");
  FileStateStore store(dir.string());
  CHECK(isAllow(store.save(fresh())));
  std::filesystem::copy_file(dir / "wf-1.bin", dir / "wf-2.bin");
  CHECK(isAllow(store.load(WorkloadId(1)).outcome));
  CHECK(!isAllow(store.load(WorkloadId(2)).outcome));
  std::filesystem::remove_all(dir);
}
static void failed_save_keeps_the_old_record() {
  const auto dir = scratch("atomic");
  FileStateStore store(dir.string());
  Workload w = fresh();
  CHECK(isAllow(store.save(w)));
  // A reader that has the record open sees the old or the new record, never a part.
  HANDLE h = CreateFileW((dir / "wf-1.bin").c_str(), GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING, 0, nullptr);
  CHECK(h != INVALID_HANDLE_VALUE);
  LARGE_INTEGER before{}, after{};
  CHECK(GetFileSizeEx(h, &before) != 0);
  w.transition(WorkloadState::VALIDATING, w.generation(), "a much longer reason than the record had before");
  std::thread closer([&] { std::this_thread::sleep_for(std::chrono::milliseconds(100)); CHECK(GetFileSizeEx(h, &after) != 0); CloseHandle(h); });
  const Outcome saved = store.save(w);
  closer.join();
  CHECK(isAllow(saved));
  CHECK(before.QuadPart == after.QuadPart);
  const auto loaded = store.load(WorkloadId(1));
  CHECK(loaded.workload && loaded.workload->state() == WorkloadState::VALIDATING);
  std::filesystem::remove_all(dir);
}

// ---- engine ----------------------------------------------------------------
struct FailingStore : MemoryStateStore {
  bool fail = false;
  Outcome save(const Workload& w) override { return fail ? Outcome::REJECT_UNKNOWN : MemoryStateStore::save(w); }
};
static const WorkloadId W1(1);
static ExecutionEpisodeId engineRunning(WorkloadEngine& eng, const Policy& p = pol()) {
  CHECK(isAllow(eng.create(W1, "w", "x", p).outcome));
  ResourceGrant g; g.status = GrantStatus::GRANTED; g.contractGeneration = eng.snapshot(W1).contract().generation();
  CHECK(isAllow(eng.applyGrant(W1, g).outcome));
  CHECK(isAllow(eng.validate(W1).outcome));
  CHECK(isAllow(eng.settle(W1).outcome));
  const auto r = eng.startEpisode(W1, OwnerId(1), O1);
  CHECK(r.episodeId.has_value());
  if (!r.episodeId) return {};
  CHECK(isAllow(eng.admitDispatch(W1, *r.episodeId, WorkerId(1), WorkerBootId(50)).outcome));
  return *r.episodeId;
}
static void unsaved_change_is_not_reported() {
  FailingStore store;
  WorkloadEngine eng(&store);
  const auto ep = engineRunning(eng);
  store.fail = true;
  CHECK(!isAllow(eng.progress(W1, ep, G1, 5, true).outcome));
  CHECK(eng.snapshot(W1).progress().completed == 0);
  CHECK(!isAllow(eng.create(WorkloadId(2), "w", "x", pol()).outcome));
  CHECK(!eng.exists(WorkloadId(2)));
}
static void coordinator_restart_keeps_workloads() {
  MemoryStateStore store;
  ExecutionEpisodeId ep;
  { WorkloadEngine eng(&store); ep = engineRunning(eng); CHECK(isAllow(eng.progress(W1, ep, G1, 5, true).outcome)); }
  WorkloadEngine eng(&store);
  CHECK(eng.create(W1, "other", "x", pol()).outcome == Outcome::REJECT_DUPLICATE_WORKLOAD);
  CHECK(eng.exists(W1));
  CHECK(eng.snapshot(W1).progress().completed == 5);
  CHECK(eng.snapshot(W1).epoch().toU64() == 2);
  // The recorded worker has to report again.
  CHECK(eng.progress(W1, ep, G1, 1, true).outcome == Outcome::REVALIDATION_REQUIRED);
  CHECK(!isAllow(eng.admitDispatch(W1, ep, WorkerId(1), WorkerBootId(51)).outcome));
  CHECK(isAllow(eng.admitDispatch(W1, ep, WorkerId(1), WorkerBootId(50)).outcome));
  CHECK(isAllow(eng.progress(W1, ep, G1, 1, true).outcome));
  // New episode ids do not repeat old ones.
  const auto gen = eng.snapshot(W1).generation();
  CHECK(isAllow(eng.onWorkerLost(W1, WorkerId(1), WorkerBootId(50), gen).outcome));
  CHECK(isAllow(eng.planRestart(W1, "WORKER_LOSS", gen).outcome));
  const auto next = eng.startEpisode(W1, OwnerId(1), O1);
  CHECK(next.episodeId && *next.episodeId != ep);
}
static void damaged_record_is_not_replaced() {
  const auto dir = scratch("damaged");
  std::ofstream(dir / "wf-1.bin", std::ios::binary) << "not a record";
  FileStateStore store(dir.string());
  WorkloadEngine eng(&store);
  CHECK(!isAllow(eng.create(W1, "w", "x", pol()).outcome));
  CHECK(std::filesystem::file_size(dir / "wf-1.bin") == 12);
  std::filesystem::remove_all(dir);
}
static void stale_policy_is_refused() {
  WorkloadEngine eng;
  CHECK(isAllow(eng.create(W1, "w", "x", pol()).outcome));
  Policy a = pol(); a.restart.maxRestarts = 7;
  CHECK(isAllow(eng.setPolicy(W1, a).outcome));
  Policy b = pol(); b.restart.maxRestarts = 9;   // edited from the first generation
  CHECK(!isAllow(eng.setPolicy(W1, b).outcome));
  CHECK(eng.snapshot(W1).policy().restart.maxRestarts == 7);
  CHECK(eng.snapshot(W1).policy().generation.toU64() == 2);
}
static void terminal_workload_takes_no_edits() {
  WorkloadEngine eng;
  const auto ep = engineRunning(eng);
  CHECK(isAllow(eng.episodeCompleted(W1, ep).outcome));
  CHECK(isAllow(eng.commitCompletion(W1, eng.snapshot(W1).generation()).outcome));
  CHECK(eng.setPolicy(W1, eng.snapshot(W1).policy()).outcome == Outcome::REJECT_TERMINAL);
  CHECK(eng.addResourceRequirement(W1, {ResourceKind::STORAGE, NeedLevel::REQUIRED, 1, 0, ""}).outcome == Outcome::REJECT_TERMINAL);
  CHECK(eng.addDependency(W1, {WorkloadId(2), DependencyRequirement::REQUIRED, DependencyReady::COMPLETED, ""}).outcome == Outcome::REJECT_TERMINAL);
}
static void workload_needs_an_identity() {
  MemoryStateStore store;
  WorkloadEngine eng(&store);
  CHECK(!isAllow(eng.create(WorkloadId{}, "w", "x", pol()).outcome));
  CHECK(isAllow(eng.create(W1, "w", "x", pol()).outcome));
  CHECK(!isAllow(eng.addDependency(W1, {W1, DependencyRequirement::REQUIRED, DependencyReady::COMPLETED, ""}).outcome));
}
static void refusals_say_why() {
  WorkloadEngine eng;
  CHECK(isAllow(eng.create(W1, "w", "x", pol()).outcome));
  const auto r = eng.startEpisode(W1, OwnerId(1), O1);
  CHECK(!isAllow(r.outcome));
  CHECK(r.explanation && r.explanation->outcome == r.outcome && !r.explanation->detail.empty());
  Workload w = running();
  Explanation why;
  CHECK(w.completeSuspend(w.generation(), &why) != Outcome::ALLOW);
  CHECK(why.outcome == Outcome::REJECT_NOT_RESUMABLE && !why.detail.empty());
}
template <class Engine>
static Outcome finalizeOn(Engine& eng, WorkloadGeneration gen) {
  if constexpr (requires { eng.finalize(W1, gen); }) return eng.finalize(W1, gen).outcome;
  else return Outcome::UNKNOWN;
}
template <class Engine>
static Outcome failOn(Engine& eng, ExecutionEpisodeId ep) {
  if constexpr (requires { eng.episodeFailed(W1, ep); }) return eng.episodeFailed(W1, ep).outcome;
  else return Outcome::UNKNOWN;
}
template <class Engine>
static Outcome totalOn(Engine& eng, std::uint64_t total) {
  if constexpr (requires { eng.setTotalUnits(W1, total); }) return eng.setTotalUnits(W1, total).outcome;
  else return Outcome::UNKNOWN;
}
static void every_completion_policy_is_reachable() {
  Policy f = pol(); f.completion.kind = CompletionKind::EXPLICIT_FINALIZE;
  WorkloadEngine a;
  (void)engineRunning(a, f);
  CHECK(isAllow(finalizeOn(a, a.snapshot(W1).generation())));
  CHECK(a.snapshot(W1).state() == WorkloadState::COMPLETED);
  Policy u = pol(); u.completion.kind = CompletionKind::ALL_PHASES;
  WorkloadEngine b;
  const auto ep = engineRunning(b, u);
  CHECK(isAllow(totalOn(b, 3)));
  CHECK(isAllow(b.progress(W1, ep, G1, 3, true).outcome));
  CHECK(b.progress(W1, ep, G1, 1, true).outcome == Outcome::REJECT_PROGRESS_DOUBLE_COUNT);
  CHECK(isAllow(b.episodeCompleted(W1, ep).outcome));
  CHECK(isAllow(b.commitCompletion(W1, b.snapshot(W1).generation()).outcome));
}
static void episode_failure_reaches_the_engine() {
  Policy p = pol(); p.restart.kind = RestartKind::ON_KNOWN_FAILURE;
  WorkloadEngine eng;
  const auto ep = engineRunning(eng, p);
  CHECK(isAllow(failOn(eng, ep)));
  CHECK(isAllow(eng.planRestart(W1, "KERNEL_ERROR", eng.snapshot(W1).generation()).outcome));
}

// ---- protocol, worker, transport -------------------------------------------
static std::vector<std::uint8_t> frameOf(MsgType type, std::uint64_t episode = 0, const std::string& payload = {}) {
  Message m; m.type = type; m.episodeId = episode; m.payload = payload;
  std::vector<std::uint8_t> f;
  encodeMessage(m, f);
  return f;
}
struct ScriptPeer : FramePeer {
  std::deque<std::vector<std::uint8_t>> incoming;
  std::vector<std::uint8_t> duringWork;      // delivered to the first look during work
  std::vector<Message> sent;
  bool sendFrame(const std::vector<std::uint8_t>& f) override { sent.push_back(decodeMessage(f.data(), f.size())); return true; }
  bool receiveFrame(std::vector<std::uint8_t>& out, int timeoutMs) override {
    if (timeoutMs == 0) { if (duringWork.empty()) return false; out = std::move(duringWork); duringWork.clear(); return true; }
    if (incoming.empty()) return false;
    out = incoming.front(); incoming.pop_front();
    return true;
  }
  void close() override {}
  std::string describe() const override { return "script"; }
  int count(MsgType t) const { int n = 0; for (const auto& m : sent) n += m.type == t; return n; }
};
static int work(ScriptPeer& p) { return runWorker(&p, cpuReferenceSegment, WorkerId(1), WorkerBootId(1)); }
static void message_with_trailing_bytes() {
  auto f = frameOf(MsgType::PING);
  f.push_back(7);
  bool refused = false;
  try { (void)decodeMessage(f.data(), f.size()); } catch (ProtocolError const&) { refused = true; }
  CHECK(refused);
}
static void worker_survives_a_bad_first_frame() {
  ScriptPeer p;
  p.incoming.push_back({1, 2, 3});
  CHECK(work(p) == 2);
}
static void worker_does_work_that_comes_first() {
  ScriptPeer p;
  p.incoming = {frameOf(MsgType::DISPATCH, 9, "8:0:4"), frameOf(MsgType::SHUTDOWN)};
  CHECK(work(p) == 0);
  CHECK(p.count(MsgType::PROGRESS) == 2);
  CHECK(p.count(MsgType::COMPLETE) == 1);
}
static void worker_stops_when_cancelled() {
  ScriptPeer p;
  p.incoming = {frameOf(MsgType::REGISTER), frameOf(MsgType::DISPATCH, 9, "800:0:4"), frameOf(MsgType::SHUTDOWN)};
  p.duringWork = frameOf(MsgType::CANCEL, 9);
  CHECK(work(p) == 4);
  CHECK(p.count(MsgType::COMPLETE) == 0);
}
static void late_cancel_leaves_the_worker() {
  ScriptPeer p;
  p.incoming = {frameOf(MsgType::REGISTER), frameOf(MsgType::DISPATCH, 9, "4:0:4"), frameOf(MsgType::CANCEL, 9), frameOf(MsgType::DISPATCH, 10, "4:0:4"), frameOf(MsgType::SHUTDOWN)};
  CHECK(work(p) == 0);
  CHECK(p.count(MsgType::COMPLETE) == 2);
}
static void work_descriptor_is_strict() {
  for (const char* bad : {"32x:0:8", " 32:0:8", "-1:0:8", "32:0:8:", "+32:0:8"}) { WorkDescriptor d; d.raw = bad; CHECK(!d.parse()); }
  WorkDescriptor good; good.raw = "32:16:8";
  CHECK(good.parse() && good.total == 32 && good.resumeFrom == 16 && good.chunk == 8);
}
static void worker_ids_differ_between_processes() {
  std::uint64_t ids[2] = {0, 0};
  for (auto& id : ids) {
    std::FILE* child = _popen(("\"\"" + g_self + "\" --worker-id\"").c_str(), "r");
    CHECK(child != nullptr);
    if (!child) return;
    unsigned long long v = 0;
    CHECK(std::fscanf(child, "%llu", &v) == 1);
    CHECK(_pclose(child) == 0);
    id = v;
  }
  CHECK(ids[0] != ids[1]);
}
static void a_timeout_keeps_the_stream() {
  std::unique_ptr<FrameListener> listener(createTcpListener(0));
  CHECK(listener != nullptr);
  if (!listener) return;
  SOCKET s = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  sockaddr_in a{};
  a.sin_family = AF_INET; a.sin_port = htons(listener->boundPort()); a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  CHECK(::connect(s, reinterpret_cast<sockaddr*>(&a), sizeof(a)) == 0);
  std::unique_ptr<FramePeer> peer(listener->accept(-1));
  CHECK(peer != nullptr);
  if (!peer) return;
  const char bytes[] = {0, 0, 0, 3, 'a', 'b', 'c'};
  std::vector<std::uint8_t> f;
  CHECK(::send(s, bytes, 2, 0) == 2);
  CHECK(!peer->receiveFrame(f, 100));
  CHECK(::send(s, bytes + 2, 3, 0) == 3);
  CHECK(!peer->receiveFrame(f, 100));
  CHECK(::send(s, bytes + 5, 2, 0) == 2);
  CHECK(peer->receiveFrame(f, 2000));
  CHECK(f == std::vector<std::uint8_t>({'a', 'b', 'c'}));
  ::closesocket(s);
}
static void a_port_has_one_listener() {
  std::unique_ptr<FrameListener> first(createTcpListener(0));
  CHECK(first != nullptr);
  if (!first) return;
  std::unique_ptr<FrameListener> second(createTcpListener(first->boundPort()));
  CHECK(second == nullptr);
}

// ---- reference adapters ----------------------------------------------------
static void reference_executions_are_separate() {
  ReferenceExecutionFabric ef;
  const ExecutionEpisodeId a(1), b(2);
  CHECK(isAllow(ef.requestExecution(a, "a")));
  CHECK(isAllow(ef.requestExecution(b, "b")));
  CHECK(isAllow(ef.cancelExecution(*ef.currentHandle(a))));
  ExecutionState st = ExecutionState::UNKNOWN;
  CHECK(isAllow(ef.observeExecution(*ef.currentHandle(b), st)));
  CHECK(st == ExecutionState::DISPATCHED);
  CHECK(!isAllow(ef.resumeExecution(*ef.currentHandle(a))));
  // A new attempt fences the former one.
  const auto old = *ef.currentHandle(b);
  CHECK(isAllow(ef.requestExecution(b, "b")));
  ef.reportCompletionForTest(b, old.attemptGeneration);
  bool done = true;
  CHECK(!isAllow(ef.observeCompletion(old, done)));
  CHECK(isAllow(ef.observeCompletion(*ef.currentHandle(b), done)));
  CHECK(!done);
}
static void reference_broker_frees_what_is_held() {
  ReferenceBroker broker;
  ResourceContract c = contract({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""});
  const auto old = *broker.requestGrant(c);
  CHECK(isAllow(c.advanceGeneration(c.generation())));
  const auto now = *broker.requestGrant(c);
  CHECK(isAllow(broker.bindGrant(W1, now)));
  CHECK(!isAllow(broker.bindGrant(W1, old)));
  CHECK(!isAllow(broker.releaseGrant(W1, old)));
  CHECK(isAllow(broker.releaseGrant(W1, now)));
  CHECK(broker.releaseGrant(W1, now) == Outcome::REJECT_RESOURCE_DOUBLE_RELEASE);
}

struct Case { const char* name; void (*run)(); };
#define CASE(name) {#name, name}
static const Case kCases[] = {
  CASE(restart_needs_a_plan),
  CASE(settle_does_not_restart),
  CASE(transition_does_not_restart),
  CASE(refused_restart_uses_no_slot),
  CASE(failed_episode_restarts),
  CASE(failed_workload_can_be_cancelled),
  CASE(failed_episode_reports_nothing),
  CASE(manual_restart),
  CASE(ambiguous_execution_is_no_known_failure),
  CASE(explained_restart_follows_the_kind),
  CASE(recovery_bound_is_enforced),
  CASE(stale_grant_starts_nothing),
  CASE(stale_grant_dispatches_nothing),
  CASE(lost_dependency_starts_nothing),
  CASE(ready_means_ready),
  CASE(nothing_required_is_ready),
  CASE(cancelled_dispatch_is_refused),
  CASE(dispatch_names_an_incarnation),
  CASE(undispatched_episode_has_no_worker_to_lose),
  CASE(settle_keeps_a_started_episode),
  CASE(settle_does_not_resume),
  CASE(episode_ids_are_used_once),
  CASE(stale_owner_starts_nothing),
  CASE(waiting_workload_can_be_cancelled),
  CASE(cancelling_workload_finishes),
  CASE(cancel_first_stops_finalize),
  CASE(refused_completion_changes_nothing),
  CASE(transition_does_not_complete),
  CASE(volatile_units_do_not_complete),
  CASE(required_units_come_from_the_policy),
  CASE(completed_result_outlives_its_worker),
  CASE(terminal_record_is_final),
  CASE(refusals_keep_the_revision),
  CASE(volatile_progress_dies_with_the_worker),
  CASE(restart_from_scratch),
  CASE(suspension_waits_for_durable_state),
  CASE(suspended_worker_reports_nothing),
  CASE(repeated_suspend_request),
  CASE(suspension_keeps_the_loss),
  CASE(suspension_lease_ends),
  CASE(recovered_progress_stays_within_the_total),
  CASE(plan_only_does_not_migrate),
  CASE(migration_waits_for_the_checkpoint),
  CASE(migration_names_an_incarnation),
  CASE(migration_after_a_reload),
  CASE(migration_keeps_the_owner),
  CASE(repeated_migration_request),
  CASE(migrated_episodes_are_distinct),
  CASE(late_stale_grant_displaces_nothing),
  CASE(expired_grant_does_not_bind),
  CASE(grant_for_another_contract),
  CASE(grant_amounts_are_numbers),
  CASE(amount_without_maximum_is_exact),
  CASE(capability_class_has_to_match),
  CASE(nothing_held_nothing_released),
  CASE(impossible_requirements_are_refused),
  CASE(dependency_needs_a_generation),
  CASE(priority_does_not_overflow),
  CASE(critical_work_is_not_preempted),
  CASE(trailing_bytes_are_refused),
  CASE(reload_keeps_identities),
  CASE(impossible_counts_are_refused),
  CASE(store_lists_only_its_records),
  CASE(store_refuses_a_foreign_record),
  CASE(failed_save_keeps_the_old_record),
  CASE(unsaved_change_is_not_reported),
  CASE(coordinator_restart_keeps_workloads),
  CASE(damaged_record_is_not_replaced),
  CASE(stale_policy_is_refused),
  CASE(terminal_workload_takes_no_edits),
  CASE(workload_needs_an_identity),
  CASE(refusals_say_why),
  CASE(every_completion_policy_is_reachable),
  CASE(episode_failure_reaches_the_engine),
  CASE(message_with_trailing_bytes),
  CASE(worker_survives_a_bad_first_frame),
  CASE(worker_does_work_that_comes_first),
  CASE(worker_stops_when_cancelled),
  CASE(late_cancel_leaves_the_worker),
  CASE(work_descriptor_is_strict),
  CASE(worker_ids_differ_between_processes),
  CASE(a_timeout_keeps_the_stream),
  CASE(a_port_has_one_listener),
  CASE(reference_executions_are_separate),
  CASE(reference_broker_frees_what_is_held),
};

int main(int argc, char** argv) {
  if (argc == 2 && std::strcmp(argv[1], "--worker-id") == 0) {
    std::printf("%llu\n", static_cast<unsigned long long>(freshWorkerId().toU64()));
    return 0;
  }
  char self[1024];
  const DWORD length = GetModuleFileNameA(nullptr, self, sizeof(self));
  g_self.assign(self, length);
  const char* only = argc == 3 && std::strcmp(argv[1], "--only") == 0 ? argv[2] : nullptr;
  int ran = 0;
  for (const Case& c : kCases) {
    if (only && std::strcmp(only, c.name) != 0) continue;
    ++ran;
    std::printf("%s\n", c.name);
    std::fflush(stdout);
    c.run();
  }
  std::printf("wf_contract: %d cases, %d failed checks\n", ran, g_failed);
  return ran > 0 && g_failed == 0 ? 0 : 1;
}
