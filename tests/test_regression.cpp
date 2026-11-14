// Regression test: once its worker is declared lost, an episode's late progress
// and completion reports are refused, so they cannot advance the workload's
// authoritative progress or satisfy its completion criteria.
#include "test_framework.hpp"
#include "workload_fabric/workload.hpp"

using namespace wf;

static Workload readyWorkload(WorkloadId id) {
  Workload w = Workload::create(id, "w" + std::to_string(id.toU64()), "compute");
  Policy p;
  p.restart.kind = RestartKind::ALWAYS_WITH_LIMIT;
  p.restart.maxRestarts = 2;
  p.completion.kind = CompletionKind::SINGLE_RESULT;
  p.generation = PolicyGeneration::fromU64(1);
  w.setPolicyForTest(p);
  w.contract().setIdForTest(ResourceContractId(10));
  w.contract().add({ResourceKind::ACCELERATOR_COUNT, NeedLevel::REQUIRED, 1, 0, ""});
  w.contract().applyGrant({ResourceContractId(10), ResourceContractGeneration::fromU64(w.contract().generation().toU64()), GrantStatus::GRANTED, {{ResourceKind::ACCELERATOR_COUNT, 1, "gpu0"}}, false});
  return w;
}

int main() {
  CASE("lost-episode-reports");
  Workload w = readyWorkload(WorkloadId(1));
  CHECK_EQ(w.transition(WorkloadState::VALIDATING, WorkloadGeneration::fromU64(1), "v"), Outcome::ALLOW);
  CHECK_EQ(w.settle(WorkloadGeneration::fromU64(1)), Outcome::ALLOW);
  CHECK_EQ(w.startEpisode(ExecutionEpisodeId(100), OwnerId(1), OwnerGeneration::fromU64(1), true), Outcome::ALLOW);
  const WorkloadGeneration g = w.generation();
  CHECK_EQ(w.admitDispatch(ExecutionEpisodeId(100), WorkerId(1), WorkerBootId(50)), Outcome::ALLOW);
  CHECK_EQ(w.reportProgress(ExecutionEpisodeId(100), ExecutionEpisodeGeneration::fromU64(1), 5, true), Outcome::ALLOW);
  CHECK_EQ(w.onWorkerLost(WorkerId(1), WorkerBootId(50), g), Outcome::ALLOW);
  CHECK(w.state() == WorkloadState::RECOVERING);

  // Late reports from the lost incarnation's episode are refused...
  CHECK(w.reportProgress(ExecutionEpisodeId(100), ExecutionEpisodeGeneration::fromU64(1), 7, true) != Outcome::ALLOW);
  CHECK_EQ(w.progress().completed, 5U);
  CHECK(w.markEpisodeCompleted(ExecutionEpisodeId(100)) != Outcome::ALLOW);
  // ...so they cannot complete the workload.
  CHECK(w.commitCompletion(w.generation()) != Outcome::ALLOW);
  CHECK(w.state() != WorkloadState::COMPLETED);

  // The restarted episode carries the durable progress forward and completes.
  CHECK_EQ(w.planRestart(g, "WORKER_LOSS"), Outcome::ALLOW);
  CHECK_EQ(w.startEpisode(ExecutionEpisodeId(101), OwnerId(1), OwnerGeneration::fromU64(1), true), Outcome::ALLOW);
  const WorkloadGeneration g2 = w.generation();
  CHECK_EQ(w.admitDispatch(ExecutionEpisodeId(101), WorkerId(1), WorkerBootId(51)), Outcome::ALLOW);
  CHECK_EQ(w.reportProgress(ExecutionEpisodeId(101), ExecutionEpisodeGeneration::fromU64(1), 3, true), Outcome::ALLOW);
  CHECK_EQ(w.progress().completed, 8U);
  CHECK_EQ(w.markEpisodeCompleted(ExecutionEpisodeId(101)), Outcome::ALLOW);
  CHECK_EQ(w.commitCompletion(g2), Outcome::ALLOW);
  CHECK(w.state() == WorkloadState::COMPLETED);
  TEST_MAIN_END();
}
