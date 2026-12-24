#include "workload_fabric/resource.hpp"
#include <cmath>

namespace wf {

namespace {
inline constexpr const char* kNeed[] = {"REQUIRED","PREFERRED","OPTIONAL","PROHIBITED"};
inline constexpr const char* kKind[] = {
  "ACCELERATOR_COUNT","ACCELERATOR_CAPABILITY_CLASS","DEVICE_MEMORY","HOST_MEMORY","PINNED_MEMORY","CPU_CAPACITY",
  "STORAGE","TRANSFER_BANDWIDTH","NETWORK_REQUIREMENT","MODEL_RESIDENCY","LOCALITY_CONSTRAINT",
  "EXECUTION_CONCURRENCY","DEADLINE_SLO_CLASS","MAX_RESTART_COUNT","MAX_RECOVERY_DURATION",
  "CHECKPOINT_REQUIREMENT","MIGRATION_ELIGIBILITY"};

bool requirementValid(const ResourceRequirement& r) noexcept {
  return r.kind <= ResourceKind::MIGRATION_ELIGIBILITY && r.level <= NeedLevel::PROHIBITED &&
      std::isfinite(r.minValue) && std::isfinite(r.maxValue) && r.minValue >= 0.0 && r.maxValue >= 0.0 &&
      (r.maxValue == 0.0 || r.maxValue >= r.minValue);
}
// These dimensions are described by the spec string, not by an amount.
bool descriptive(ResourceKind k) noexcept {
  return k == ResourceKind::ACCELERATOR_CAPABILITY_CLASS || k == ResourceKind::NETWORK_REQUIREMENT ||
      k == ResourceKind::MODEL_RESIDENCY || k == ResourceKind::LOCALITY_CONSTRAINT;
}
inline constexpr const char* kGrant[] = {"REQUESTED","GRANTED","BOUND","RELEASED","STALE","EXPIRED"};
}  // namespace

std::string_view needLevelName(NeedLevel l) noexcept {
  auto i = static_cast<std::size_t>(l);
  return i < 4 ? kNeed[i] : "INVALID";
}
std::string_view resourceKindName(ResourceKind k) noexcept {
  auto i = static_cast<std::size_t>(k);
  return i < 17 ? kKind[i] : "INVALID";
}
std::string_view grantStatusName(GrantStatus s) noexcept {
  auto i = static_cast<std::size_t>(s);
  return i < 6 ? kGrant[i] : "INVALID";
}

Outcome ResourceContract::add(ResourceRequirement req) noexcept {
  // PROHIBITED and OPTIONAL can coexist; a PROHIBITED requirement never carries value.
  if (req.level == NeedLevel::PROHIBITED) req.minValue = 0.0, req.maxValue = 0.0;
  if (!requirementValid(req)) return Outcome::REJECT_UNKNOWN;
  for (const auto& existing : reqs_) {
    // Reject silent level changes for the same dimension: a preference never becomes
    // a requirement merely by being added twice.
    if (existing.kind == req.kind && existing.spec == req.spec) return Outcome::REJECT_IMMUTABLE_CONTRACT;
  }
  reqs_.push_back(std::move(req));
  advance();
  return Outcome::ALLOW;
}

Outcome ResourceContract::setRequirements(const std::vector<ResourceRequirement>& reqs) noexcept {
  for (const auto& r : reqs) {
    if (r.level != NeedLevel::REQUIRED && r.level != NeedLevel::PREFERRED &&
        r.level != NeedLevel::OPTIONAL && r.level != NeedLevel::PROHIBITED) return Outcome::REJECT_IMMUTABLE_CONTRACT;
  }
  std::vector<ResourceRequirement> all;
  for (auto r : reqs) {
    if (r.level == NeedLevel::PROHIBITED) r.minValue = 0.0, r.maxValue = 0.0;
    if (!requirementValid(r)) return Outcome::REJECT_UNKNOWN;
    for (const auto& existing : all) if (existing.kind == r.kind && existing.spec == r.spec) return Outcome::REJECT_IMMUTABLE_CONTRACT;
    all.push_back(std::move(r));
  }
  reqs_ = std::move(all);
  advance();
  return Outcome::ALLOW;
}

// Every contract change makes the grant for the former generation stale.
void ResourceContract::advance() noexcept {
  generation_ = next(generation_);
  if (grant_.status == GrantStatus::GRANTED || grant_.status == GrantStatus::BOUND) grant_.status = GrantStatus::STALE;
}

bool ResourceContract::grantLive() const noexcept {
  return (grant_.status == GrantStatus::GRANTED || grant_.status == GrantStatus::BOUND) && !grant_.released &&
      grant_.contractGeneration == generation_;
}

Outcome ResourceContract::applyGrant(ResourceGrant g) noexcept {
  if (id_.valid() && g.contractId != id_) return Outcome::REJECT_CROSS_WORKLOAD;  // a grant for another contract
  if (g.status > GrantStatus::EXPIRED) return Outcome::REJECT_UNKNOWN;
  for (const auto& b : g.bindings) {
    if (b.kind > ResourceKind::MIGRATION_ELIGIBILITY || !std::isfinite(b.amount) || b.amount < 0.0) return Outcome::REJECT_UNKNOWN;
  }
  // Only a grant that was given, and not given back since, binds.
  const bool given = (g.status == GrantStatus::GRANTED || g.status == GrantStatus::BOUND) && !g.released;
  const bool binds = given && g.contractGeneration == generation_;
  if (!binds && grantLive()) return Outcome::REJECT_STALE_RESOURCE_CONTRACT;  // never displaces the grant in force
  if (given && !binds) g.status = GrantStatus::STALE;
  grant_ = std::move(g);
  return Outcome::ALLOW;
}

Outcome ResourceContract::releaseGrant(ResourceContractGeneration expecting) noexcept {
  if (expecting != generation_) return Outcome::REJECT_STALE_RESOURCE_CONTRACT;
  if (grant_.released || grant_.status == GrantStatus::RELEASED || grant_.status == GrantStatus::REQUESTED) return Outcome::REJECT_RESOURCE_DOUBLE_RELEASE;
  grant_.released = true;
  grant_.status = GrantStatus::RELEASED;
  return Outcome::ALLOW;
}

Outcome ResourceContract::advanceGeneration(ResourceContractGeneration expecting) noexcept {
  if (expecting != generation_) return Outcome::REJECT_STALE_RESOURCE_CONTRACT;
  advance();
  return Outcome::ALLOW;
}

bool ResourceContract::meets(const ResourceRequirement& req) const noexcept {
  if (!grantLive()) return false;
  for (const auto& b : grant_.bindings) {
    if (b.kind != req.kind || !req.satisfies(b.amount)) continue;
    if (descriptive(req.kind) && !req.spec.empty() && b.qualifier != req.spec) continue;
    return true;
  }
  return false;
}

bool ResourceContract::satisfied() const noexcept {
  // A stale/expired/released grant never satisfies the current contract generation.
  if (firstUnsatisfiedRequired()) return false;
  // PROHIBITED resources must have no binding.
  if (!grantLive()) return true;
  for (const auto& req : reqs_) {
    if (req.level != NeedLevel::PROHIBITED) continue;
    for (const auto& b : grant_.bindings) {
      if (b.kind != req.kind || b.amount <= 0.0) continue;
      if (descriptive(req.kind) && !req.spec.empty() && b.qualifier != req.spec) continue;
      return false;
    }
  }
  return true;
}

std::optional<ResourceRequirement> ResourceContract::firstUnsatisfiedRequired() const noexcept {
  for (const auto& req : reqs_) {
    if (req.level == NeedLevel::REQUIRED && !meets(req)) return req;
  }
  return std::nullopt;
}

}  // namespace wf
