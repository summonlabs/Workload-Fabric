#include "workload_fabric/priority.hpp"
#include <algorithm>
#include <cstdint>
#include <limits>

namespace wf {
namespace {
inline constexpr const char* kTier[] = {"LOWEST","LOW","NORMAL","HIGH","CRITICAL","SYSTEM"};
int saturate(std::int64_t v) noexcept {
  return static_cast<int>(std::clamp<std::int64_t>(v, std::numeric_limits<int>::min(), std::numeric_limits<int>::max()));
}
}  // namespace

std::string_view priorityTierName(PriorityTier t) noexcept {
  auto i = static_cast<std::size_t>(t);
  return i < 6 ? kTier[i] : "INVALID";
}

void Priority::setBase(PriorityClass cls, PriorityTier tier, int priority) noexcept {
  cls_ = cls;
  baseTier_ = tier;
  baseValue_ = priority;
  gen_ = next(gen_);
}
void Priority::promote(int delta) noexcept {
  if (delta <= 0) return;
  promotion_ = saturate(std::int64_t{promotion_} + delta);
  gen_ = next(gen_);
}
void Priority::demote(int delta) noexcept {
  if (delta <= 0) return;
  promotion_ = saturate(std::int64_t{promotion_} - delta);
  gen_ = next(gen_);
}
void Priority::markStarved() noexcept { starved_ = true; gen_ = next(gen_); }

int Priority::effectiveValue() const noexcept {
  std::int64_t v = std::int64_t{baseValue_} + promotion_;
  if (starved_) v += 1000;  // starvation protection: deterministic large boost
  return saturate(v);
}

}  // namespace wf
