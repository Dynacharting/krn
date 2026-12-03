#include <algorithm>
#include "krn/nodes/Switch.hpp"
#include "krn/nodes/NodeEnv.hpp"
#include "krn/util/Logger.hpp"

#include <cmath>
#include <exception>
#include <functional>
#include <optional>

namespace krn {

Switch::Switch(expr::Compiled selector,
               std::vector<std::shared_ptr<INode>> cases,
               std::shared_ptr<INode> defaultBranch)
  : sel_(std::move(selector)),
    cases_(std::move(cases)),
    default_(std::move(defaultBranch)) {
  auto note = [this](const std::shared_ptr<INode>& b) {
    if (b && b->readsBehindClock()) anyBranchReadsBehindClock_ = true;
    if (b && !b->withholdsValue()) allBranchesWithhold_ = false;
    if (b && b->samplesAtClock()) {
      anyBranchSamplesAtClock_ = true;
      if (b->bindAdvancesClock()) anyBoundBranchAdvancesClock_ = true;
    }
  };
  for (const auto& c : cases_) note(c);
  note(default_);
  coldSilence_.assign(cases_.size() + 1, 0);
}

std::shared_ptr<INode> Switch::route(const StreamValue& sv, bool* markCold) {
  *markCold = false;
  if (stopping_.load(std::memory_order_acquire)) return {};

  // The branch slot the value goes to: a case index, cases_.size() for the
  // default, or none (selector threw: dropped).
  std::optional<std::size_t> slot;
  try {
    const long idx = std::lround(sel_(nodes::envFromValue(sv)));
    slot = (idx >= 0 && static_cast<std::size_t>(idx) < coldSilence_.size() - 1)
               ? static_cast<std::size_t>(idx)
               : coldSilence_.size() - 1;
  } catch (const std::exception& ex) {
    krn::util::logger().log(krn::util::LogLevel::Error,
                            "switch.selector_exception",
                            {{"symbol", sv.symbol}, {"err", ex.what()}});
    // selector threw -> drop
  }

  std::lock_guard<std::mutex> lk(mx_);
  if (cases_.empty() && !default_) return {};   // shut down
  std::shared_ptr<INode> branch;
  if (slot) branch = (*slot < cases_.size()) ? cases_[*slot] : default_;
  // ENC-1902: a cold value leaves a silence on every branch it does not
  // reach; the value a branch receives next carries any it has as a cold bit.
  for (std::size_t b = 0; b < coldSilence_.size(); ++b) {
    if (branch && slot && b == *slot) continue;
    if (!sv.warm) {
      coldSilence_[b] = 1;
      if (answered_) unproven_ = true;   // see Filter.hpp: after a satisfied read
    }
  }
  if (branch && slot) {
    *markCold = coldSilence_[*slot] != 0;
    coldSilence_[*slot] = 0;
  }
  return branch;  // null if no default -> drop
}

std::optional<bool> Switch::warmupSatisfied() const noexcept {
  std::lock_guard<std::mutex> lk(mx_);
  // Only a branch that exists has a downstream to be silent in (a missing
  // default's slot drops in fill and live alike).
  if (unproven_) return false;
  for (std::size_t b = 0; b < coldSilence_.size(); ++b) {
    const bool exists = b < cases_.size() ? cases_[b] != nullptr : default_ != nullptr;
    if (exists && coldSilence_[b]) return false;
  }
  answered_ = true;
  return true;
}

namespace {
StreamValue coldCopy(const StreamValue& sv) {
  StreamValue out = sv;
  out.warm = false;
  return out;
}
} // namespace

void Switch::onValue(const StreamValue& sv) {
  bool markCold = false;
  auto branch = route(sv, &markCold);
  if (!branch) return;
  if (markCold) branch->onValue(coldCopy(sv));
  else          branch->onValue(sv);  // the original value, unchanged
}

// ENC-1850: the selector is evaluated here, on the clock's thread, and gives
// the branch `onValue` would have given at delivery (it reads only `sv`). A
// pull branch is bound now, where the store is coherent with the clock; a push
// branch's value travels with it, so its `onValue` is deferred with the clock.
// ENC-1841: called once, at build, by a bucketing clock above this Switch.
void Switch::declareAsOfLookback(const AsOfDemand& demand) {
  std::vector<std::shared_ptr<INode>> branches;
  {
    std::lock_guard<std::mutex> lk(mx_);
    branches = cases_;
    branches.push_back(default_);
  }
  for (auto& b : branches)
    if (b && b->samplesAtClock()) b->declareAsOfLookback(demand);
}

std::int64_t Switch::asOfChangedUntil(std::int64_t sinceNs) {
  std::vector<std::shared_ptr<INode>> branches;
  {
    std::lock_guard<std::mutex> lk(mx_);
    branches = cases_;
    branches.push_back(default_);
  }
  std::int64_t until = sinceNs;
  for (auto& b : branches)
    if (b && b->samplesAtClock()) until = std::max(until, b->asOfChangedUntil(sinceNs));
  return until;
}

std::function<void()> Switch::bindAtClock(const StreamValue& clock) {
  bool markCold = false;
  auto branch = route(clock, &markCold);
  if (!branch) return {};
  // ENC-1902: a pulled sample carries its clock's bit, so a cold clock marks it.
  StreamValue c = markCold ? coldCopy(clock) : clock;
  if (branch->samplesAtClock()) return branch->bindAtClock(c);
  return [branch = std::move(branch), c = std::move(c)]() { branch->onValue(c); };
}

void Switch::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);

  std::vector<std::shared_ptr<INode>> branches;
  std::shared_ptr<INode> def;
  {
    std::lock_guard<std::mutex> lk(mx_);
    branches.swap(cases_);
    def.swap(default_);
  }
  for (auto& b : branches)
    if (b) b->shutdown();
  if (def) def->shutdown();
}

std::size_t Switch::caseCount() const noexcept {
  std::lock_guard<std::mutex> lk(mx_);
  return cases_.size();
}

} // namespace krn
