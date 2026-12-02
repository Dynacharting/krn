#include <algorithm>
#include "krn/nodes/Switch.hpp"
#include "krn/nodes/NodeEnv.hpp"
#include "krn/util/Logger.hpp"

#include <cmath>
#include <exception>
#include <functional>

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
}

std::shared_ptr<INode> Switch::route(const StreamValue& sv) {
  if (stopping_.load(std::memory_order_acquire)) return {};

  double s;
  try {
    s = sel_(nodes::envFromValue(sv));
  } catch (const std::exception& ex) {
    krn::util::logger().log(krn::util::LogLevel::Error,
                            "switch.selector_exception",
                            {{"symbol", sv.symbol}, {"err", ex.what()}});
    return {};  // selector threw -> drop
  }

  const long idx = std::lround(s);

  std::lock_guard<std::mutex> lk(mx_);
  if (idx >= 0 && static_cast<std::size_t>(idx) < cases_.size())
    return cases_[static_cast<std::size_t>(idx)];
  return default_;  // null if no default -> drop
}

void Switch::onValue(const StreamValue& sv) {
  if (auto branch = route(sv)) branch->onValue(sv);  // the original value, unchanged
}

// ENC-1850: the selector is evaluated here, on the clock's thread, and gives
// the branch `onValue` would have given at delivery (it reads only `sv`). A
// pull branch is bound now, where the store is coherent with the clock; a push
// branch's value travels with it, so its `onValue` is deferred with the clock.
// ENC-1841: called once, at build, by a bucketing clock above this Switch.
void Switch::declareAsOfLookback(std::int64_t lookbackNs) {
  std::vector<std::shared_ptr<INode>> branches;
  {
    std::lock_guard<std::mutex> lk(mx_);
    branches = cases_;
    branches.push_back(default_);
  }
  for (auto& b : branches)
    if (b && b->samplesAtClock()) b->declareAsOfLookback(lookbackNs);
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
  auto branch = route(clock);
  if (!branch) return {};
  if (branch->samplesAtClock()) return branch->bindAtClock(clock);
  return [branch = std::move(branch), clock]() { branch->onValue(clock); };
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
