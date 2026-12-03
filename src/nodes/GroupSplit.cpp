#include <algorithm>
#include "krn/nodes/GroupSplit.hpp"
#include "krn/util/Logger.hpp"

#include <exception>
#include <functional>

namespace krn {

GroupSplit::GroupSplit(Factory makeChild, bool deliverToChild, ChildClock childClock)
  : deliverToChild_(deliverToChild), childClock_(childClock) {
  if (makeChild)
    makeChild_ = [f = std::move(makeChild)](const std::string& k) {
      return std::pair<std::shared_ptr<INode>, WarmthProbe>{f(k), WarmthProbe{}};
    };
}

GroupSplit::GroupSplit(ProbedFactory makeChild, bool deliverToChild, ChildClock childClock)
  : makeChild_(std::move(makeChild)), deliverToChild_(deliverToChild),
    childClock_(childClock) {}

// ENC-1902: see GroupSplit.hpp.
std::optional<bool> GroupSplit::warmupSatisfied() const noexcept {
  std::shared_lock lk(mx_);
  if (unproven_) return false;
  for (const auto& [_, probe] : probes_) {
    if (!probe) continue;
    try {
      if (!probe()) return false;
    } catch (...) {
      return false;
    }
  }
  answered_.store(true, std::memory_order_release);
  return true;
}

void GroupSplit::onValue(const StreamValue& sv) {
  auto child = childFor(sv.symbol);
  // ENC-1822: a self-clocked child was only to be materialized for this key.
  if (child && deliverToChild_) child->onValue(sv);
}

// ENC-1850: called only when `samplesAtClock()`, i.e. the child is delivered
// to and samples at the clock. The key's child is found (or built) here, on the
// clock's thread, and bound now. A factory that throws here is logged and binds
// nothing: this runs inline on the ingress thread, where a throw would unwind
// into the Dispatcher (or the timer's clock) rather than a pool task.
std::function<void()> GroupSplit::bindAtClock(const StreamValue& clock) {
  std::shared_ptr<INode> child;
  try {
    child = childFor(clock.symbol);
  } catch (const std::exception& ex) {
    krn::util::logger().log(krn::util::LogLevel::Error,
      "GroupSplit: child build failed at the clock",
      {{"symbol", clock.symbol}, {"err", ex.what()}});
    return {};
  }
  if (!child) return {};
  if (child->samplesAtClock()) return child->bindAtClock(clock);
  return [child = std::move(child), clock]() { child->onValue(clock); };
}

std::shared_ptr<INode> GroupSplit::childFor(const std::string& symbol) {
  if (!makeChild_) return {};

  // Fast path: shared_lock for the common case (symbol already exists)
  std::shared_ptr<INode> child;
  {
    std::shared_lock lk(mx_);
    auto it = children_.find(symbol);
    if (it != children_.end()) {
      child = it->second;
    }
  }

  // Slow path: upgrade to unique_lock for first-time symbol insertion
  if (!child) {
    std::unique_lock lk(mx_);
    // ENC-1833: a value queued before teardown can arrive after shutdown()
    // cleared children_. Building a child then would subscribe a Listener
    // nothing will ever shut down. The flag is read under the same exclusive
    // lock that builds children and that shutdown() sets it under, so no child
    // is built once shutdown() holds mx_. A child built just before that is in
    // children_ and is shut down by that same shutdown().
    if (stopping_) return {};
    // Double-check under exclusive lock
    auto [it, inserted] = children_.emplace(symbol, nullptr);
    if (inserted) {
      if (children_.size() > MAX_CHILDREN) {
        children_.erase(it);
        krn::util::logger().log(krn::util::LogLevel::Warn,
          "GroupSplit: max children reached",
          {{"symbol", symbol}});
        return {};
      }
      WarmthProbe probe;
      try {
        auto built = makeChild_(symbol);
        it->second = std::move(built.first);
        probe      = std::move(built.second);
      } catch (...) {
        // If makeChild_ throws, remove the nullptr entry so the symbol
        // can be retried on the next call rather than being permanently null.
        children_.erase(it);
        throw;
      }
      if (!it->second) {
        children_.erase(it);
        return {};
      }
      // ENC-1902: a child built after the ledger was read is unproven.
      if (answered_.load(std::memory_order_acquire)) unproven_ = true;
      probes_[symbol] = std::move(probe);
      // ENC-1841: a clock above this split declared an as-of lookback before
      // any key's child existed; each child gets it as it is built.
      // (mx_ is held exclusively here.)
      // ENC-1843: the declaration may be refused (the Dispatcher's lookback
      // gate). Then this key gets no child, as when the factory throws: the
      // half-built child is torn down and the refusal reaches the caller
      // (`bindAtClock` logs it and binds nothing).
      if (asOfDemand_ && it->second->samplesAtClock()) {
        try {
          it->second->declareAsOfLookback(*asOfDemand_);
        } catch (...) {
          auto built = std::move(it->second);
          children_.erase(it);
          probes_.erase(symbol);
          built->shutdown();
          throw;
        }
      }
    }
    child = it->second;
  }
  return child;
}

// ENC-1841: the max over the children built so far (a key with no child has
// nothing to re-sample).
std::int64_t GroupSplit::asOfChangedUntil(std::int64_t sinceNs) {
  std::vector<std::shared_ptr<INode>> kids;
  {
    std::shared_lock lk(mx_);
    kids.reserve(children_.size());
    for (auto& [_, c] : children_) kids.push_back(c);
  }
  std::int64_t until = sinceNs;
  for (auto& c : kids)
    if (c && c->samplesAtClock()) until = std::max(until, c->asOfChangedUntil(sinceNs));
  return until;
}

void GroupSplit::shutdown() noexcept {
  std::unique_lock lk(mx_);
  stopping_ = true;
  for (auto& [_, node] : children_) {
    if (node) node->shutdown();
  }
  children_.clear();
  probes_.clear();
}

} // namespace krn
