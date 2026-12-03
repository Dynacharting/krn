#include <algorithm>
#include "krn/nodes/Tee.hpp"
#include "krn/nodes/DeliveryBatch.hpp"

#include <functional>

namespace krn {

Tee::Tee(std::vector<std::shared_ptr<INode>> outputs, Outputs ownership)
  : ownsOutputs_(ownership == Outputs::Owned),
    outputs_(std::move(outputs)) {
  for (const auto& o : outputs_) {
    if (o && o->readsBehindClock()) anyOutputReadsBehindClock_ = true;
    if (o && !o->withholdsValue()) allOutputsWithhold_ = false;
    if (o && o->samplesAtClock()) {
      anyOutputSamplesAtClock_ = true;
      if (o->bindAdvancesClock()) anyBoundOutputAdvancesClock_ = true;
    }
  }
}

// ENC-1848: the same forward as `CompositeRoot::bindAtClock`. A pull output is
// bound on the clock's thread, where the store is coherent with the clock; a
// push output's value travels with it, so its `onValue` is deferred with the
// clock value. The deliveries run in output order, as `onValue` would.
// ENC-1841: called once, at build, by a bucketing clock above this Tee.
void Tee::declareAsOfLookback(const AsOfDemand& demand) {
  std::vector<std::shared_ptr<INode>> outs;
  {
    std::lock_guard<std::mutex> lk(mx_);
    outs = outputs_;
  }
  for (auto& o : outs)
    if (o && o->samplesAtClock()) o->declareAsOfLookback(demand);
}

std::int64_t Tee::asOfChangedUntil(std::int64_t sinceNs) {
  std::vector<std::shared_ptr<INode>> outs;
  {
    std::lock_guard<std::mutex> lk(mx_);
    outs = outputs_;
  }
  std::int64_t until = sinceNs;
  for (auto& o : outs)
    if (o && o->samplesAtClock()) until = std::max(until, o->asOfChangedUntil(sinceNs));
  return until;
}

std::function<void()> Tee::bindAtClock(const StreamValue& clock) {
  if (stopping_.load(std::memory_order_acquire)) return {};
  std::vector<std::shared_ptr<INode>> outs;
  {
    std::lock_guard<std::mutex> lk(mx_);
    outs = outputs_;
  }
  std::vector<std::function<void()>> steps;
  steps.reserve(outs.size());
  for (auto& o : outs) {
    if (!o) continue;
    if (o->samplesAtClock()) {
      if (auto deliver = o->bindAtClock(clock)) steps.push_back(std::move(deliver));
    } else {
      steps.push_back([o, clock]() { o->onValue(clock); });
    }
  }
  if (steps.empty()) return {};
  return [steps = std::move(steps)]() {
    DeliveryBatch batch;   // ENC-1939: one clock value fanned out is one update
    for (auto& s : steps) s();
  };
}

void Tee::onValue(const StreamValue& sv) {
  // Early-out on stopping_ is an optimization; correctness is guaranteed by the
  // mutex snapshot below: if shutdown() races, we observe an emptied vector.
  if (stopping_.load(std::memory_order_acquire)) return;

  // Snapshot the outputs under the lock, then forward outside it so the mutex
  // is never held during a downstream onValue() (matches Aggregate/Worker).
  std::vector<std::shared_ptr<INode>> outs;
  {
    std::lock_guard<std::mutex> lk(mx_);
    outs = outputs_;
  }

  // Each output receives the same value, unchanged — this is the fan-out.
  // ENC-1939: inside one batch, so a join below that every output reaches
  // emits once, after all of them (krn/nodes/DeliveryBatch.hpp).
  DeliveryBatch batch;
  for (const auto& o : outs) {
    if (o) o->onValue(sv);
  }
}

void Tee::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);

  std::vector<std::shared_ptr<INode>> outs;
  {
    std::lock_guard<std::mutex> lk(mx_);
    outs.swap(outputs_);
  }

  // Borrowed outputs (ENC-1837) are released, never shut down: their owners
  // tear them down.
  if (!ownsOutputs_) return;

  // Propagate to exclusively-owned outputs outside the lock. shutdown() is
  // noexcept and idempotent on every node, so this is safe even when an
  // external keepAlive list also shuts these nodes down.
  for (auto& o : outs) {
    if (o) o->shutdown();
  }
}

std::size_t Tee::size() const noexcept {
  std::lock_guard<std::mutex> lk(mx_);
  return outputs_.size();
}

} // namespace krn
