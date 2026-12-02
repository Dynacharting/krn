#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"

#include <stdexcept>
#include <utility>

namespace krn {

AtomicAccessor::AtomicAccessor(std::string symbol,
                               std::string field,
                               AtomicStore* store,
                               std::shared_ptr<INode> downstream,
                               WarmGate derivedWarm)
  : symbol_(std::move(symbol))
  , field_(std::move(field))
  , store_(store)
  , derivedWarm_(std::move(derivedWarm))
  , downstream_(std::move(downstream))
{
  // ENC-1627. Declare this pull read to the store, so a Dispatcher with
  // `util::Config::storeWriteElision` on keeps writing the key. Refused only
  // when the store's read set is sealed (an eliding Dispatcher has started
  // ingesting) and nobody declared this key before that: the node would
  // otherwise read a key elision has never written. Thrown from here so every
  // builder refuses the same way; `tree::buildForRequest` unwinds the partial
  // build. With the setting off the set is never sealed and this cannot throw.
  if (store_ && !store_->declareRead(symbol_, field_)) {
    throw std::runtime_error(
        "AtomicAccessor: (" + symbol_ + ", " + field_ + ") is not a declared pull read and "
        "storeWriteElision has sealed the store's read set; with elision on, every pull "
        "read must be built before the first tick");
  }
}

// ENC-1335 / SPEC specs/2026-09-20-krn-join-correctness D3 (the pull half).
//
// THE SAMPLE IS TAKEN HERE, AND THE DELIVERY IS WHAT GETS DEFERRED. The caller
// runs this on the clock's own thread — for a `Dispatcher`-driven chain that is
// the ingress thread, one statement after the tick's atomics were written into
// the store — and posts the returned closure to its executor. Before this, the
// whole of `onValue` ran on the executor, so the `get()` below observed the
// store at the moment a pool worker happened to reach it: ticks n+1, n+2 … had
// already overwritten it. See `INode::samplesAtClock` for the measurement.
//
// `onValue` is now the degenerate case of the same operation — bind and run in
// one step — so there is exactly one copy of the sampling logic and the
// synchronous path cannot drift from the deferred one.
std::function<void()> AtomicAccessor::bindAtClock(const StreamValue& clock) {
  // Early-out on stopping_ is an optimization; correctness is guaranteed by
  // the mutex: if shutdown() races, the lock ensures we see downstream_==nullptr.
  if (stopping_.load(std::memory_order_acquire)) return {};
  if (!store_) return {};

  // First check AtomicStore for the field, AS OF THE CLOCK'S EVENT TIME
  // (ENC-1841, chart-fill D-g): a bar reads each field as of its own last
  // event, so a straggler's field never leaks into a later bar and a re-fired
  // bar never reads a newer one. Only when a bucketing clock declared a
  // lookback to this node; otherwise, or for an untimed clock, exactly `get`.
  bool known = false;
  const bool asOf = asOf_.load(std::memory_order_acquire);
  auto opt = asOf ? store_->getAsOf(symbol_, field_, clock.eventTimeNs, &known)
                  : store_->get(symbol_, field_);

  // If not found in the store, try connector-registered namespace providers.
  // A key the store HAS but that had no value yet at this time is an answer
  // ("nothing then"), not a miss: no provider may fill it in.
  //
  // ENC-1844: asked as of the same time the store was — the clock's event
  // time, a bar's own last event, re-fires included — when the provider
  // implements an as-of resolve. Otherwise (no as-of read, an untimed clock,
  // or a provider without one) exactly `tryResolve`, as before.
  if (!opt.has_value() && !known) {
    auto resolved = asOf ? AtomicProviderRegistry::tryResolveAsOf(symbol_, field_,
                                                                  clock.eventTimeNs)
                         : AtomicProviderRegistry::tryResolve(symbol_, field_);
    if (resolved.has_value()) {
      opt = resolved.value();
    }
  }

  // Nothing to deliver. An EMPTY closure says "sampled, nothing to emit" — it
  // must never be read as "did not sample", or the caller re-reads the store
  // later and emits a value this tick had no business producing.
  if (!opt.has_value()) return {};

  std::shared_ptr<INode> ds;
  {
    std::lock_guard<std::mutex> lk(mx_);
    ds = downstream_;
  }
  if (!ds) return {};

  // ENC-1839: as warm as the clock, and only when the key's value then was
  // (a computer's key: once that computer's declared warm-up was met).
  const bool warm = clock.warm && derivedWarm_ &&
                    derivedWarm_(symbol_, field_, clock.eventTimeNs);

  // ENC-1280: an AtomicAccessor is clocked by its upstream, which for the
  // ENC-101 canonical pattern may be a BucketTime pulse. Sampling happens
  // in the bucket that pulse closed, so inherit its identity (SPEC D9).
  //
  // The downstream is captured STRONGLY, exactly as `Listener::onValue`'s own
  // strand post captures its downstream: a closure already queued when the DAG
  // is torn down still delivers, and every node's `onValue` is a no-op once it
  // has been shut down.
  return [ds = std::move(ds),
          // ENC-1760: sampled at the clock's event, so dated by it.
          // ENC-1834: and for the clock's keys, as for its bucket.
          out = StreamValue{ symbol_, opt.value(), clock.bucketStartMs,
                             clock.eventTimeNs, 0, clock.keys, warm }]() {
    ds->onValue(out);
  };
}

void AtomicAccessor::onValue(const StreamValue& sv) {
  if (auto deliver = bindAtClock(sv)) deliver();
}

void AtomicAccessor::declareAsOfLookback(const AsOfDemand& demand) {
  if (!store_ || demand.lookbackNs < 0) return;
  {
    // ENC-1870: under mx_, so a declaration and `shutdown` never cross: one
    // made after shutdown is not made at all (nothing would withdraw it).
    std::lock_guard<std::mutex> lk(mx_);
    if (stopping_.load(std::memory_order_acquire)) return;
    lookbacks_.reserve(lookbacks_.size() + 1);   // a throw here leaves nothing declared
    // ENC-1871: kept back to the clock's floor when it names one.
    store_->declareLookback(symbol_, field_, demand.lookbackNs, demand.floor);
    lookbacks_.emplace_back(demand.lookbackNs, demand.floor);
  }
  if (demand.watcher) store_->watchVersions(symbol_, field_, demand.watcher);
  asOf_.store(true, std::memory_order_release);
}

void AtomicAccessor::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
  std::vector<std::pair<std::int64_t, std::shared_ptr<const AsOfFloor>>> declared;
  {
    std::lock_guard<std::mutex> lk(mx_);
    downstream_.reset();
    declared.swap(lookbacks_);
  }
  // ENC-1870: withdraw this node's as-of declarations, so the key collapses
  // back to one latest-arrival slot once no live declarer remains.
  for (const auto& [ns, floor] : declared) {
    try {
      store_->withdrawLookback(symbol_, field_, ns, floor);
    } catch (...) {
      // noexcept: an allocation failure here leaves the declaration in place
      // (the ENC-1841 behaviour), never terminates.
    }
  }
}

// ENC-1764: see AtomicAccessor.hpp. Store first, then provider — the order
// bindAtClock reads in.
std::optional<bool> AtomicAccessor::warmupSatisfied() const noexcept {
  try {
    if (store_ && store_->get(symbol_, field_).has_value()) return true;
    return AtomicProviderRegistry::tryResolve(symbol_, field_).has_value();
  } catch (...) {
    return false;
  }
}

} // namespace krn
