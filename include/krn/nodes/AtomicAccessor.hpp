#pragma once
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include "krn/nodes/INode.hpp"
#include "krn/AtomicStore.hpp"

namespace krn {

class AtomicAccessor final : public INode {
public:
  AtomicAccessor(std::string symbol,
                 std::string field,
                 AtomicStore* store,
                 std::shared_ptr<INode> downstream);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  // ENC-1335. See the contract on `INode::samplesAtClock`. This node's output
  // is read from the `AtomicStore` and has nothing to do with the value handed
  // to it, so the read must happen at the clock.
  bool samplesAtClock() const noexcept override { return true; }
  std::function<void()> bindAtClock(const StreamValue& clock) override;

  // ENC-1841: the sample is taken as of the clock's event time, so the store
  // keeps this key's versions back as far as the clock asks.
  void declareAsOfLookback(std::int64_t lookbackNs) override {
    if (store_) store_->declareLookback(symbol_, field_, lookbackNs);
  }

private:
  std::string symbol_;
  std::string field_;
  AtomicStore* store_;

  std::atomic<bool> stopping_{false};
  mutable std::mutex mx_;
  std::shared_ptr<INode> downstream_;
};

} // namespace krn
