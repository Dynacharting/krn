#include "krn/nodes/Filter.hpp"
#include "krn/nodes/NodeEnv.hpp"
#include "krn/util/Logger.hpp"

#include <exception>

namespace krn {

Filter::Filter(expr::Compiled predicate, std::shared_ptr<INode> downstream)
  : pred_(std::move(predicate)), downstream_(std::move(downstream)) {}

void Filter::onValue(const StreamValue& sv) {
  if (stopping_.load(std::memory_order_acquire)) return;

  std::shared_ptr<INode> ds;
  {
    std::lock_guard<std::mutex> lk(mx_);
    ds = downstream_;
  }
  if (!ds) return;

  bool pass = false;
  try {
    pass = pred_(nodes::envFromValue(sv)) > 0.5;
  } catch (const std::exception& ex) {
    krn::util::logger().log(krn::util::LogLevel::Error,
                            "filter.predicate_exception",
                            {{"symbol", sv.symbol}, {"err", ex.what()}});
    pass = false;  // predicate threw -> drop (fail closed)
  }

  // ENC-1902: a dropped cold value leaves a silence pending; the next passed
  // value carries it as a cold bit (see Filter.hpp).
  bool markCold = false;
  {
    std::lock_guard<std::mutex> lk(mx_);
    if (!pass) {
      if (!sv.warm) {
        coldSilence_ = true;
        // After the ledger was read as satisfied, a silence can sit beside
        // warm values of another branch merged downstream, unmarked until
        // the next pass: hold the ledger for the rest of the replay.
        if (answered_) unproven_ = true;
      }
      return;
    }
    markCold = coldSilence_;
    coldSilence_ = false;
  }

  if (!markCold) {
    ds->onValue(sv);  // pass the original value through unchanged
    return;
  }
  StreamValue out = sv;
  out.warm = false;
  ds->onValue(out);
}

std::optional<bool> Filter::warmupSatisfied() const noexcept {
  std::lock_guard<std::mutex> lk(mx_);
  if (coldSilence_ || unproven_) return false;
  answered_ = true;
  return true;
}

void Filter::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
  std::lock_guard<std::mutex> lk(mx_);
  downstream_.reset();
}

} // namespace krn
