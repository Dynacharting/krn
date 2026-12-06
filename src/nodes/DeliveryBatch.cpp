#include "krn/nodes/DeliveryBatch.hpp"
#include "krn/util/Logger.hpp"

#include <cstddef>
#include <exception>
#include <utility>
#include <vector>

namespace krn {

namespace {
struct Pending {
  std::function<int()>  rank;
  std::function<void()> flush;
};
thread_local int                  tDepth    = 0;
thread_local int                  tEmitRank = -1;
thread_local std::vector<Pending> tFlushes;

int rankOf(const Pending& p) {
  try {
    return p.rank ? p.rank() : 0;
  } catch (...) {
    return 0;
  }
}
} // namespace

DeliveryBatch::DeliveryBatch() noexcept { ++tDepth; }

DeliveryBatch::~DeliveryBatch() {
  if (tDepth != 1) { --tDepth; return; }
  // Outermost: drain with the batch still open (depth stays 1), so what a
  // flush's emission reaches defers into this same drain. Lowest rank first.
  while (!tFlushes.empty()) {
    std::size_t pick = 0;
    int lowest = rankOf(tFlushes[0]);
    for (std::size_t i = 1; i < tFlushes.size(); ++i) {
      const int r = rankOf(tFlushes[i]);
      if (r < lowest) { lowest = r; pick = i; }
    }
    std::function<void()> f = std::move(tFlushes[pick].flush);
    tFlushes.erase(tFlushes.begin() + static_cast<std::ptrdiff_t>(pick));
    try {
      if (f) f();
    } catch (const std::exception& ex) {
      krn::util::logger().log(krn::util::LogLevel::Error,
        "DeliveryBatch: flush threw", {{"err", ex.what()}});
    } catch (...) {
      krn::util::logger().log(krn::util::LogLevel::Error,
        "DeliveryBatch: flush threw", {{"err", "unknown"}});
    }
  }
  tDepth = 0;
}

bool DeliveryBatch::open() noexcept { return tDepth > 0; }

bool DeliveryBatch::defer(std::function<int()> rank, std::function<void()> flush) {
  if (tDepth <= 0) return false;
  tFlushes.push_back(Pending{std::move(rank), std::move(flush)});
  return true;
}

int DeliveryBatch::emittingRank() noexcept { return tEmitRank; }

DeliveryBatch::EmitScope::EmitScope(int rank) noexcept : prev_(tEmitRank) {
  tEmitRank = rank;
}

DeliveryBatch::EmitScope::~EmitScope() { tEmitRank = prev_; }

} // namespace krn
