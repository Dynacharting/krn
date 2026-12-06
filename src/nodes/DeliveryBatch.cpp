#include "krn/nodes/DeliveryBatch.hpp"
#include "krn/rt/Strand.hpp"
#include "krn/util/Logger.hpp"

#include <cstddef>
#include <exception>
#include <unordered_map>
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
}
} // namespace

DeliveryBatch::DeliveryBatch() noexcept { ++tDepth; }

DeliveryBatch::~DeliveryBatch() {
  if (tDepth != 1) { --tDepth; return; }
  drainOutermost();
  tDepth = 0;
}

// ENC-1996: see DeliveryBatch.hpp. Nothing to set aside in the common case
// (no batch open on this thread), so that costs no allocation.
struct DeliveryBatch::Isolated::Saved {
  int                  depth;
  int                  emitRank;
  std::vector<Pending> flushes;
};

DeliveryBatch::Isolated::Isolated() {
  if (tDepth != 0 || !tFlushes.empty() || tEmitRank != -1) {
    saved_ = std::make_unique<Saved>(Saved{tDepth, tEmitRank, std::move(tFlushes)});
    tFlushes.clear();
    tEmitRank = -1;
  }
  tDepth = 1;
}

DeliveryBatch::Isolated::~Isolated() {
  drainOutermost();
  if (saved_) {
    tDepth    = saved_->depth;
    tEmitRank = saved_->emitRank;
    tFlushes  = std::move(saved_->flushes);
  } else {
    tDepth = 0;
  }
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

// ─── ENC-1996: TickDelivery ────────────────────────────────────────────────
namespace {
struct StrandGroup {
  std::shared_ptr<rt::Strand>        strand;
  std::vector<std::function<void()>> fns;
};
thread_local int                                     tTickDepth = 0;
thread_local std::vector<StrandGroup>                tGroups;   // first-posted order
thread_local std::unordered_map<rt::Strand*, std::size_t> tGroupOf;
} // namespace

TickDelivery::TickDelivery() noexcept { ++tTickDepth; }

TickDelivery::~TickDelivery() {
  if (--tTickDepth != 0) return;
  // Take the groups first: a task an inline strand runs right here may reach
  // another Dispatcher's ingest, which opens a scope of its own.
  std::vector<StrandGroup> groups;
  groups.swap(tGroups);
  tGroupOf.clear();
  for (auto& g : groups) {
    try {
      g.strand->post([fns = std::move(g.fns)]() {
        DeliveryBatch batch;   // one tick to this DAG is one update
        for (const auto& f : fns) if (f) f();
      });
    } catch (const std::exception& ex) {
      krn::util::logger().log(krn::util::LogLevel::Error,
        "TickDelivery: strand post threw; the tick's deliveries to it are lost",
        {{"err", ex.what()}});
    } catch (...) {
      krn::util::logger().log(krn::util::LogLevel::Error,
        "TickDelivery: strand post threw; the tick's deliveries to it are lost",
        {{"err", "unknown"}});
    }
  }
  // `batch_` closes after this body: the strandless joins flush now.
}

bool TickDelivery::post(const std::shared_ptr<rt::Strand>& strand,
                        std::function<void()>&& fn) {
  if (tTickDepth <= 0 || !strand) return false;
  auto [it, fresh] = tGroupOf.try_emplace(strand.get(), tGroups.size());
  if (fresh) tGroups.push_back(StrandGroup{strand, {}});
  tGroups[it->second].fns.push_back(std::move(fn));
  return true;
}

} // namespace krn
