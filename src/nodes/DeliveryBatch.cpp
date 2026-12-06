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

// Outermost: drain with the batch still open (depth stays 1), so what a
// flush's emission reaches defers into this same drain. Lowest rank first.
void drainOutermost() {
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
    // Allocate before moving anything out, so a bad_alloc loses no flush.
    saved_ = std::make_unique<Saved>();
    saved_->depth    = tDepth;
    saved_->emitRank = tEmitRank;
    saved_->flushes.swap(tFlushes);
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
thread_local TickDelivery* tCurrentTick = nullptr;

// One delivery of the group; a throw is logged and the rest still run, as
// each did when it was its own strand task (Strand::drain).
void runOne(const std::function<void()>& f) {
  try {
    if (f) f();
  } catch (const std::exception& ex) {
    krn::util::logger().log(krn::util::LogLevel::Error,
      "TickDelivery: delivery threw", {{"err", ex.what()}});
  } catch (...) {
    krn::util::logger().log(krn::util::LogLevel::Error,
      "TickDelivery: delivery threw", {{"err", "unknown"}});
  }
}
} // namespace

// This tick's deliveries per strand, in first-posted order.
struct TickDelivery::Groups {
  std::vector<StrandGroup>                     list;
  std::unordered_map<rt::Strand*, std::size_t> of;
};

TickDelivery::TickDelivery() : prev_(tCurrentTick) { tCurrentTick = this; }

TickDelivery::~TickDelivery() {
  // Close this scope first: a task an inline strand runs right here may reach
  // an ingest, which opens a scope of its own.
  tCurrentTick = prev_;
  if (!groups_) return;
  for (auto& g : groups_->list) {
    try {
      g.strand->post([fns = std::move(g.fns)]() {
        DeliveryBatch batch;   // one tick to this DAG is one update
        for (const auto& f : fns) runOne(f);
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
  TickDelivery* t = tCurrentTick;
  // An inline strand runs on this thread, under this tick's batch: deliver at
  // once, exactly when a pool-less DAG would (DeliveryBatch.hpp).
  if (!t || !strand || strand->isInline()) return false;
  if (!t->groups_) t->groups_ = std::make_unique<Groups>();
  auto& g = *t->groups_;
  auto it = g.of.find(strand.get());
  if (it == g.of.end()) {
    g.list.push_back(StrandGroup{strand, {}});
    try {
      it = g.of.emplace(strand.get(), g.list.size() - 1).first;
    } catch (...) {
      g.list.pop_back();
      throw;
    }
  }
  g.list[it->second].fns.push_back(std::move(fn));
  return true;
}

} // namespace krn
