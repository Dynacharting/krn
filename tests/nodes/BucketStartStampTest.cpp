// ENC-1280 — the aligned bucket boundary must stop dying as a loop-body local.
//
// SPEC specs/2026-09-20-timestamps-on-the-wire/SPEC.md D9/D10. Both
// wall-clock-aligned timer nodes already compute the boundary they wait on;
// before this change they used it once as a `cv.wait_until` deadline and
// emitted without it, so nothing downstream could say which bar a value
// belonged to. Now the bucket's start rides `StreamValue::bucketStartMs`.
//
// What is pinned here, in order (rewritten for ENC-1761, chart-fill D-f — the
// grid is now EVENT time, `krn/nodes/EventTimeGrid.hpp`, and no clock is read
// anywhere in this file):
//   1. the pure arithmetic, against HARD-CODED known bucket boundaries.
//   2. the bridging invariant: the stamp is exactly the floor-aligned bucket
//      CONTAINING the instant, swept across whole periods.
//   3. TumblingWindow and BucketTime actually stamping it.
//   4. survival across a value-transforming node (VectorReducer), which is
//      what sits between TumblingWindow and the Responder in the canonical
//      bar pipeline.
//   5. the un-bucketed path leaving it at the 0 "no basis" sentinel.
//
// The live-path proof — that this reaches the wire embassy actually reads —
// is `ClientSessionTest.BucketedPipelineStampsBucketStartMsOnTheWire`, which
// drives a real WebSocketServer/ClientSession over a real socket.

#include "krn/FunctionMap.hpp"
#include "krn/FunctionRegistry.hpp"
#include "krn/StreamValue.hpp"
#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/TumblingWindow.hpp"
#include "krn/nodes/VectorReducer.hpp"
#include "krn/nodes/EventTimeGrid.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

using namespace krn;
using namespace std::chrono;
using namespace std::chrono_literals;

namespace {

// Records the bucket stamp of every emit, plus the symbol, so the stamping
// tests can assert on a bar's identity without caring about its payload.
class StampRecorder : public INode {
public:
  struct Frame {
    std::string  symbol;
    std::int64_t bucketStartMs;
  };

  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    frames_.push_back(Frame{sv.symbol, sv.bucketStartMs});
  }
  void shutdown() noexcept override {}

  std::vector<Frame> snapshot() const {
    std::lock_guard<std::mutex> lk(mx_);
    return frames_;
  }

private:
  mutable std::mutex mx_;
  std::vector<Frame> frames_;
};

constexpr std::int64_t kMsNs = 1'000'000;

StreamValue at(const std::string& sym, double x, std::int64_t ms) {
  return StreamValue{sym, ArgType{x}, 0, ms * kMsNs};
}

} // namespace

// ---------------------------------------------------------------------------
// 1. The arithmetic, against known bucket boundaries.
// ---------------------------------------------------------------------------

// Each row is (instant, period, expected bucket start), worked out by hand.
// 1789000012345 ms is 2026-09-20T05:46:52.345Z; on a 60 s grid it sits inside
// the 05:46:00 bar.
TEST(BucketStartStampTest, BucketStartPinsKnownBoundaries) {
  struct Row {
    std::int64_t atMs;
    std::int64_t periodMs;
    std::int64_t expectStartMs;
  };
  const Row rows[] = {
    {1789000012345LL, 60000LL, 1788999960000LL},
    {1789000012345LL,  1000LL, 1789000012000LL},
    {1789000012345LL,   100LL, 1789000012300LL},
    // Exactly ON a boundary: the instant belongs to the bar it starts.
    {1789000020000LL, 60000LL, 1789000020000LL},
    // Pre-epoch floors, not truncates.
    {-1LL,             1000LL, -1000LL},
  };
  for (const auto& r : rows) {
    const auto idx = eventtime::bucketIndex(r.atMs * kMsNs, r.periodMs);
    const auto startMs = eventtime::bucketStartMs(idx, r.periodMs);
    EXPECT_EQ(startMs, r.expectStartMs) << r.atMs << " / " << r.periodMs;
    EXPECT_EQ(startMs % r.periodMs, 0) << "stamp must sit on the period grid";
    EXPECT_LE(startMs, r.atMs);
    EXPECT_LT(r.atMs, startMs + r.periodMs)
        << "the stamped bar must CONTAIN the instant";
  }
}

// The invariant, swept across three periods at ns resolution steps of 1 ms
// plus the sub-ms edges: the stamp is ALWAYS the floor-aligned bucket
// containing the instant.
TEST(BucketStartStampTest, StampIsTheFloorAlignedBucketContainingTheInstant) {
  const std::int64_t periodMs = 250;
  const std::int64_t base = 1789000000000LL;   // on the 250 ms grid
  for (std::int64_t off = 0; off < periodMs * 3; ++off) {
    for (std::int64_t sub : {std::int64_t{0}, std::int64_t{1}, kMsNs - 1}) {
      const std::int64_t tNs = (base + off) * kMsNs + sub;
      const auto startMs =
          eventtime::bucketStartMs(eventtime::bucketIndex(tNs, periodMs), periodMs);
      EXPECT_EQ(startMs, ((base + off) / periodMs) * periodMs) << "t=" << tNs;
    }
  }
}

// ---------------------------------------------------------------------------
// 2. The two bucketing nodes actually stamp it.
// ---------------------------------------------------------------------------

TEST(BucketStartStampTest, TumblingWindowStampsTheBarItAggregated) {
  const std::int64_t periodMs = 100;
  const std::int64_t t0 = 1789000012300LL;   // on the 100 ms grid
  auto rec = std::make_shared<StampRecorder>();
  TumblingWindow tw(milliseconds{periodMs}, rec);
  for (int i = 0; i < 5; ++i) tw.onValue(at("NEXO", i + 1.0, t0 + 7 + 10 * i));
  tw.onValue(at("NEXO", 6.0, t0 + periodMs));

  auto frames = rec->snapshot();
  ASSERT_EQ(frames.size(), 1u);
  EXPECT_EQ(frames[0].bucketStartMs, t0);
}

// BucketTime's pulse carries the identity of its bucket (every bucket has data here);
// consecutive pulses are exactly one period apart on the grid.
TEST(BucketStartStampTest, BucketTimePulseCarriesConsecutiveAlignedBuckets) {
  const std::int64_t periodMs = 50;
  const std::int64_t t0 = 1789000012300LL;
  auto rec = std::make_shared<StampRecorder>();
  BucketTime bt(milliseconds{periodMs}, rec);
  for (std::int64_t t = 0; t <= 320; t += 9) bt.onValue(at("", 0.0, t0 + t));

  auto frames = rec->snapshot();
  ASSERT_EQ(frames.size(), 6u);
  for (std::size_t i = 0; i < frames.size(); ++i)
    EXPECT_EQ(frames[i].bucketStartMs, t0 + periodMs * static_cast<std::int64_t>(i));
}

// ---------------------------------------------------------------------------
// 3. Survival across a value-transforming node.
// ---------------------------------------------------------------------------

// VectorReducer builds a NEW StreamValue (TumblingWindow emits a vector, the
// reducer a scalar), so without explicit propagation the stamp would be reset
// to 0 one hop after being computed — and the canonical bar pipeline
// (TumblingWindow -> VectorReducer -> Responder) would put nothing on the
// wire. This is the regression guard for that.
TEST(BucketStartStampTest, StampSurvivesVectorReducer) {
  const std::int64_t periodMs = 100;
  const std::int64_t t0 = 1789000012300LL;
  krn::registerBuiltinFunctions();

  auto rec     = std::make_shared<StampRecorder>();
  auto reducer = std::make_shared<VectorReducer>(
      FunctionMap::instance().getFunction("max"), rec);
  TumblingWindow tw(milliseconds{periodMs}, reducer);
  for (int i = 1; i <= 5; ++i)
    tw.onValue(at("NEXO", static_cast<double>(i), t0 + i));
  tw.onValue(at("NEXO", 0.0, t0 + periodMs));

  auto frames = rec->snapshot();
  ASSERT_EQ(frames.size(), 1u);
  EXPECT_EQ(frames[0].bucketStartMs, t0) << "VectorReducer dropped the bar identity";
}

// ---------------------------------------------------------------------------
// 4. The un-bucketed path declares no basis.
// ---------------------------------------------------------------------------

// A StreamValue built the way every non-timer producer builds one (Listener,
// Dispatcher, a raw Responder path) is value-initialised to 0: "no bucket
// identity", which ClientSession renders as an ABSENT wire key rather than a
// 1970 epoch. Also the aggregate-compatibility check — the two-element braced
// init that every one of the 16 production construction sites uses still
// compiles and still means what it meant.
TEST(BucketStartStampTest, UnbucketedStreamValueDeclaresNoBasis) {
  StreamValue sv{"NEXO", ArgType{1.5}};
  EXPECT_EQ(sv.bucketStartMs, 0);

  StreamValue stamped{"NEXO", ArgType{1.5}, 1788999960000LL};
  EXPECT_EQ(stamped.bucketStartMs, 1788999960000LL);
}
