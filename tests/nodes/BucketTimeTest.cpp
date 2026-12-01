// Tests for krn::BucketTime on EVENT time (ENC-1761, chart-fill SPEC D-f:
// "Time buckets use the event timestamp").
//
// No test reads a clock or sleeps; every expectation is exact. The shared
// clock rules (first value starts the clock, k pulses for k boundaries,
// untimed / older values move nothing) are pinned in IntervalTest — this file
// pins what BucketTime adds: each pulse names the bucket it closed, and the
// child is sampled at the clock.

#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/AtomicStore.hpp"
#include "krn/StreamValue.hpp"
#include <gtest/gtest.h>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <variant>
#include <vector>

using namespace krn;
using namespace std::chrono_literals;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1789862400000LL;   // minute-aligned
std::int64_t ns(std::int64_t ms) { return ms * kMsNs; }

class Recorder : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx);
    got.push_back(sv);
  }
  void shutdown() noexcept override {}
  std::vector<StreamValue> got;
  std::mutex mx;
};

StreamValue at(std::int64_t ms) { return StreamValue{"AAPL", 1.0, 0, ns(ms)}; }

} // namespace

TEST(BucketTimeTest, EachPulseNamesTheBucketItClosed) {
  auto rec = std::make_shared<Recorder>();
  BucketTime bt(60000ms, rec);
  // Data from 00:00:30 to 00:05:30, one value every 10 s.
  for (std::int64_t t = 30000; t <= 330000; t += 10000) bt.onValue(at(kT0Ms + t));
  ASSERT_EQ(rec->got.size(), 5u);
  for (std::size_t i = 0; i < 5; ++i) {
    EXPECT_EQ(rec->got[i].bucketStartMs, kT0Ms + 60000 * static_cast<std::int64_t>(i));
    // dated by the first value past the boundary — the boundary itself here
    EXPECT_EQ(rec->got[i].eventTimeNs, ns(kT0Ms + 60000 * static_cast<std::int64_t>(i + 1)));
  }
}

TEST(BucketTimeTest, AGapStillClosesEveryBucketInOrder) {
  auto rec = std::make_shared<Recorder>();
  BucketTime bt(60000ms, rec);
  bt.onValue(at(kT0Ms + 5000));
  bt.onValue(at(kT0Ms + 4 * 60000 + 1));   // jumps over three boundaries... and a fourth
  ASSERT_EQ(rec->got.size(), 4u);
  for (std::size_t i = 0; i < 4; ++i)
    EXPECT_EQ(rec->got[i].bucketStartMs, kT0Ms + 60000 * static_cast<std::int64_t>(i));
}

TEST(BucketTimeTest, AQuietFinalBucketStaysOpen) {
  // D-f / SPEC §5 "consequences": nothing closes a bucket but later data.
  auto rec = std::make_shared<Recorder>();
  BucketTime bt(60000ms, rec);
  for (std::int64_t t = 0; t < 60000; t += 1000) bt.onValue(at(kT0Ms + t));
  EXPECT_TRUE(rec->got.empty());
}

TEST(BucketTimeTest, TwoBucketTimesOnTheSameDataShareEveryBoundary) {
  auto a = std::make_shared<Recorder>();
  auto b = std::make_shared<Recorder>();
  BucketTime ba(1000ms, a), bb(1000ms, b);
  for (std::int64_t t = 0; t <= 10000; t += 70) {
    ba.onValue(at(kT0Ms + 13 + t));
    if (t >= 4000) bb.onValue(at(kT0Ms + 13 + t));   // b joins late
  }
  ASSERT_FALSE(b->got.empty());
  const auto off = a->got.size() - b->got.size();
  for (std::size_t i = 0; i < b->got.size(); ++i)
    EXPECT_EQ(a->got[off + i].bucketStartMs, b->got[i].bucketStartMs);
  for (const auto& p : a->got) EXPECT_EQ(p.bucketStartMs % 1000, 0);
}

TEST(BucketTimeTest, PreEpochInstantsFloorIntoTheirBucket) {
  auto rec = std::make_shared<Recorder>();
  BucketTime bt(1000ms, rec);
  bt.onValue(at(-1500));   // bucket [-2000, -1000)
  bt.onValue(at(-200));    // bucket [-1000, 0)
  ASSERT_EQ(rec->got.size(), 1u);
  EXPECT_EQ(rec->got[0].bucketStartMs, -2000);
}

// ENC-1335 carried over: the canonical child is an AtomicAccessor, which must
// be read at the clock — on the thread that delivered the value, where the
// store is coherent with it — not when a deferred delivery runs.
TEST(BucketTimeTest, SamplesAPullChildAtTheClock) {
  AtomicStore store;
  auto rec = std::make_shared<Recorder>();
  auto acc = std::make_shared<AtomicAccessor>("AAPL", "close", &store, rec);
  BucketTime bt(1000ms, acc);
  ASSERT_TRUE(bt.samplesAtClock());

  store.set("AAPL", "close", 10.0);
  ASSERT_FALSE(bt.bindAtClock(at(kT0Ms + 100)));   // starts the clock only
  store.set("AAPL", "close", 11.0);
  auto deliver = bt.bindAtClock(at(kT0Ms + 1100)); // closes [T0, T0+1s)
  ASSERT_TRUE(deliver);
  store.set("AAPL", "close", 99.0);                // a later tick overwrites
  deliver();
  ASSERT_EQ(rec->got.size(), 1u);
  EXPECT_DOUBLE_EQ(std::get<double>(rec->got[0].value), 11.0)
      << "sampled when the delivery ran, not at the clock";
  EXPECT_EQ(rec->got[0].bucketStartMs, kT0Ms);
  EXPECT_EQ(rec->got[0].eventTimeNs, ns(kT0Ms + 1100));
}

TEST(BucketTimeTest, APushChildIsNotSampledAtTheClock) {
  auto rec = std::make_shared<Recorder>();
  BucketTime bt(1000ms, rec);
  EXPECT_FALSE(bt.samplesAtClock());
}

TEST(BucketTimeTest, ShutdownStopsPulses) {
  auto rec = std::make_shared<Recorder>();
  BucketTime bt(10ms, rec);
  bt.onValue(at(kT0Ms));
  bt.shutdown();
  bt.onValue(at(kT0Ms + 1000));
  EXPECT_TRUE(rec->got.empty());
}
