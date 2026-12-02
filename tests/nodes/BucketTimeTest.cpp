// Tests for krn::BucketTime on EVENT time (ENC-1761, chart-fill SPEC D-f:
// "Time buckets use the event timestamp").
//
// No test reads a clock or sleeps; every expectation is exact. The shared
// clock rules (one pulse per bucket that had data, none for an empty bucket,
// untimed values dropped, late values joining the open bucket) are pinned in
// IntervalTest — this file pins what BucketTime adds: each pulse names its
// bucket, and the child is sampled at the clock, as of the bucket's last value
// (no look-ahead).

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
    // dated by the bucket's own last value (hh:mm:50), not the value that closed it
    EXPECT_EQ(rec->got[i].eventTimeNs, ns(kT0Ms + 60000 * static_cast<std::int64_t>(i) + 50000));
  }
}

// Nick's ruling (2026-12-01): only buckets that had data pulse. Minutes 1–3
// are empty and fire nothing; a flat bar there is a heartbeat source's job.
TEST(BucketTimeTest, AGapPulsesOnlyTheBucketsThatHadData) {
  auto rec = std::make_shared<Recorder>();
  BucketTime bt(60000ms, rec);
  bt.onValue(at(kT0Ms + 5000));
  bt.onValue(at(kT0Ms + 4 * 60000 + 1));   // jumps over four boundaries
  bt.onValue(at(kT0Ms + 5 * 60000));       // closes minute 4
  ASSERT_EQ(rec->got.size(), 2u);
  EXPECT_EQ(rec->got[0].bucketStartMs, kT0Ms);
  EXPECT_EQ(rec->got[0].eventTimeNs, ns(kT0Ms + 5000));
  EXPECT_EQ(rec->got[1].bucketStartMs, kT0Ms + 4 * 60000);
  EXPECT_EQ(rec->got[1].eventTimeNs, ns(kT0Ms + 4 * 60000 + 1));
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

  // The Dispatcher writes a tick to the store, then delivers it to the clock.
  store.set("AAPL", "close", 10.0);
  ASSERT_FALSE(bt.bindAtClock(at(kT0Ms + 100)));   // bucket T0 open
  store.set("AAPL", "close", 12.0);
  ASSERT_FALSE(bt.bindAtClock(at(kT0Ms + 700)));   // its last tick
  store.set("AAPL", "close", 11.0);                // the NEXT bucket's first tick
  auto deliver = bt.bindAtClock(at(kT0Ms + 1100)); // closes [T0, T0+1s)
  ASSERT_TRUE(deliver);
  store.set("AAPL", "close", 99.0);                // a later tick overwrites
  deliver();
  ASSERT_EQ(rec->got.size(), 1u);
  EXPECT_DOUBLE_EQ(std::get<double>(rec->got[0].value), 12.0)
      << "11 is look-ahead (the next bucket's tick); 99 is sampled at delivery";
  EXPECT_EQ(rec->got[0].bucketStartMs, kT0Ms);
  EXPECT_EQ(rec->got[0].eventTimeNs, ns(kT0Ms + 700));
}

// ENC-1823 (chart-fill D-g): a value older than the clock updates ITS OWN
// bucket, under its own key; the open bucket keeps its own sample. ENC-1841:
// a pull child samples every pulse AS OF its bucket's last event time, so the
// Dispatcher's timed writes are what each pulse reads.
TEST(BucketTimeTest, ALateArrivalReFiresItsOwnBucketNotTheOpenOne) {
  AtomicStore store;
  auto rec = std::make_shared<Recorder>();
  auto acc = std::make_shared<AtomicAccessor>("AAPL", "close", &store, rec);
  BucketTime bt(1000ms, acc);                      // default lateness: 1s
  store.setAt("AAPL", "close", 1.0, ns(kT0Ms + 500));
  ASSERT_FALSE(bt.bindAtClock(at(kT0Ms + 500)));
  store.setAt("AAPL", "close", 3.0, ns(kT0Ms + 1500));
  auto d0 = bt.bindAtClock(at(kT0Ms + 1500));      // closes bucket T0
  ASSERT_TRUE(d0);
  d0();
  ASSERT_EQ(rec->got.size(), 1u);
  EXPECT_DOUBLE_EQ(std::get<double>(rec->got[0].value), 1.0);

  store.setAt("AAPL", "close", 2.0, ns(kT0Ms + 900));
  auto late = bt.bindAtClock(at(kT0Ms + 900));     // late: bucket T0's last tick
  ASSERT_TRUE(late) << "its own bucket fires again";
  late();
  ASSERT_EQ(rec->got.size(), 2u);
  EXPECT_DOUBLE_EQ(std::get<double>(rec->got[1].value), 2.0);
  EXPECT_EQ(rec->got[1].bucketStartMs, kT0Ms);
  EXPECT_EQ(rec->got[1].eventTimeNs, ns(kT0Ms + 900));

  // Older than the bucket's sampled tick: as of the bucket's last event (900)
  // the store's answer is unchanged, so the re-fire repeats it (ENC-1841: a
  // straggler can change the as-of answer of any field it carries, and the
  // node cannot see which fields its child reads).
  store.setAt("AAPL", "close", 0.5, ns(kT0Ms + 600));
  auto again = bt.bindAtClock(at(kT0Ms + 600));
  ASSERT_TRUE(again);
  again();
  ASSERT_EQ(rec->got.size(), 3u);
  EXPECT_DOUBLE_EQ(std::get<double>(rec->got[2].value), 2.0);
  EXPECT_EQ(rec->got[2].eventTimeNs, ns(kT0Ms + 900));

  auto d1 = bt.bindAtClock(at(kT0Ms + 2100));      // closes bucket T0+1s
  ASSERT_TRUE(d1);
  d1();
  ASSERT_EQ(rec->got.size(), 4u);
  EXPECT_DOUBLE_EQ(std::get<double>(rec->got[3].value), 3.0)
      << "the open bucket kept its own sample; no straggler leaked into it";
  EXPECT_EQ(rec->got[3].bucketStartMs, kT0Ms + 1000);
  EXPECT_EQ(rec->got[3].eventTimeNs, ns(kT0Ms + 1500));
  EXPECT_EQ(bt.lateDropped(), 0u);
}

TEST(BucketTimeTest, AValuePastTheLatenessIsDroppedAndRetentionIsBounded) {
  auto rec = std::make_shared<Recorder>();
  BucketTime bt(1000ms, rec, false, 2500ms);
  for (std::int64_t t = 0; t <= 10000; t += 100) bt.onValue(at(kT0Ms + t));
  // Latest T0+10s, cutoff T0+7.5s: buckets 7, 8, 9 closed and kept.
  EXPECT_EQ(bt.keptClosedBuckets(), 3u);
  const auto before = rec->got.size();
  bt.onValue(at(kT0Ms + 7499));
  EXPECT_EQ(bt.lateDropped(), 1u);
  EXPECT_EQ(rec->got.size(), before);
  bt.onValue(at(kT0Ms + 9950));                    // bucket 9's latest
  ASSERT_EQ(rec->got.size(), before + 1);
  EXPECT_EQ(rec->got.back().bucketStartMs, kT0Ms + 9000);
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
