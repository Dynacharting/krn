// Tests for krn::TumblingWindow on EVENT time (ENC-1761, chart-fill SPEC D-f:
// "Every window keys off the data. No wall clock, ever.").
//
// No test reads a clock or sleeps. A bucket closes when a value whose event
// time lies in a later bucket arrives, so every expectation is exact.

#include "krn/nodes/TumblingWindow.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/StreamValue.hpp"
#include <gtest/gtest.h>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <variant>
#include <vector>

using namespace krn;
using namespace std::chrono_literals;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1789862400000LL;   // day- and minute-aligned
std::int64_t ns(std::int64_t ms) { return ms * kMsNs; }

class RecorderNode : public INode {
public:
  struct Frame {
    std::string         symbol;
    std::vector<double> values;
    std::int64_t        bucketStartMs;
    std::int64_t        eventTimeNs;
  };

  void onValue(const StreamValue& sv) override {
    Frame f{sv.symbol, {}, sv.bucketStartMs, sv.eventTimeNs};
    if (auto* v = std::get_if<std::vector<double>>(&sv.value)) f.values = *v;
    std::lock_guard<std::mutex> lk(mx_);
    frames_.push_back(std::move(f));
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

StreamValue v(const std::string& sym, double x, std::int64_t ms) {
  return StreamValue{sym, ArgType{x}, 0, ns(ms)};
}

} // namespace

TEST(TumblingWindowTest, ABucketClosesWhenTheDataPassesItsEnd) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(100ms, rec);
  for (int i = 0; i < 5; ++i) tw.onValue(v("NEXO", i + 1.0, kT0Ms + 10 * i));
  EXPECT_TRUE(rec->snapshot().empty()) << "nothing has passed the bucket's end";

  tw.onValue(v("NEXO", 6.0, kT0Ms + 100));   // first value of the next bucket
  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), 1u);
  EXPECT_EQ(f[0].symbol, "NEXO");
  EXPECT_EQ(f[0].values, (std::vector<double>{1, 2, 3, 4, 5}))
      << "the closing value belongs to the bucket it opens";
  EXPECT_EQ(f[0].bucketStartMs, kT0Ms);
  EXPECT_EQ(f[0].eventTimeNs, ns(kT0Ms + 40)) << "the latest buffered event";
}

// The acceptance criterion: a day of replayed data through a 1-minute window
// yields one bucket per minute of event time, not one bucket.
TEST(TumblingWindowTest, ADayThroughAOneMinuteWindowIsOneBucketPerMinute) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(60000ms, rec);
  constexpr std::int64_t kDayMs = 86'400'000;
  // One value every 15 s for a day, then one more to close the last minute.
  for (std::int64_t t = 0; t <= kDayMs; t += 15000)
    tw.onValue(v("BTC", static_cast<double>(t), kT0Ms + t));

  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), 1440u);
  for (std::size_t i = 0; i < f.size(); ++i) {
    EXPECT_EQ(f[i].bucketStartMs, kT0Ms + 60000 * static_cast<std::int64_t>(i));
    EXPECT_EQ(f[i].values.size(), 4u);
  }
}

TEST(TumblingWindowTest, EmptyBucketsDoNotEmit) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(50ms, rec);
  tw.onValue(v("X", 1.0, kT0Ms));
  tw.onValue(v("X", 2.0, kT0Ms + 1000));   // skips 19 empty buckets
  tw.onValue(v("X", 3.0, kT0Ms + 1060));
  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), 2u);
  EXPECT_EQ(f[0].bucketStartMs, kT0Ms);
  EXPECT_EQ(f[1].bucketStartMs, kT0Ms + 1000);
}

TEST(TumblingWindowTest, NoDataNoEmit) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(50ms, rec);
  EXPECT_TRUE(rec->snapshot().empty());
}

// The clock is the window's: a value of one symbol closes the open bucket for
// every symbol — which is how a joined time-message source closes a quiet one.
TEST(TumblingWindowTest, MultipleSymbolsShareTheWindowClock) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(100ms, rec);
  tw.onValue(v("A", 1.0, kT0Ms + 1));
  tw.onValue(v("A", 2.0, kT0Ms + 2));
  tw.onValue(v("B", 10.0, kT0Ms + 3));
  tw.onValue(v("CLOCK", 0.0, kT0Ms + 100));   // a heartbeat from another source

  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), 2u);
  std::size_t a = 0, b = 0;
  for (auto& x : f) {
    EXPECT_EQ(x.bucketStartMs, kT0Ms);
    if (x.symbol == "A") { ++a; EXPECT_EQ(x.values, (std::vector<double>{1, 2})); }
    if (x.symbol == "B") { ++b; EXPECT_EQ(x.values, (std::vector<double>{10})); }
  }
  EXPECT_EQ(a, 1u);
  EXPECT_EQ(b, 1u);
}

// ENC-1823 (chart-fill D-g): a value older than the clock joins ITS OWN
// bucket. In the open bucket it is buffered in event-time order; in a closed
// bucket inside the declared lateness it updates that bucket, which goes out
// again at once with every value it holds, under its own bucketStartMs.
TEST(TumblingWindowTest, ALateValueUpdatesItsOwnBucketAndUntimedAreDropped) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(100ms, rec);                  // default lateness: 100ms
  tw.onValue(StreamValue{"X", ArgType{1.0}});    // untimed: dropped
  tw.onValue(v("X", 2.0, kT0Ms + 10));
  tw.onValue(v("X", 3.0, kT0Ms + 60));
  tw.onValue(v("X", 4.0, kT0Ms + 150));          // closes [T0, T0+100)
  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), 1u);
  EXPECT_EQ(f[0].values, (std::vector<double>{2, 3}));

  tw.onValue(v("X", 5.0, kT0Ms + 55));           // late, 95ms behind: in bound
  f = rec->snapshot();
  ASSERT_EQ(f.size(), 2u) << "the late value's own bucket is re-emitted at once";
  EXPECT_EQ(f[1].values, (std::vector<double>{2, 5, 3}))
      << "the whole bucket, in event-time order";
  EXPECT_EQ(f[1].bucketStartMs, kT0Ms);
  EXPECT_EQ(f[1].eventTimeNs, ns(kT0Ms + 60)) << "max, not last-arrived";

  tw.onValue(v("X", 6.0, kT0Ms + 120));          // late inside the OPEN bucket
  tw.onValue(v("X", 7.0, kT0Ms + 200));          // closes [T0+100, T0+200)
  f = rec->snapshot();
  ASSERT_EQ(f.size(), 3u);
  EXPECT_EQ(f[2].values, (std::vector<double>{6, 4}))
      << "the straggler was not counted in the open bucket, which is in event-time order";
  EXPECT_EQ(f[2].bucketStartMs, kT0Ms + 100);
  EXPECT_EQ(f[2].eventTimeNs, ns(kT0Ms + 150));
  EXPECT_EQ(tw.lateDropped(), 0u);
}

// Older than latest-seen minus lateness: dropped and counted, never placed in
// the open bucket; and the closed buckets kept stay within the bound.
TEST(TumblingWindowTest, AValuePastTheLatenessIsDroppedAndRetentionIsBounded) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(100ms, rec, 250ms);
  for (int i = 0; i < 100; ++i) tw.onValue(v("X", i, kT0Ms + 50 * i));
  // Latest seen T0+4950; cutoff T0+4700 => buckets 47, 48 closed and kept.
  EXPECT_EQ(tw.keptClosedBuckets(), 2u);
  const auto before = rec->snapshot().size();
  tw.onValue(v("X", -1.0, kT0Ms + 4699));        // 1ms past the bound
  EXPECT_EQ(tw.lateDropped(), 1u);
  EXPECT_EQ(rec->snapshot().size(), before) << "a dropped value emits nothing";
  tw.onValue(v("X", -2.0, kT0Ms + 4700));        // exactly at the bound
  EXPECT_EQ(tw.lateDropped(), 1u);
  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), before + 1);
  EXPECT_EQ(f.back().bucketStartMs, kT0Ms + 4700);
  EXPECT_EQ(f.back().values, (std::vector<double>{94, -2, 95}))
      << "event-time order; arrival order among equal times";
  tw.onValue(v("X", 0.0, kT0Ms + 5000));         // closes bucket 49
  auto g = rec->snapshot();
  EXPECT_EQ(g.back().values, (std::vector<double>{98, 99}))
      << "the dropped value was not counted in the open bucket";
}

// Lateness 0: no closed bucket is kept, every value behind the open bucket is
// dropped.
TEST(TumblingWindowTest, ZeroLatenessKeepsNoClosedBucket) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(100ms, rec, 0ms);
  tw.onValue(v("X", 1.0, kT0Ms));
  tw.onValue(v("X", 2.0, kT0Ms + 100));
  EXPECT_EQ(tw.keptClosedBuckets(), 0u);
  tw.onValue(v("X", 3.0, kT0Ms + 99));
  EXPECT_EQ(tw.lateDropped(), 1u);
  EXPECT_EQ(rec->snapshot().size(), 1u);
}

// A late value may land in a closed bucket that had no data (a gap): that
// bucket opens with it and is emitted, as a fill would emit it.
TEST(TumblingWindowTest, ALateValueInAnEmptyClosedBucketEmitsIt) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(100ms, rec, 1000ms);
  tw.onValue(v("X", 1.0, kT0Ms));
  tw.onValue(v("X", 2.0, kT0Ms + 300));          // closes bucket 0; 1, 2 empty
  tw.onValue(v("X", 3.0, kT0Ms + 150));
  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), 2u);
  EXPECT_EQ(f[1].bucketStartMs, kT0Ms + 100);
  EXPECT_EQ(f[1].values, (std::vector<double>{3}));
}

// Per symbol: a straggler re-emits only its own symbol's bucket.
TEST(TumblingWindowTest, ALateValueReEmitsOnlyItsSymbol) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(100ms, rec);
  tw.onValue(v("A", 1.0, kT0Ms));
  tw.onValue(v("B", 2.0, kT0Ms + 10));
  tw.onValue(v("A", 3.0, kT0Ms + 100));          // closes: emits A and B
  ASSERT_EQ(rec->snapshot().size(), 2u);
  tw.onValue(v("B", 4.0, kT0Ms + 5));
  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), 3u);
  EXPECT_EQ(f[2].symbol, "B");
  EXPECT_EQ(f[2].values, (std::vector<double>{4, 2}));
}

// A feed that stamps no event time must not grow the buffer: every value is
// dropped, nothing is retained, nothing is emitted.
TEST(TumblingWindowTest, AnUntimedFeedBuffersNothing) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(100ms, rec);
  for (int i = 0; i < 100000; ++i) tw.onValue(StreamValue{"X", ArgType{1.0 * i}});
  tw.onValue(v("X", 0.0, kT0Ms));
  tw.onValue(v("X", 0.0, kT0Ms + 100));
  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), 1u);
  EXPECT_EQ(f[0].values.size(), 1u) << "untimed values were buffered";
}

// 8 threads x 250 values, all in one bucket, then one closing value: every
// value is in the emitted bucket.
TEST(TumblingWindowTest, ConcurrentOnValueDoesNotLoseUpdates) {
  auto rec = std::make_shared<RecorderNode>();
  auto tw  = std::make_shared<TumblingWindow>(200ms, rec);
  constexpr int N_THREADS = 8;
  constexpr int N_PER     = 250;
  std::vector<std::thread> writers;
  for (int t = 0; t < N_THREADS; ++t) {
    writers.emplace_back([tw, t] {
      for (int i = 0; i < N_PER; ++i)
        tw->onValue(v("X", t * 1000.0 + i, kT0Ms + (i % 199)));
    });
  }
  for (auto& w : writers) w.join();
  tw->onValue(v("X", -1.0, kT0Ms + 200));
  auto f = rec->snapshot();
  ASSERT_EQ(f.size(), 1u);
  EXPECT_EQ(f[0].values.size(), static_cast<std::size_t>(N_THREADS * N_PER));
}

TEST(TumblingWindowTest, ShutdownDropsTheBufferAndStopsEmitting) {
  auto rec = std::make_shared<RecorderNode>();
  TumblingWindow tw(100ms, rec);
  tw.onValue(v("X", 1.0, kT0Ms));
  tw.shutdown();
  tw.onValue(v("X", 2.0, kT0Ms + 500));
  EXPECT_TRUE(rec->snapshot().empty());
}

// A re-entrant downstream (routed back into the window) must not deadlock:
// the close emits with the lock released.
TEST(TumblingWindowTest, ReentrantDownstreamDoesNotDeadlock) {
  struct Loop : INode {
    std::weak_ptr<TumblingWindow> tw;
    int calls = 0;
    void onValue(const StreamValue& sv) override {
      if (++calls > 1) return;
      if (auto p = tw.lock()) p->onValue(StreamValue{"Y", ArgType{0.0}, 0, sv.eventTimeNs});
    }
    void shutdown() noexcept override {}
  };
  auto loop = std::make_shared<Loop>();
  auto tw   = std::make_shared<TumblingWindow>(100ms, loop);
  loop->tw = tw;
  tw->onValue(v("X", 1.0, kT0Ms));
  tw->onValue(v("X", 2.0, kT0Ms + 100));
  // The re-entered "Y" carries the closed bucket's event time, so it is a late
  // value that re-emits that bucket (ENC-1823) — re-entrantly, lock released.
  EXPECT_EQ(loop->calls, 2);
}
