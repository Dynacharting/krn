// Tests for krn::Interval on EVENT time (ENC-1761, chart-fill SPEC D-f:
// "`Interval` fires every N seconds of event time").
//
// No test here reads a clock or sleeps: the only time is the eventTimeNs the
// test hands the node, so every expectation is exact.

#include "krn/nodes/Interval.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/StreamValue.hpp"
#include <gtest/gtest.h>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

using namespace krn;
using namespace std::chrono_literals;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
// An arbitrary, minute-aligned epoch instant (2026-09-20T00:00:00Z).
constexpr std::int64_t kT0Ms = 1789862400000LL;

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

// A clock value as the head Listener would deliver it.
StreamValue at(std::int64_t ms) { return StreamValue{"AAPL", 1.0, 0, ns(ms)}; }

} // namespace

TEST(IntervalTest, FiresOncePerPeriodOfEventTime) {
  auto rec = std::make_shared<Recorder>();
  Interval iv(1000ms, rec);

  // 10.5 s of data, one value every 100 ms, starting on a boundary.
  for (std::int64_t t = 0; t <= 10500; t += 100) iv.onValue(at(kT0Ms + t));

  // The first value only starts the clock; boundaries T0+1s … T0+10s were
  // crossed by the data, so exactly ten pulses.
  ASSERT_EQ(rec->got.size(), 10u);
  for (const auto& p : rec->got) {
    EXPECT_EQ(p.bucketStartMs, 0) << "an Interval pulse names no bucket";
    EXPECT_EQ(p.symbol, "");
  }
  // Each pulse is dated by the value that fired it: the first value at or past
  // each boundary, i.e. exactly the boundary here.
  for (std::size_t i = 0; i < rec->got.size(); ++i)
    EXPECT_EQ(rec->got[i].eventTimeNs, ns(kT0Ms + 1000 * static_cast<std::int64_t>(i + 1)));
}

TEST(IntervalTest, NoDataNoPulse) {
  auto rec = std::make_shared<Recorder>();
  Interval iv(10ms, rec);
  iv.onValue(at(kT0Ms));          // starts the clock only
  EXPECT_TRUE(rec->got.empty());
  iv.onValue(at(kT0Ms + 9));      // same bucket
  EXPECT_TRUE(rec->got.empty());
}

TEST(IntervalTest, GridIsEpochAlignedNotAnchoredOnTheFirstValue) {
  // Two Intervals that start on different values fire on the same instants —
  // the property that makes a fill and the live run agree wherever the replay
  // began.
  auto a = std::make_shared<Recorder>();
  auto b = std::make_shared<Recorder>();
  Interval ia(1000ms, a), ib(1000ms, b);
  for (std::int64_t t = 0; t <= 5000; t += 250) ia.onValue(at(kT0Ms + 130 + t));
  for (std::int64_t t = 2000; t <= 5000; t += 250) ib.onValue(at(kT0Ms + 130 + t));
  // b's pulses are a suffix of a's.
  ASSERT_FALSE(b->got.empty());
  ASSERT_GE(a->got.size(), b->got.size());
  const auto off = a->got.size() - b->got.size();
  for (std::size_t i = 0; i < b->got.size(); ++i)
    EXPECT_EQ(a->got[off + i].eventTimeNs, b->got[i].eventTimeNs);
  // and every pulse is fired by the first value past a whole second.
  for (const auto& p : a->got) EXPECT_EQ((p.eventTimeNs / kMsNs - 130) % 1000, 0);
}

TEST(IntervalTest, AGapOfKBoundariesFiresKPulses) {
  auto rec = std::make_shared<Recorder>();
  Interval iv(1000ms, rec);
  iv.onValue(at(kT0Ms + 500));
  iv.onValue(at(kT0Ms + 5500));   // crosses T0+1s … T0+5s
  ASSERT_EQ(rec->got.size(), 5u);
  for (const auto& p : rec->got) EXPECT_EQ(p.eventTimeNs, ns(kT0Ms + 5500));
}

TEST(IntervalTest, UntimedAndOlderValuesMoveNothing) {
  auto rec = std::make_shared<Recorder>();
  Interval iv(1000ms, rec);
  iv.onValue(StreamValue{"X", 1.0, 0, 0});   // no time: does not start it
  iv.onValue(at(kT0Ms + 2500));
  iv.onValue(StreamValue{"X", 1.0, 0, 0});
  iv.onValue(at(kT0Ms + 100));               // out of order: no regression
  iv.onValue(at(kT0Ms + 2900));
  EXPECT_TRUE(rec->got.empty());
  iv.onValue(at(kT0Ms + 3000));
  EXPECT_EQ(rec->got.size(), 1u);
}

TEST(IntervalTest, NonPositivePeriodNeverFires) {
  auto rec = std::make_shared<Recorder>();
  Interval iv(0ms, rec);
  for (std::int64_t t = 0; t < 100; ++t) iv.onValue(at(kT0Ms + t * 1000));
  EXPECT_TRUE(rec->got.empty());
}

TEST(IntervalTest, ShutdownStopsPulses) {
  auto rec = std::make_shared<Recorder>();
  Interval iv(10ms, rec);
  iv.onValue(at(kT0Ms));
  iv.onValue(at(kT0Ms + 10));
  ASSERT_EQ(rec->got.size(), 1u);
  iv.shutdown();
  iv.onValue(at(kT0Ms + 1000));
  EXPECT_EQ(rec->got.size(), 1u);
}

TEST(IntervalTest, MultipleIntervalsAreIndependent) {
  auto r1 = std::make_shared<Recorder>();
  auto r2 = std::make_shared<Recorder>();
  Interval i1(10ms, r1), i2(20ms, r2);
  for (std::int64_t t = 0; t <= 100; t += 5) {
    i1.onValue(at(kT0Ms + t));
    i2.onValue(at(kT0Ms + t));
  }
  EXPECT_EQ(r1->got.size(), 10u);
  EXPECT_EQ(r2->got.size(), 5u);
}

// It owns no thread, so dropping the last owner destroys it outright — the
// property ENC-1065 had to fight for with a timer thread is now structural.
TEST(IntervalTest, DestructionNeedsNoShutdown) {
  auto rec = std::make_shared<Recorder>();
  std::weak_ptr<Interval> weak;
  {
    auto iv = std::make_shared<Interval>(5ms, rec);
    weak = iv;
    iv->onValue(at(kT0Ms));
    iv->onValue(at(kT0Ms + 5));
  }
  EXPECT_TRUE(weak.expired());
  EXPECT_EQ(rec->got.size(), 1u);
}
