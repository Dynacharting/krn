// ENC-1840 / chart-fill SPEC D-g, D-h — a Worker replaces a re-sent bucket
// instead of counting it twice.
//
// A window re-sends a bucket when a late value updates it (ENC-1762, ENC-1823).
// The consumer merges per bucket key, newest view wins (here: the later
// emission, since the Responder's watermark rises strictly with every send).
// The property every test pins: the merged per-key output after a re-send
// EQUALS the merged output of a run that saw only the newer copy.
#include "krn/nodes/Worker.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/StreamValue.hpp"
#include "krn/nodes/INode.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx);
    got.push_back(sv);
  }
  void shutdown() noexcept override {}
  std::mutex mx;
  std::vector<StreamValue> got;
};

double asDouble(const ArgType& v) {
  if (auto d = std::get_if<double>(&v)) return *d;
  if (auto i = std::get_if<int>(&v)) return *i;
  return -1e300;
}

// A Worker over a FunctionMap builtin, as `fnFromName` builds a plain one.
Worker::Fn builtin(const std::string& name) {
  auto f = FunctionMap::instance().getFunction(name);
  return [f](Span<const ArgType> xs) -> ArgType {
    std::vector<double> v;
    for (const auto& x : xs) v.push_back(asDouble(x));
    return ArgType{f(v)};
  };
}

struct In { std::int64_t key; double v; };

// Feed `ins` (bucket key, value; event time = key) and merge per key, the
// later emission winning. Also returns every emission.
std::map<std::int64_t, double> run(const Worker::Fn& fn, const std::vector<In>& ins,
                                   std::vector<StreamValue>* all = nullptr) {
  auto sink = std::make_shared<Sink>();
  Worker w(fn, sink);
  for (const auto& i : ins)
    w.onValue(StreamValue{"BTC", ArgType{i.v}, i.key, i.key * 1'000'000});
  std::map<std::int64_t, double> merged;
  for (const auto& sv : sink->got) merged[sv.bucketStartMs] = asDouble(sv.value);
  if (all) *all = sink->got;
  return merged;
}

constexpr std::int64_t K0 = 1'789'862'400'000LL;
constexpr std::int64_t K1 = K0 + 60'000;
constexpr std::int64_t K2 = K0 + 120'000;
constexpr std::int64_t K3 = K0 + 180'000;

// Every accumulating builtin a chart reaches for: running sum, count, mean,
// first (an open), diff (newest minus oldest), cumulative return, stddev.
const std::vector<std::string> kFns = {
  "sum", "count", "mean", "first", "diff", "cumulative_return", "stddev"};

} // namespace

// The common case: a window re-sends the bucket it just closed, before the
// next one. The re-send replaces it; it is not one more value.
TEST(WorkerReSentBucket, AReSentLatestBucketReplacesItsEarlierView) {
  for (const auto& fn : kFns) {
    const auto live  = run(builtin(fn), {{K0, 10}, {K1, 20}, {K1, 25}});
    const auto newer = run(builtin(fn), {{K0, 10}, {K1, 25}});
    EXPECT_EQ(live, newer) << fn;
  }
}

// A re-sent OLDER bucket changes the prefix of every later bucket the Worker
// holds, so those are recomputed and re-sent too — in key order, each under
// its own key — and the merged state equals the newer-only run's.
TEST(WorkerReSentBucket, AReSentOlderBucketRecomputesEveryLaterBucket) {
  for (const auto& fn : kFns) {
    std::vector<StreamValue> all;
    const auto live  = run(builtin(fn), {{K0, 10}, {K1, 20}, {K2, 30}, {K1, 26}, {K3, 40}},
                           &all);
    const auto newer = run(builtin(fn), {{K0, 10}, {K1, 26}, {K2, 30}, {K3, 40}});
    EXPECT_EQ(live, newer) << fn;
    // The re-send emitted K1 then K2, each with its own event time.
    ASSERT_EQ(all.size(), 6u) << fn;
    EXPECT_EQ(all[3].bucketStartMs, K1) << fn;
    EXPECT_EQ(all[4].bucketStartMs, K2) << fn;
    EXPECT_EQ(all[4].eventTimeNs, K2 * 1'000'000) << fn;
  }
}

// A re-send can open a bucket the Worker never held (the window's bucket had
// no data for this symbol when it first closed). It goes in key order.
TEST(WorkerReSentBucket, ALateNewBucketIsPlacedInKeyOrder) {
  for (const auto& fn : kFns) {
    const auto live  = run(builtin(fn), {{K0, 10}, {K2, 30}, {K1, 20}});
    const auto inOrd = run(builtin(fn), {{K0, 10}, {K1, 20}, {K2, 30}});
    EXPECT_EQ(live, inOrd) << fn;
  }
}

// Re-sent twice: the newest view wins, still counted once.
TEST(WorkerReSentBucket, ABucketReSentTwiceCountsOnceAsItsNewestView) {
  const auto live  = run(builtin("sum"), {{K0, 1}, {K1, 2}, {K1, 3}, {K2, 5}, {K1, 4}});
  const auto newer = run(builtin("sum"), {{K0, 1}, {K1, 4}, {K2, 5}});
  EXPECT_EQ(live, newer);
  EXPECT_EQ(live.at(K2), 10.0);
}

// Unkeyed values (a raw Listener stream) are appended as before: every value
// counts, one output per input.
TEST(WorkerReSentBucket, UnkeyedValuesStillAccumulate) {
  std::vector<StreamValue> all;
  run(builtin("sum"), {{0, 1}, {0, 1}, {0, 1}}, &all);
  ASSERT_EQ(all.size(), 3u);
  EXPECT_EQ(asDouble(all[2].value), 3.0);
  EXPECT_EQ(all[2].bucketStartMs, 0);
}

// Symbols keep separate accumulators: the same key under another symbol is
// not a re-send.
TEST(WorkerReSentBucket, TheKeyIsPerSymbol) {
  auto sink = std::make_shared<Sink>();
  Worker w(builtin("sum"), sink);
  w.onValue(StreamValue{"A", ArgType{1.0}, K0, K0 * 1'000'000});
  w.onValue(StreamValue{"B", ArgType{2.0}, K0, K0 * 1'000'000});
  w.onValue(StreamValue{"A", ArgType{3.0}, K1, K1 * 1'000'000});
  ASSERT_EQ(sink->got.size(), 3u);
  EXPECT_EQ(asDouble(sink->got[2].value), 4.0);
}

// A throwing fn leaves the accumulator as it was: the replaced view is
// restored, so the next value sees the old one.
TEST(WorkerReSentBucket, AThrowOnAReSendRestoresTheEarlierView) {
  Worker::Fn sumUnlessNeg = [](Span<const ArgType> xs) -> ArgType {
    double s = 0;
    for (const auto& x : xs) {
      if (asDouble(x) < 0) throw std::runtime_error("negative");
      s += asDouble(x);
    }
    return ArgType{s};
  };
  std::vector<StreamValue> all;
  const auto live = run(sumUnlessNeg, {{K0, 1}, {K1, 2}, {K1, -1}, {K2, 4}}, &all);
  EXPECT_EQ(all.size(), 3u) << "the throwing re-send emits nothing";
  EXPECT_EQ(live.at(K2), 7.0) << "K1 still holds its earlier view, 2";
}

// Review finding (ENC-1840): past MAX_ACC (1000) entries every output runs over
// its own last-1000 window, so a re-sent entry and every later one must be
// recomputed over THEIR windows, not a cut-down prefix.
TEST(WorkerReSentBucket, AReSendInAFullAccumulatorRecomputesOverFullWindows) {
  for (const std::size_t n : {std::size_t{1005}, std::size_t{2500}}) {
    for (const auto& fn : {std::string("count"), std::string("sum"), std::string("first")}) {
      std::vector<In> live, newer;
      for (std::size_t k = 0; k < n; ++k) {
        const In in{K0 + static_cast<std::int64_t>(k) * 60'000, static_cast<double>(k % 97)};
        live.push_back(in);
        newer.push_back(in);
      }
      // Re-send the bucket 3 from the end.
      const std::size_t r = n - 3;
      live.push_back({live[r].key, 500.0});
      newer[r].v = 500.0;
      EXPECT_EQ(run(builtin(fn), live), run(builtin(fn), newer)) << fn << " n=" << n;
    }
  }
}

// A re-send so far back that its window was already trimmed (more than
// MAX_ACC entries behind the newest) cannot be recomputed exactly: dropped,
// counted, and nothing emitted.
TEST(WorkerReSentBucket, AReSendOlderThanTheHeldHistoryIsDroppedNotMiscounted) {
  auto sink = std::make_shared<Sink>();
  Worker w(builtin("count"), sink);
  constexpr std::size_t n = 2500;
  for (std::size_t k = 0; k < n; ++k) {
    const std::int64_t key = K0 + static_cast<std::int64_t>(k) * 60'000;
    w.onValue(StreamValue{"BTC", ArgType{1.0}, key, key * 1'000'000});
  }
  ASSERT_EQ(sink->got.size(), n);
  const std::int64_t old = K0 + static_cast<std::int64_t>(n - 1500) * 60'000;
  w.onValue(StreamValue{"BTC", ArgType{9.0}, old, old * 1'000'000});
  EXPECT_EQ(sink->got.size(), n) << "nothing emitted for an unrecoverable re-send";
  EXPECT_EQ(w.lateDropped(), 1u);
  // A re-send inside the held history still works.
  const std::int64_t near = K0 + static_cast<std::int64_t>(n - 2) * 60'000;
  w.onValue(StreamValue{"BTC", ArgType{9.0}, near, near * 1'000'000});
  EXPECT_EQ(sink->got.size(), n + 2);
  EXPECT_EQ(asDouble(sink->got.back().value), 1000.0);
}
