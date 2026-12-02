// ENC-1898 / SPEC specs/2026-12-01-chart-fill D-y (B3's `1d` shape), D-r —
// DAILY AND WEEKLY CANDLES BUILD AND FILL.
//
// `TumblingWindow`, `BucketTime` and `Interval` used to refuse any period past
// one hour (TreeBuilder's `MAX_*_MS = 3600000`), so B3's 1d OHLC — four
// single `TumblingWindow -> VectorReducer` trees — was refused UNFILLABLE
// (ENC-1778; its window declared no event-time key past an hour). The
// Let + Pack bar below is the live OHLC shape (OutputKeysTest's `kOhlc`); the
// fill walk refuses it at any period (ENC-1839's chained-history interim), so
// B3's own shape is the one `TheFillWalkPlans...` checks for fillability. The
// cap was a policy limit, not
// a representation one; it is now `eventtime::kMaxPeriodMs`, the same int64
// bound `latenessMs` already had.
//
// Pinned here, each through `buildForRequest` on a POOL-LESS Dispatcher (the
// fill evaluator's replay shape):
//   * the real OHLC tree (Let + one TumblingWindow + Pack of four
//     VectorReducers, `emit:onBucketClose`) at 1d builds, declares a 1d grid,
//     and over a multi-day replay emits one bar per UTC day whose o/h/l/c are
//     exactly the day's first/max/min/last ticks;
//   * a later start (a fill's warm-up point mid-day) reproduces the full run's
//     bars from its first whole day on;
//   * the same at 1w, and for `BucketTime` / `Interval` at 1d;
//   * the default lateness (one period) now spans a day, so a tick up to a day
//     late updates its own day's bar;
//   * the fill walk plans a period's span for periods past an `int` (it read
//     `IsInt`), and a period past the representation bound is still refused.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/OutputKey.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/nodes/EventTimeGrid.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs   = 1'000'000;
constexpr std::int64_t kDayMs  = 86'400'000;
constexpr std::int64_t kWeekMs = 7 * kDayMs;
// A UTC midnight. Not a week boundary: the epoch-aligned week grid starts on
// Thursdays (1970-01-01), so the week test derives its boundaries from the grid.
constexpr std::int64_t kT0Ms   = 1'789'862'400'000LL;
constexpr std::int64_t kStepMs = 20 * 60'000;            // a tick every 20 min

struct Bar {
  std::int64_t bucketStartMs{0};
  std::int64_t eventTimeNs{0};
  double o{0}, h{0}, l{0}, c{0};
  bool operator==(const Bar&) const = default;
};

double num(const Record& r, const char* k) {
  const ArgType* v = recordFind(r, k);
  if (!v) return -1.0;
  if (const double* d = std::get_if<double>(v)) return *d;
  return -2.0;
}

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    Bar b;
    b.bucketStartMs = sv.bucketStartMs;
    b.eventTimeNs   = sv.eventTimeNs;
    if (const Record* r = std::get_if<Record>(&sv.value)) {
      b.o = num(*r, "o"); b.h = num(*r, "h"); b.l = num(*r, "l"); b.c = num(*r, "c");
    } else if (const double* d = std::get_if<double>(&sv.value)) {
      b.o = b.h = b.l = b.c = *d;
    }
    out_.push_back(b);
  }
  void shutdown() noexcept override {}
  std::vector<Bar> out() const { std::lock_guard<std::mutex> lk(mx_); return out_; }
private:
  mutable std::mutex mx_;
  std::vector<Bar> out_;
};

// A deterministic, non-monotone price at offset `t` ms, distinct per minute,
// so a day's first, max, min and last ticks are four different ticks and an
// off-grid straggler has a price of its own.
double priceAt(std::int64_t t) {
  const std::int64_t i = t / 60'000;
  return 100.0 + static_cast<double>((i * 37) % 101) + 0.25 * static_cast<double>(i % 5);
}

std::string ohlc(const char* window) {
  return std::string(R"({
    "key":1,"streamKey":"BTC","field":"px","emit":"onBucketClose",
    "node":{"type":"Let","bindings":{"w":)") + window + R"(},
    "body":{"type":"Pack","fields":{
      "o":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"first"}]},
      "h":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"max"}]},
      "l":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"min"}]},
      "c":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"last"}]}}}}
  })";
}

const std::string kOhlc1d = ohlc(R"({"type":"TumblingWindow","periodMs":86400000})");
const std::string kOhlc1w = ohlc(R"({"type":"TumblingWindow","periodMs":604800000})");

struct Eval {
  std::string      error;   // the build's refusal, if any
  std::vector<OutputKey> keys;
  std::vector<Bar> bars;
};

// One pool-less evaluation: build `json`, replay ticks at offsets `ts` (ms
// from kT0Ms), return what the terminal saw.
Eval replay(const std::string& json, const std::vector<std::int64_t>& ts) {
  Eval run;
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;

  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto sink = std::make_shared<Sink>();
  tree::BuiltChain chain;
  try {
    chain = tree::buildForRequest(d, deps, sink);
  } catch (const std::exception& ex) {
    run.error = ex.what();
    return run;
  }
  run.keys = chain.keys;

  for (const std::int64_t t : ts) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", priceAt(t), payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t) * kMsNs;
    disp.onTick(ev);
  }

  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  run.bars = sink->out();
  return run;
}

std::vector<std::int64_t> every(std::int64_t fromMs, std::int64_t toMs) {
  std::vector<std::int64_t> ts;
  for (std::int64_t t = fromMs; t <= toMs; t += kStepMs) ts.push_back(t);
  return ts;
}

// The bars computed directly from the ticks: one per `periodMs` bucket of the
// epoch-aligned grid that had a tick, in bucket order. Every bucket but the
// last (still open at the end of the data) is closed.
std::vector<Bar> expectedBars(const std::vector<std::int64_t>& ts, std::int64_t periodMs) {
  std::map<std::int64_t, std::vector<std::int64_t>> byBucket;
  for (const std::int64_t t : ts)
    byBucket[eventtime::bucketIndex((kT0Ms + t) * kMsNs, periodMs)].push_back(t);
  std::vector<Bar> out;
  for (const auto& [idx, ticks] : byBucket) {
    std::vector<std::int64_t> s = ticks;
    std::stable_sort(s.begin(), s.end());
    Bar b;
    b.bucketStartMs = eventtime::bucketStartMs(idx, periodMs);
    b.eventTimeNs   = (kT0Ms + s.back()) * kMsNs;
    b.o = priceAt(s.front());
    b.c = priceAt(s.back());
    b.h = b.l = b.o;
    for (const std::int64_t t : s) {
      b.h = std::max(b.h, priceAt(t));
      b.l = std::min(b.l, priceAt(t));
    }
    out.push_back(b);
  }
  out.pop_back();   // the open bucket has not closed
  return out;
}

} // namespace

// ─── 1d OHLC: builds, declares its grid, fills correctly over days ─────────

TEST(DailyCandleReplay, ADailyOhlcTreeBuildsAndDeclaresADayGrid) {
  const Eval r = replay(kOhlc1d, {});
  ASSERT_EQ(r.error, "") << "a 1d OHLC must build (ENC-1778 found it refused)";
  ASSERT_EQ(r.keys.size(), 1u) << "the 1d window declares its event-time key";
  ASSERT_TRUE(r.keys[0].grid.has_value());
  EXPECT_EQ(r.keys[0].grid->i64, kDayMs * kMsNs);
}

TEST(DailyCandleReplay, ADailyOhlcFillsOneExactBarPerDayOverAWeek) {
  // Seven whole days plus the first tick of the eighth, which closes day 7.
  const auto ts  = every(0, 7 * kDayMs);
  const Eval   r  = replay(kOhlc1d, ts);
  ASSERT_EQ(r.error, "");
  const auto want = expectedBars(ts, kDayMs);
  ASSERT_EQ(want.size(), 7u);
  ASSERT_EQ(r.bars.size(), 7u) << "one bar per UTC day of event time";
  for (std::size_t i = 0; i < want.size(); ++i) {
    EXPECT_EQ(r.bars[i].bucketStartMs, kT0Ms + static_cast<std::int64_t>(i) * kDayMs)
        << "bar " << i << " starts at a UTC midnight";
    EXPECT_EQ(r.bars[i], want[i]) << "bar " << i;
  }
  // The data was not degenerate: each day's o/h/l/c are distinct values.
  EXPECT_NE(want[0].o, want[0].c);
  EXPECT_NE(want[0].h, want[0].l);
}

// A fill's warm-up starts at some instant inside a day; from its first whole
// day on, its bars are the full run's bars exactly (the grid is epoch-aligned,
// D-f), and its first bar — the partial day — is the only one that differs.
TEST(DailyCandleReplay, ALaterStartReproducesTheFullRunsDailyBars) {
  const Eval full = replay(kOhlc1d, every(0, 10 * kDayMs));
  const std::int64_t warmup = 2 * kDayMs + 13 * kStepMs;   // day 2, 04:20
  const Eval part = replay(kOhlc1d, every(warmup, 10 * kDayMs));
  ASSERT_EQ(full.error, "");
  ASSERT_EQ(part.error, "");
  ASSERT_EQ(full.bars.size(), 10u);
  ASSERT_EQ(part.bars.size(), 8u);   // days 2 (partial) .. 9
  EXPECT_NE(part.bars[0], full.bars[2]) << "the partial first day is not the full day";
  EXPECT_EQ(part.bars[0].bucketStartMs, full.bars[2].bucketStartMs);
  for (std::size_t i = 1; i < part.bars.size(); ++i)
    EXPECT_EQ(part.bars[i], full.bars[2 + i]) << "day " << 2 + i;
}

// ─── 1w, and the other two window types at 1d ───────────────────────────────

TEST(DailyCandleReplay, AWeeklyOhlcFillsOneExactBarPerGridWeek) {
  const auto ts = every(0, 22 * kDayMs);
  const Eval  r  = replay(kOhlc1w, ts);
  ASSERT_EQ(r.error, "") << "a 1w OHLC must build";
  ASSERT_EQ(r.keys.size(), 1u);
  EXPECT_EQ(r.keys[0].grid->i64, kWeekMs * kMsNs);
  const auto want = expectedBars(ts, kWeekMs);
  ASSERT_GE(want.size(), 3u);
  EXPECT_EQ(r.bars, want);
  for (const Bar& b : r.bars) EXPECT_EQ(b.bucketStartMs % kWeekMs, 0);
}

TEST(DailyCandleReplay, BucketTimeAndIntervalPulseOncePerDay) {
  const auto ts = every(0, 5 * kDayMs);
  const Eval bt = replay(R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":86400000,
            "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}
  })", ts);
  const Eval iv = replay(R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Interval","ms":86400000,
            "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}
  })", ts);
  ASSERT_EQ(bt.error, "");
  ASSERT_EQ(iv.error, "");
  const auto want = expectedBars(ts, kDayMs);
  ASSERT_EQ(bt.bars.size(), 5u);
  ASSERT_EQ(iv.bars.size(), 5u);
  for (std::size_t i = 0; i < want.size(); ++i) {
    // Each samples the day's close, as of the day's own last tick.
    EXPECT_EQ(bt.bars[i].bucketStartMs, want[i].bucketStartMs);
    EXPECT_EQ(bt.bars[i].eventTimeNs, want[i].eventTimeNs);
    EXPECT_DOUBLE_EQ(bt.bars[i].c, want[i].c) << "BucketTime day " << i;
    EXPECT_EQ(iv.bars[i].eventTimeNs, want[i].eventTimeNs);
    EXPECT_DOUBLE_EQ(iv.bars[i].c, want[i].c) << "Interval day " << i;
  }
}

// ─── Lateness: the default (one period) is now a day ───────────────────────

// A tick 20 hours late — past the old one-hour ceiling on any period, inside
// the 1d default lateness — updates its own day, which goes out again whole.
TEST(DailyCandleReplay, ATickLateWithinADayUpdatesItsOwnDailyBar) {
  auto ts = every(0, 3 * kDayMs);
  // Day 0's straggler, arriving after day 1 is well under way (day 1, 08:00).
  const std::int64_t late = 23 * 60 * 60'000 + 50 * 60'000;   // day 0, 23:50
  const auto at = std::find(ts.begin(), ts.end(), kDayMs + 8 * 60 * 60'000);
  ASSERT_NE(at, ts.end());
  ts.insert(at + 1, late);

  const Eval r = replay(kOhlc1d, ts);
  ASSERT_EQ(r.error, "");
  const auto want = expectedBars(ts, kDayMs);   // day 0 includes the straggler
  ASSERT_EQ(want.size(), 3u);
  // Day 0 closes, then is re-sent with the straggler, then days 1 and 2 close.
  // The re-sent bucket reaches the Pack once per field (o, h, l, c), so day 0
  // goes out more than twice; the per-key merge keeps the NEWEST copy of each
  // bar (M5, M8), so that is what must equal the direct computation.
  ASSERT_GT(r.bars.size(), 3u) << "day 0 was re-sent";
  EXPECT_EQ(r.bars[0].bucketStartMs, kT0Ms);
  EXPECT_NE(r.bars[0], want[0]) << "the first send predates the straggler";
  std::map<std::int64_t, Bar> newest;
  for (const Bar& b : r.bars) newest[b.bucketStartMs] = b;
  ASSERT_EQ(newest.size(), 3u);
  std::size_t i = 0;
  for (const auto& [start, b] : newest) EXPECT_EQ(b, want[i++]) << "day " << i - 1;
  // The straggler is day 0's last tick, so it is the re-sent bar's close.
  EXPECT_EQ(newest[kT0Ms].eventTimeNs, (kT0Ms + late) * kMsNs);
  EXPECT_DOUBLE_EQ(newest[kT0Ms].c, priceAt(late));
  EXPECT_NE(r.bars[0].c, priceAt(late));
}

// ─── The fill walk, and the bound that remains ─────────────────────────────

TEST(DailyCandleReplay, TheFillWalkPlansAPeriodsSpanPastAnInt) {
  // 30 days is past INT_MAX ms (~24.8 days): the walk read `IsInt` and would
  // have planned no span for it.
  for (const std::int64_t periodMs : {kDayMs, kWeekMs, 30 * kDayMs}) {
    const std::string json = R"({"key":1,"streamKey":"BTC","field":"px",
      "pipeline":[{"type":"TumblingWindow","periodMs":)" + std::to_string(periodMs) +
      R"(},{"type":"VectorReducer","fn":"max"}]})";
    rapidjson::Document d;
    d.Parse(json.c_str());
    ASSERT_FALSE(d.HasParseError());
    const auto a = engine::analyzeFill(d, util::Config{});
    ASSERT_TRUE(a.fillable()) << periodMs;
    EXPECT_EQ(a.warmup.spanNs, periodMs * kMsNs) << periodMs;
    EXPECT_EQ(replay(json, {}).error, "") << periodMs;
  }
}

TEST(DailyCandleReplay, APeriodPastTheRepresentationBoundIsStillRefused) {
  const std::string over = std::to_string(eventtime::kMaxPeriodMs + 1);
  const std::string max  = std::to_string(eventtime::kMaxPeriodMs);
  for (const std::string type : {"TumblingWindow", "BucketTime", "Interval"}) {
    const char* key = type == "TumblingWindow" ? "periodMs" : "ms";
    auto tree = [&](const std::string& ms) {
      if (type == "TumblingWindow")
        return R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[
          {"type":"TumblingWindow","periodMs":)" + ms +
          R"(},{"type":"VectorReducer","fn":"max"}]})";
      return R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":")" + type +
          R"(","ms":)" + ms +
          R"(,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}})";
    };
    const Eval bad = replay(tree(over), {});
    EXPECT_NE(bad.error.find(type + ": '" + key + "' exceeds maximum"), std::string::npos)
        << type << ": " << bad.error;
    EXPECT_EQ(replay(tree(max), {}).error, "") << type << " at exactly the bound";
  }
}

// The key-flow pass runs before the builders and multiplies the period into
// nanoseconds. An over-limit period below another window (a rollup) must be
// refused by name there, not wrap around int64 into a nonsense "misaligned
// rollup" (review finding on ENC-1898).
TEST(DailyCandleReplay, AnOverLimitRollupIsRefusedByNameNotByAWrappedPeriod) {
  for (const char* period : {"5000000000000", "20000000000000"}) {
    const std::string json = std::string(R"({"key":1,"streamKey":"BTC","field":"px",
      "pipeline":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"last"},
                  {"type":"TumblingWindow","periodMs":)") + period +
      R"(},{"type":"VectorReducer","fn":"last"}]})";
    const Eval r = replay(json, {});
    EXPECT_NE(r.error.find("TumblingWindow: 'periodMs' exceeds maximum"), std::string::npos)
        << period << ": " << r.error;
  }
  // BucketTime below a window, the same.
  const Eval bt = replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"last"},
                {"type":"BucketTime","ms":20000000000000,"child":{"type":"Worker","fn":"last"}}]})", {});
  EXPECT_NE(bt.error.find("BucketTime: 'ms' exceeds maximum"), std::string::npos) << bt.error;
}
