// ENC-1911 — a BucketTime's grid offset, DECLARED on the tree (`offsetMs`).
//
// Since ENC-1898 lifted the one-hour period cap, a weekly bucket is counted
// from the Unix epoch, 1 Jan 1970 — a Thursday — so every weekly bar runs
// Thursday to Wednesday. Nick's ruling (2026-12-03): the week start is the
// manifest's to declare, never hard-coded, as an ADDITIVE offset on the natural
// epoch grid; with nothing declared a weekly bar stays Thursday-aligned and is
// not refused.
//
// Pinned here, each through `buildForRequest` and a real pool-less Dispatcher
// (the fill replay shape) unless it is pure arithmetic:
//   1. the grid arithmetic against hand-worked boundaries;
//   2. a weekly BucketTime anchored on Monday (offsetMs = 4 days) and on Sunday
//      (3 days) puts every bar on that weekday's UTC midnight, and an
//      unanchored one stays on Thursday — exactly as an explicit 0, a whole
//      period, and today's tree without the member;
//   3. history = live for an anchored weekly tree: stragglers delivered after
//      their week closed converge, through the per-key merge, on the fill
//      (the same ticks in event-time order), and both equal an oracle
//      computed here from the ticks;
//   4. a mistyped offset, and one on a window that does not honour it, are
//      refused; a rollup across grids whose phases do not line up is refused,
//      and two keys on differently-shifted grids are different keys.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/KeyFlow.hpp"
#include "krn/OutputKey.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/EventTimeGrid.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Responder.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <iterator>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs   = 1'000'000;
constexpr std::int64_t kHourMs = 3'600'000;
constexpr std::int64_t kDayMs  = 86'400'000;
constexpr std::int64_t kWeekMs = 7 * kDayMs;

constexpr std::int64_t kMonday = 4 * kDayMs;   // the epoch is a Thursday
constexpr std::int64_t kSunday = 3 * kDayMs;

// 2026-11-23T00:00:00Z, a Monday (`date -u -d 2026-11-23 +%s`).
constexpr std::int64_t kMon23Nov = 1'795'392'000'000LL;

// 0 = Sunday … 6 = Saturday, worked from the epoch's day count alone (day 0
// was a Thursday), so it shares no arithmetic with the grid under test.
int weekdayOf(std::int64_t ms) {
  std::int64_t days = ms / kDayMs;
  if (ms % kDayMs != 0 && ms < 0) --days;
  return static_cast<int>(((days + 4) % 7 + 7) % 7);
}

struct Tick { std::int64_t ms; double px; };   // absolute event time, epoch ms

// Four weeks of ticks every 6 hours from Monday 23 Nov 03:00 UTC; px names
// its tick.
std::vector<Tick> fourWeeks() {
  std::vector<Tick> t;
  double px = 1;
  for (std::int64_t ms = kMon23Nov + 3 * kHourMs; ms < kMon23Nov + 4 * kWeekMs;
       ms += 6 * kHourMs)
    t.push_back({ms, px++});
  return t;
}

// Live: every 21:00 tick arrives 2.5 days late — inside the default lateness
// (one period, a week). Whichever weekday a week starts on, its LAST tick is a
// 21:00 one, so each anchor sees a closed week re-fired by a straggler.
std::vector<Tick> asLive(const std::vector<Tick>& ordered) {
  std::vector<std::pair<std::int64_t, Tick>> arrivals;
  for (std::size_t i = 0; i < ordered.size(); ++i)
    arrivals.push_back({ordered[i].ms + (ordered[i].ms % kDayMs == 21 * kHourMs ? 60 * kHourMs : 0), ordered[i]});
  std::stable_sort(arrivals.begin(), arrivals.end(),
                   [](const auto& a, const auto& b) { return a.first < b.first; });
  std::vector<Tick> out;
  for (auto& [_, t] : arrivals) out.push_back(t);
  return out;
}

struct Merged { std::int64_t watermarkNs; double value; std::int64_t eventTimeNs; };

// Per bucket key, the record with the HIGHER watermark wins (DynaCharting's
// per-key merge, ENC-1784).
std::map<std::int64_t, Merged> run(const std::string& bucketTimeExtra,
                                   const std::vector<Tick>& ticks,
                                   std::size_t* sends = nullptr) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  std::map<std::int64_t, Merged> merged;
  auto responder = std::make_shared<nodes::Responder>(
      [&merged, sends](const server::RequestKey&, const StreamValue& sv) {
        if (sends) ++*sends;
        const double* d = std::get_if<double>(&sv.value);
        ASSERT_NE(d, nullptr);
        auto it = merged.find(sv.bucketStartMs);
        if (it == merged.end() || sv.watermarkNs > it->second.watermarkNs)
          merged[sv.bucketStartMs] = Merged{sv.watermarkNs, *d, sv.eventTimeNs};
      },
      server::RequestKey{1});
  const std::string json =
      R"({"key":1,"streamKey":"BTC","field":"px",
          "node":{"type":"BucketTime","ms":604800000)" + bucketTimeExtra + R"(,
                  "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}})";
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, responder);
  for (const auto& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", t.px, payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = t.ms * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return merged;
}

// The oracle: per week starting on `offsetMs` past the epoch's grid, the last
// tick by event time; the newest week is still open and never fires.
std::map<std::int64_t, Tick> oracleBars(const std::vector<Tick>& ticks, std::int64_t offsetMs) {
  std::map<std::int64_t, Tick> bars;
  for (const Tick& t : ticks) {
    std::int64_t start = t.ms - ((t.ms - offsetMs) % kWeekMs + kWeekMs) % kWeekMs;
    auto it = bars.find(start);
    if (it == bars.end() || t.ms > it->second.ms) bars[start] = t;
  }
  if (!bars.empty()) bars.erase(std::prev(bars.end()));
  return bars;
}

void expectBarsOnWeekday(const std::map<std::int64_t, Merged>& bars, int weekday,
                         const char* what) {
  ASSERT_GE(bars.size(), 3u) << what;
  for (const auto& [start, _] : bars) {
    EXPECT_EQ(start % kDayMs, 0) << what << ": bar " << start << " is not on a UTC midnight";
    EXPECT_EQ(weekdayOf(start), weekday) << what << ": bar " << start;
  }
}

void expectEqualsOracle(const std::map<std::int64_t, Merged>& got,
                        const std::vector<Tick>& ticks, std::int64_t offsetMs,
                        const char* what) {
  const auto want = oracleBars(ticks, offsetMs);
  ASSERT_EQ(got.size(), want.size()) << what;
  for (const auto& [start, t] : want) {
    auto it = got.find(start);
    ASSERT_NE(it, got.end()) << what << ": no bar at " << start;
    EXPECT_EQ(it->second.value, t.px) << what << ": bar " << start;
    EXPECT_EQ(it->second.eventTimeNs, t.ms * kMsNs) << what << ": bar " << start;
  }
}

tree::BuiltChain buildOnly(const char* json) {
  static AtomicStore store;
  static Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  auto sink = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{1});
  return tree::buildForRequest(d, deps, sink);
}

} // namespace

// ─── 1. The arithmetic ──────────────────────────────────────────────────────

TEST(WeeklyBucketOffset, GridArithmeticPinsKnownWeekStarts) {
  // Wednesday 2026-12-02T12:00Z (`date -u -d 2026-12-02T12:00 +%s`).
  const std::int64_t wedNs = 1'796'212'800'000LL * kMsNs;
  struct Row { std::int64_t offsetMs; std::int64_t startMs; };
  const Row rows[] = {
    {0,       1'795'651'200'000LL},   // Thursday 26 Nov — the epoch alignment
    {kMonday, 1'795'996'800'000LL},   // Monday 30 Nov
    {kSunday, 1'795'910'400'000LL},   // Sunday 29 Nov
  };
  for (const auto& r : rows) {
    const auto idx = eventtime::bucketIndex(wedNs, kWeekMs, r.offsetMs);
    EXPECT_EQ(eventtime::bucketStartMs(idx, kWeekMs, r.offsetMs), r.startMs) << r.offsetMs;
  }
  // An instant exactly on a shifted boundary starts its bar.
  const std::int64_t mon = 1'795'996'800'000LL;
  EXPECT_EQ(eventtime::bucketStartMs(eventtime::bucketIndex(mon * kMsNs, kWeekMs, kMonday),
                                     kWeekMs, kMonday), mon);
  EXPECT_EQ(eventtime::bucketStartMs(eventtime::bucketIndex(mon * kMsNs - 1, kWeekMs, kMonday),
                                     kWeekMs, kMonday), mon - kWeekMs);
  // Pre-epoch still floors.
  EXPECT_EQ(eventtime::bucketStartMs(eventtime::bucketIndex(-1, kWeekMs, kMonday),
                                     kWeekMs, kMonday), kMonday - kWeekMs);
  // Normalization: the same grid modulo the period, any sign.
  EXPECT_EQ(eventtime::normalizeOffsetMs(kMonday + 3 * kWeekMs, kWeekMs), kMonday);
  EXPECT_EQ(eventtime::normalizeOffsetMs(-3 * kDayMs, kWeekMs), kMonday);
  EXPECT_EQ(eventtime::normalizeOffsetMs(kWeekMs, kWeekMs), 0);
  EXPECT_EQ(eventtime::normalizeOffsetMs(0, kWeekMs), 0);
}

// ─── 2. Anchored and unanchored weekly bars, through a real tree ────────────

TEST(WeeklyBucketOffset, AMondayAnchoredWeekStartsOnMonday) {
  const auto ticks = fourWeeks();
  const auto bars = run(R"(,"offsetMs":345600000)", ticks);
  expectBarsOnWeekday(bars, 1, "Monday");
  expectEqualsOracle(bars, ticks, kMonday, "Monday");
  EXPECT_EQ(bars.begin()->first, kMon23Nov) << "the first week is Monday 23 Nov";
}

TEST(WeeklyBucketOffset, ASundayAnchoredWeekStartsOnSunday) {
  const auto ticks = fourWeeks();
  const auto bars = run(R"(,"offsetMs":259200000)", ticks);
  expectBarsOnWeekday(bars, 0, "Sunday");
  expectEqualsOracle(bars, ticks, kSunday, "Sunday");
  EXPECT_EQ(bars.begin()->first, kMon23Nov - kDayMs) << "the first week is Sunday 22 Nov";
}

TEST(WeeklyBucketOffset, AnUnanchoredWeekStaysOnThursdayExactlyAsToday) {
  const auto ticks = fourWeeks();
  const auto today = run("", ticks);   // the tree as it was written before ENC-1911
  expectBarsOnWeekday(today, 4, "unanchored");
  expectEqualsOracle(today, ticks, 0, "unanchored");
  // An explicit 0 and a whole period are the same grid, record for record.
  for (const char* extra : {R"(,"offsetMs":0)", R"(,"offsetMs":604800000)",
                            R"(,"offsetMs":-1209600000)"}) {
    const auto same = run(extra, ticks);
    ASSERT_EQ(same.size(), today.size()) << extra;
    for (const auto& [start, m] : today) {
      auto it = same.find(start);
      ASSERT_NE(it, same.end()) << extra << " bar " << start;
      EXPECT_EQ(it->second.value, m.value) << extra;
      EXPECT_EQ(it->second.eventTimeNs, m.eventTimeNs) << extra;
      EXPECT_EQ(it->second.watermarkNs, m.watermarkNs) << extra;
    }
  }
}

TEST(WeeklyBucketOffset, ANegativeOffsetIsTheSameGridAsItsPositiveResidue) {
  const auto ticks = fourWeeks();
  const auto a = run(R"(,"offsetMs":-259200000)", ticks);   // -3 days = +4 days
  expectBarsOnWeekday(a, 1, "-3 days");
  expectEqualsOracle(a, ticks, kMonday, "-3 days");
}

// ─── 3. History = live, anchored ────────────────────────────────────────────

TEST(WeeklyBucketOffset, AnAnchoredWeeklyTreeConvergesLiveWithTheFill) {
  const auto fill = fourWeeks();
  const auto live = asLive(fill);
  ASSERT_FALSE(std::is_sorted(live.begin(), live.end(),
                              [](const Tick& a, const Tick& b) { return a.ms < b.ms; }));
  for (const auto& [extra, offset, weekday] :
       {std::tuple{R"(,"offsetMs":345600000)", kMonday, 1},
        std::tuple{R"(,"offsetMs":259200000)", kSunday, 0},
        std::tuple{"", std::int64_t{0}, 4}}) {
    std::size_t liveSends = 0, fillSends = 0;
    const auto l = run(extra, live, &liveSends);
    const auto r = run(extra, fill, &fillSends);
    EXPECT_EQ(fillSends, r.size()) << extra << ": in order, each week fires once";
    EXPECT_GT(liveSends, l.size())
        << extra << ": no straggler re-fired its closed week, so this proves nothing";
    expectBarsOnWeekday(r, weekday, extra);
    expectEqualsOracle(r, fill, offset, extra);   // the fill is the oracle
    ASSERT_EQ(l.size(), r.size()) << extra;
    for (const auto& [start, m] : r) {
      auto it = l.find(start);
      ASSERT_NE(it, l.end()) << extra << " live lacks bar " << start;
      EXPECT_EQ(it->second.value, m.value) << extra << ": live != fill at " << start;
      EXPECT_EQ(it->second.eventTimeNs, m.eventTimeNs) << extra << " at " << start;
    }
  }
}

// ─── 4. Refusals and key identity ───────────────────────────────────────────

TEST(WeeklyBucketOffset, AMistypedOffsetIsRefusedAtBuild) {
  for (const char* json : {
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"BucketTime","ms":604800000,"offsetMs":"monday",
                     "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"BucketTime","ms":604800000,"offsetMs":1.5,
                     "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}})"}) {
    EXPECT_ANY_THROW(buildOnly(json)) << json;
  }
}

TEST(WeeklyBucketOffset, AnOffsetOnAWindowThatIgnoresItIsRefused) {
  for (const char* json : {
         R"({"key":1,"streamKey":"BTC","field":"px",
             "pipeline":[{"type":"TumblingWindow","periodMs":604800000,"offsetMs":345600000},
                         {"type":"VectorReducer","fn":"max"}]})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"Interval","ms":604800000,"offsetMs":345600000,
                     "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}})"}) {
    try {
      buildOnly(json);
      ADD_FAILURE() << "built: " << json;
    } catch (const std::exception& ex) {
      EXPECT_NE(std::string(ex.what()).find("offsetMs"), std::string::npos) << ex.what();
    }
  }
}

TEST(WeeklyBucketOffset, TheKeyCarriesItsPhase) {
  const OutputKey thu = OutputKey::eventTimeBucket(kWeekMs);
  const OutputKey mon = OutputKey::eventTimeBucket(kWeekMs, kMonday);
  EXPECT_EQ(thu.gridOffsetNs, 0);
  EXPECT_EQ(mon.gridOffsetNs, kMonday * kMsNs);
  EXPECT_NE(thu, mon) << "two shifted grids are different keys";
  EXPECT_NO_THROW(validateOutputKey(mon, "test"));
  OutputKey bad = mon;
  bad.gridOffsetNs = kWeekMs * kMsNs;   // not inside one step
  EXPECT_ANY_THROW(validateOutputKey(bad, "test"));
  bad.gridOffsetNs = -1;
  EXPECT_ANY_THROW(validateOutputKey(bad, "test"));
}

TEST(WeeklyBucketOffset, ARollupWhosePhaseIsOffTheUpstreamGridIsRefused) {
  // Daily bars upstream. A week starting Monday falls on day boundaries, so it
  // is a clean rollup of a midnight-aligned day; of a noon-aligned day it is not.
  KeyFlowState midnight;
  midnight.mayKeys = {OutputKey::eventTimeBucket(kDayMs)};
  KeyFlowState noon;
  noon.mayKeys = {OutputKey::eventTimeBucket(kDayMs, kDayMs / 2)};
  const std::int64_t weekNs = kWeekMs * kMsNs;
  EXPECT_NO_THROW(KeyFlowContext::refuseMisalignedRollup(midnight, weekNs, "W", "p", 0));
  EXPECT_NO_THROW(KeyFlowContext::refuseMisalignedRollup(midnight, weekNs, "W", "p",
                                                         kMonday * kMsNs));
  EXPECT_ANY_THROW(KeyFlowContext::refuseMisalignedRollup(noon, weekNs, "W", "p", 0));
  EXPECT_NO_THROW(KeyFlowContext::refuseMisalignedRollup(noon, weekNs, "W", "p",
                                                         (kMonday + kDayMs / 2) * kMsNs));
}
