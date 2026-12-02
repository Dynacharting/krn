// ENC-1853 / chart-fill SPEC (history = live; refuse, never approximate;
// lateness per ENC-1823, D-g) — a window downstream of another window must
// accept every bucket the upstream one can RE-SEND. The upstream window accepts
// a straggler at event time t >= latest - its lateness and re-sends that bucket
// at an event time >= t; the downstream window has seen no later event time, so
// it accepts the re-send whenever its own lateness is at least the upstream's.
// Shorter, live dropped the re-send (window.late_dropped) that a fill — the
// same ticks in event-time order, no stragglers — keeps. Such a tree is now
// refused at build.
//
// Each end-to-end case runs one tree twice through a real, pool-less
// Dispatcher into a Responder: LIVE (a straggler arrives late) and FILL (the
// same ticks in event-time order). The consumer is the per-key merge (the
// last value sent for a bucket key wins). Either the tree is refused at build,
// or live merges to exactly what the fill merges to.
#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/Responder.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight

struct Tick {
  std::int64_t ms;
  double       px;
  std::string  sym = "BTC";
};

std::string show(const ArgType& v) {
  std::ostringstream os;
  if (auto d = std::get_if<double>(&v)) { os << *d; return os.str(); }
  if (auto i = std::get_if<int>(&v))    { os << *i; return os.str(); }
  return "?";
}

using Merged = std::map<std::pair<std::string, std::int64_t>, std::string>;

// nullopt: refused at build for its lateness (ENC-1853).
std::optional<Merged> run(const std::string& json, const std::vector<Tick>& ticks,
                          std::string* refusal = nullptr) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  Merged merged;
  auto responder = std::make_shared<nodes::Responder>(
      [&merged](const server::RequestKey&, const StreamValue& sv) {
        merged[{sv.symbol, sv.bucketStartMs - kT0Ms}] = show(sv.value);
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  tree::BuiltChain chain;
  try {
    chain = tree::buildForRequest(d, deps, responder);
  } catch (const std::exception& ex) {
    const std::string what = ex.what();
    if (what.find("ENC-1853") == std::string::npos) throw;
    if (refusal) *refusal = what;
    return std::nullopt;
  }
  for (const auto& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", t.px, payload->GetAllocator());
    Event ev;
    ev.symbol      = t.sym;
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return merged;
}

std::vector<Tick> inEventTimeOrder(std::vector<Tick> ticks) {
  std::stable_sort(ticks.begin(), ticks.end(),
                   [](const Tick& a, const Tick& b) { return a.ms < b.ms; });
  return ticks;
}

// The ticket's ticks: px = s every second for s = 0..400, then a straggler at
// 100.9 s, then 460.5 s.
std::vector<Tick> ticketTicks() {
  std::vector<Tick> t;
  for (std::int64_t s = 0; s <= 400; ++s) t.push_back({s * 1000, static_cast<double>(s)});
  t.push_back({100'900, -100'000.0});   // the 1 s bucket at 100 s changes
  t.push_back({460'500, 0.5});
  return t;
}

// [TumblingWindow 1 s (upLatenessMs), last, TumblingWindow 60 s (downLateness), sum]
std::string rollup(std::int64_t upLatenessMs, std::optional<std::int64_t> downLatenessMs,
                   const char* downType = "TumblingWindow") {
  std::string down = std::string(R"({"type":")") + downType + R"(","periodMs":60000)";
  if (downLatenessMs) down += R"(,"latenessMs":)" + std::to_string(*downLatenessMs);
  down += "}";
  return R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[)"
         R"({"type":"TumblingWindow","periodMs":1000,"latenessMs":)" +
         std::to_string(upLatenessMs) +
         R"(},{"type":"VectorReducer","fn":"last"},)" + down +
         R"(,{"type":"VectorReducer","fn":"sum"}]})";
}

} // namespace

// The ticket's tree. Before ENC-1853 it built, and live merged 5370 at key
// 60000 while the fill merged the straggler in: the 60 s window (default
// lateness, one period) dropped the 1 s window's re-send of bucket 100 s.
TEST(RollupLateness, ShorterDownstreamLatenessIsRefusedNotDroppedLive) {
  const auto json  = rollup(600'000, std::nullopt);
  const auto ticks = ticketTicks();
  std::string why;
  const auto live = run(json, ticks, &why);
  const auto fill = run(json, inEventTimeOrder(ticks));
  ASSERT_FALSE(live.has_value()) << "the tree built; live and fill differ at 60000: live "
                                 << live->at({"BTC", 60'000}) << " fill " << fill->at({"BTC", 60'000});
  ASSERT_FALSE(fill.has_value());
  EXPECT_NE(why.find("TumblingWindow at pipeline[2]"), std::string::npos) << why;
  EXPECT_NE(why.find("60000 ms, shorter than the 600000 ms"), std::string::npos) << why;
  EXPECT_NE(why.find("pipeline[0]"), std::string::npos) << why;
}

// One millisecond short is still refused: the bound is exact, not a margin.
TEST(RollupLateness, OneMillisecondShortIsRefused) {
  std::string why;
  EXPECT_FALSE(run(rollup(600'000, 599'999), {}, &why).has_value());
  EXPECT_NE(why.find("599999 ms, shorter than the 600000 ms"), std::string::npos) << why;
}

// Declaring the downstream lateness at least as long as the upstream one builds,
// and live merges exactly what the fill merges — including the straggler.
TEST(RollupLateness, EqualOrLongerDownstreamLatenessBuildsAndLiveEqualsFill) {
  const auto ticks = ticketTicks();
  for (std::int64_t down : {600'000LL, 900'000LL}) {
    const auto json = rollup(600'000, down);
    const auto live = run(json, ticks);
    const auto fill = run(json, inEventTimeOrder(ticks));
    ASSERT_TRUE(live.has_value()) << down;
    ASSERT_TRUE(fill.has_value()) << down;
    EXPECT_EQ(*live, *fill) << "downstream lateness " << down;
    // The straggler is in: sum of 60..119 with 100 replaced by -100000 (the ticket's fill).
    EXPECT_EQ(fill->at({"BTC", 60'000}), "-94730") << down;
  }
}

// The default rollup (both windows at their default lateness, one period) is
// unaffected: 1 s of reach under a 60 s window. A straggler inside 1 s is kept
// live as in the fill.
TEST(RollupLateness, DefaultLatenessRollupStillBuilds) {
  const std::string json =
      R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[)"
      R"({"type":"TumblingWindow","periodMs":1000},{"type":"VectorReducer","fn":"last"},)"
      R"({"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"sum"}]})";
  std::vector<Tick> ticks;
  for (std::int64_t s = 0; s <= 130; ++s) ticks.push_back({s * 1000, static_cast<double>(s)});
  ticks.push_back({129'900, -1.0});   // inside the 1 s window's 1 s lateness
  ticks.push_back({190'500, 0.5});
  const auto live = run(json, ticks);
  const auto fill = run(json, inEventTimeOrder(ticks));
  ASSERT_TRUE(live.has_value());
  ASSERT_TRUE(fill.has_value());
  EXPECT_EQ(*live, *fill);
}

// A Worker between the windows passes the reach on; it does not hide it.
TEST(RollupLateness, ReachPassesThroughANonBucketingStage) {
  const std::string json =
      R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[)"
      R"({"type":"TumblingWindow","periodMs":1000,"latenessMs":600000},)"
      R"({"type":"VectorReducer","fn":"last"},{"type":"Worker","fn":"sum"},)"
      R"({"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"sum"}]})";
  std::string why;
  EXPECT_FALSE(run(json, {}, &why).has_value());
  EXPECT_NE(why.find("TumblingWindow at pipeline[3]"), std::string::npos) << why;
}

// The ruling binds a window only to what is UPSTREAM of it: a longer lateness
// downstream than upstream is fine.
TEST(RollupLateness, LongerUpstreamOnlyMatters) {
  EXPECT_TRUE(run(rollup(1'000, 600'000), {}).has_value());
}

// ---------------------------------------------------------------------------
// The bound assumes every value reaching the window came through the
// re-sending window's clock. A window keeps one event-time clock for all
// symbols, so values that advanced separately can carry it ahead of the
// re-sending window by a gap nothing declares, and no lateness is enough
// (found by the ENC-1853 review; each built before, with live != fill).

namespace {

// A fast symbol every second to 400 s; a slow one to 100 s, then 130.5 s; then
// a straggler for the slow one at 80.9 s, inside its window's 60 s lateness.
std::vector<Tick> skewTicks(const std::string& fast, const std::string& slow) {
  std::vector<Tick> t;
  for (std::int64_t s = 0; s <= 400; ++s) {
    t.push_back({s * 1000 + 200, static_cast<double>(s), fast});
    if (s <= 100) t.push_back({s * 1000 + 500, static_cast<double>(s), slow});
    if (s == 130) t.push_back({130'500, 130.0, slow});
  }
  t.push_back({80'900, -100'000.0, slow});
  return t;
}

void expectRefusedNotDroppedLive(const std::string& json, const std::vector<Tick>& ticks,
                                 const char* needle) {
  std::string why;
  const auto live = run(json, ticks, &why);
  const auto fill = run(json, inEventTimeOrder(ticks));
  ASSERT_EQ(live.has_value(), fill.has_value());
  if (live) {
    EXPECT_EQ(*live, *fill) << "live dropped what the fill keeps";
    ADD_FAILURE() << "expected a build refusal";
    return;
  }
  EXPECT_NE(why.find(needle), std::string::npos) << why;
}

std::string groupSplitRollup(const char* downLateness) {
  return std::string(
      R"({"key":1,"streamKey":"AAPL","field":"px","node":{"type":"Chain","stages":[)"
      R"({"type":"Listener","streamKey":"AAPL","field":"px"},)"
      R"({"type":"Listener","streamKey":"MSFT","field":"px"},)"
      R"({"type":"GroupSplit","child":{"type":"Chain","stages":[)"
      R"({"type":"TumblingWindow","periodMs":1000,"latenessMs":60000},)"
      R"({"type":"VectorReducer","fn":"last"}]}},)"
      R"({"type":"TumblingWindow","periodMs":60000)") + downLateness +
      R"(},{"type":"VectorReducer","fn":"sum"}]}})";
}

} // namespace

// Was: MSFT bucket 60000, fill -96800, live 3280 — at the default downstream
// lateness and at four times the upstream's alike.
TEST(RollupLateness, RollupOverPerSymbolWindowsIsRefused) {
  for (const char* down : {"", R"(,"latenessMs":240000)"})
    expectRefusedNotDroppedLive(groupSplitRollup(down), skewTicks("AAPL", "MSFT"),
                                "one window and one event-time clock per symbol");
}

// Was: BTC bucket 60000, fill -96800, live 3280.
TEST(RollupLateness, RawSourceMergedBesideTheReSendsIsRefused) {
  const std::string json =
      R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[)"
      R"({"type":"TumblingWindow","periodMs":1000,"latenessMs":60000},)"
      R"({"type":"VectorReducer","fn":"last"},)"
      R"({"type":"Listener","streamKey":"ETH","field":"px"},)"
      R"({"type":"TumblingWindow","periodMs":60000,"latenessMs":240000},)"
      R"({"type":"VectorReducer","fn":"sum"}]})";
  expectRefusedNotDroppedLive(json, skewTicks("ETH", "BTC"), "a raw source merged beside it");
}

// ENC-1855 (was the KNOWN LIMIT "RollupBelowAJoinOfWindowsStillBuilds", which
// ENC-1847 built on purpose): a rollup below a JOIN of windows is refused. The
// join's inputs advance separately, so the rollup's clock can run ahead of a
// re-sending input by a gap nothing declares. The live-vs-fill reproduction is
// JoinReSentBucket.ARollupBelowAJoinOfWindowsDropsLiveWhatAFillKeeps.
TEST(RollupLateness, RollupBelowAJoinOfWindowsIsRefused) {
  auto windowed = [](const char* field) {
    return std::string(R"({"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":")") +
           field + R"("},{"type":"TumblingWindow","periodMs":1000,"latenessMs":60000},)"
           R"({"type":"VectorReducer","fn":"last"}]})";
  };
  const std::string json =
      R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[)"
      R"({"type":"Pack","fields":{"p":)" + windowed("px") + R"(,"q":)" + windowed("qty") +
      R"(}},{"type":"Field","name":"p"},)"
      R"({"type":"TumblingWindow","periodMs":60000,"latenessMs":60000},)"
      R"({"type":"VectorReducer","fn":"sum"}]}})";
  std::string why;
  EXPECT_FALSE(run(json, {}, &why).has_value());
  EXPECT_NE(why.find("another bucketing node merged with it"), std::string::npos) << why;
}

// The single-symbol rollup at equal lateness still builds: live == fill.
TEST(RollupLateness, SingleSymbolEqualLatenessBuildsAndLiveEqualsFill) {
  const std::string json =
      R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[)"
      R"({"type":"TumblingWindow","periodMs":1000,"latenessMs":60000},)"
      R"({"type":"VectorReducer","fn":"last"},)"
      R"({"type":"TumblingWindow","periodMs":60000,"latenessMs":60000},)"
      R"({"type":"VectorReducer","fn":"sum"}]})";
  std::vector<Tick> ticks;
  for (std::int64_t s = 0; s <= 400; ++s) ticks.push_back({s * 1000 + 200, static_cast<double>(s)});
  ticks.push_back({355'900, -100'000.0});   // inside 60 s of 400.2 s
  ticks.push_back({460'500, 0.5});
  const auto live = run(json, ticks);
  const auto fill = run(json, inEventTimeOrder(ticks));
  ASSERT_TRUE(live.has_value());
  ASSERT_TRUE(fill.has_value());
  EXPECT_EQ(*live, *fill);
}
