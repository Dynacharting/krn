// ENC-1857 / SPEC specs/2026-12-01-chart-fill D-f (no look-ahead), D-k, D-g —
// a join holding a window output that stamps NO bucket key beside another
// window's output.
//
// Found by the ENC-1854 review. A join pairs window outputs by bucket key
// (Pack keeps each field's values per `bucketStartMs`). An `Interval` stamps no
// bucket, so the join can only take its latest value, and which bucket that is
// depends on when the Interval's clock last moved:
//
//   * on ANOTHER clock — an Interval behind its own Listener — it may already
//     have closed bucket N+1 when the other window hands N on. The ticket's
//     repro read bar 0 as 1035004 where it is 1035003 (look-ahead);
//   * on the SAME clock it is N or N-1 by the join's input order: a 1 s
//     Interval beside a 60 s BucketTime read bar 0 as 1035002, and a 60 s one
//     filed bar 1 as 1075003 under bar 1's key, corrected only by an unkeyed
//     record no keyed consumer files under that key.
//
// The keyed form on another grid (`BucketTime{ms:1000}` on the qty clock) was
// already refused by the output-key flow (two event-time keys in one output);
// the keyed form on the same grid pairs by key and still builds (control).
//
// Pool-less Dispatcher (the fill's replay shape): deterministic.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kStepMs = 15'000;

struct Out {
  double       value;
  std::int64_t bucketStartMs;
};

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    const double* d = std::get_if<double>(&sv.value);
    out_.push_back(Out{d ? *d : -1.0, sv.bucketStartMs});
  }
  void shutdown() noexcept override {}
  std::vector<Out> out() const { std::lock_guard<std::mutex> lk(mx_); return out_; }
private:
  mutable std::mutex mx_;
  std::vector<Out> out_;
};

// Distinct per tick: a value names the tick it came from (by its 15 s step).
double pxAt(std::int64_t t)  { return 100.0 + static_cast<double>(t / kStepMs); }
double qtyAt(std::int64_t t) { return 5000.0 + static_cast<double>(t / kStepMs); }

struct Tick {
  std::int64_t t;
  bool         px{true};
  bool         qty{true};
};

// The ticket's ticks: every 15 s, plus qty-only ticks at 60 s and 61 s —
// inside minute 1, before px at 75 s closes minute 0.
const std::vector<Tick> kTicks = {
  {0}, {15'000}, {30'000}, {45'000},
  {60'000, /*px=*/false, /*qty=*/true}, {61'000, /*px=*/false, /*qty=*/true},
  {75'000}, {90'000}, {105'000}, {120'000}};

struct Replay {
  std::vector<Out> out;
  std::string      buildError;
  std::size_t      listenersAfterRefusal{0};
};

Replay replay(const std::string& json) {
  Replay r;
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
    r.buildError = ex.what();
    r.listenersAfterRefusal = disp.subscriptionCount();
    return r;
  }
  for (const Tick& tk : kTicks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    if (tk.px)  payload->AddMember("px",  pxAt(tk.t),  payload->GetAllocator());
    if (tk.qty) payload->AddMember("qty", qtyAt(tk.t), payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + tk.t) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  r.out = sink->out();
  return r;
}

// Request clocked by px; `node` joins `a` (bar on the px clock) with `b`; the
// pipeline renders a record as a*10000 + b, so bar 0 is 1035003.
std::string request(const std::string& node) {
  return R"({"key":1,"streamKey":"BTC","field":"px","node":)" + node +
         R"(,"pipeline":[{"type":"Expr","expr":{"op":"add","args":[)"
         R"({"op":"mul","args":[{"ref":"a"},10000]},{"ref":"b"}]}}]})";
}

const std::string kBarA =
  R"({"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}})";

std::string packAB(const std::string& b, const std::string& a = kBarA) {
  return R"({"type":"Pack","fields":{"a":)" + a + R"(,"b":)" + b + "}}";
}

// An Interval of `ms` reading qty, behind a Listener on qty (its own clock).
std::string intervalOnQtyClock(int ms) {
  return R"({"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"qty"},)"
         R"({"type":"Interval","ms":)" + std::to_string(ms) +
         R"(,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}]})";
}

std::string intervalOnRequestClock(int ms) {
  return R"({"type":"Interval","ms":)" + std::to_string(ms) +
         R"(,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}})";
}

std::string firstOutputs(const Replay& r) {
  std::string seen;
  for (std::size_t i = 0; i < r.out.size() && i < 4; ++i)
    seen += " " + std::to_string(static_cast<long long>(r.out[i].value));
  return seen;
}

void expectRefused1857(const Replay& r) {
  if (r.buildError.empty()) {
    FAIL() << "built, and pairs bar N with another bucket's value; first outputs:"
           << firstOutputs(r);
  }
  EXPECT_NE(r.buildError.find("ENC-1857"), std::string::npos) << r.buildError;
  EXPECT_NE(r.buildError.find("stamps no bucket key"), std::string::npos) << r.buildError;
  EXPECT_EQ(r.listenersAfterRefusal, 0u) << "a refused build left a Listener subscribed";
}

} // namespace

// The ticket's repro, verbatim: before ENC-1857 bar 0 read 1035004.
TEST(UnkeyedWindowInJoin, TheTicketShapeIsRefused) {
  expectRefused1857(replay(request(packAB(intervalOnQtyClock(1000)))));
}

// The same period on another clock: the Interval can close N+1 first.
TEST(UnkeyedWindowInJoin, AnIntervalOfTheSamePeriodOnAnotherClockIsRefused) {
  expectRefused1857(replay(request(packAB(intervalOnQtyClock(60000)))));
}

// The same clock: the bucket the join holds depends on its input order. A
// 1 s Interval read bar 0 as 1035002; a 60 s one filed bar 1 as 1075003.
TEST(UnkeyedWindowInJoin, AnIntervalOnTheSameClockIsRefused) {
  expectRefused1857(replay(request(packAB(intervalOnRequestClock(1000)))));
  expectRefused1857(replay(request(packAB(intervalOnRequestClock(60000)))));
}

// Two unkeyed windows on different clocks: nothing to pair either by.
TEST(UnkeyedWindowInJoin, TwoIntervalsOnDifferentClocksAreRefused) {
  expectRefused1857(replay(request(
    packAB(intervalOnQtyClock(60000), intervalOnRequestClock(60000)))));
}

TEST(UnkeyedWindowInJoin, AnAggregateIsRefusedToo) {
  expectRefused1857(replay(
    R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Aggregate","arity":2,"inputs":[)" +
    kBarA + "," + intervalOnQtyClock(1000) + "]}}"));
}

// The mark survives what sits between the Interval and the join.
TEST(UnkeyedWindowInJoin, AWrappedIntervalIsRefused) {
  expectRefused1857(replay(request(packAB(
    R"({"type":"Tee","outputs":[{"type":"Chain","stages":[)" + intervalOnQtyClock(1000) +
    R"(,{"type":"Expr","expr":{"ref":"value"}}]}]})"))));
}

// An Interval binding reached through a Ref: known only once the producer is
// built, after the body holding the join.
TEST(UnkeyedWindowInJoin, AnIntervalBindingThroughARefIsRefused) {
  expectRefused1857(replay(request(
    R"({"type":"Let","bindings":{"q":)" + intervalOnQtyClock(1000) +
    R"(},"body":)" + packAB(R"({"type":"Ref","name":"q"})") + "}")));
}

// A GroupSplit builds its child per key at run time; the probe reports it.
TEST(UnkeyedWindowInJoin, AnIntervalUnderAGroupSplitIsRefusedAtBuild) {
  expectRefused1857(replay(request(packAB(
    R"({"type":"GroupSplit","child":)" + intervalOnQtyClock(1000) + "}"))));
}

// A join of joins: an inner join over an Interval is unkeyed as a whole.
TEST(UnkeyedWindowInJoin, AnInnerJoinOverAnIntervalIsRefused) {
  expectRefused1857(replay(request(packAB(
    R"({"type":"Pack","fields":{"x":)" + intervalOnQtyClock(1000) + "}}"))));
}

// A value read at an Interval's PULSE is that Interval's, unkeyed too: a join
// inside its child pairing such a read with a window on another clock.
TEST(UnkeyedWindowInJoin, APulseReadBesideAnotherWindowIsRefused) {
  expectRefused1857(replay(request(
    R"({"type":"Interval","ms":60000,"child":{"type":"Pack","fields":{"a":)"
    R"({"type":"AtomicAccessor","streamKey":"BTC","field":"px"},"b":)" +
    intervalOnQtyClock(1000) + "}}}")));
}

// One input receiving an Interval's values and another window's.
TEST(UnkeyedWindowInJoin, ASwitchMixingAnIntervalAndAWindowIsRefused) {
  expectRefused1857(replay(request(packAB(
    R"({"type":"Switch","select":1,"cases":[)"
    R"({"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},)" +
    intervalOnRequestClock(60000) + "]}"))));
}

// Built without `buildForRequest` (no build-wide census): the fan-in checks
// itself.
TEST(UnkeyedWindowInJoin, ADirectBuildIsRefusedToo) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  const std::string spec = packAB(intervalOnQtyClock(1000));
  d.Parse(spec.c_str());
  ASSERT_FALSE(d.HasParseError());
  try {
    tree::buildOne(d, "BTC", deps, std::make_shared<Sink>());
    ADD_FAILURE() << "built: " << spec;
  } catch (const std::exception& ex) {
    EXPECT_NE(std::string(ex.what()).find("ENC-1857"), std::string::npos) << ex.what();
  }
  EXPECT_EQ(disp.subscriptionCount(), 0u);
}

// ─── controls ──────────────────────────────────────────────────────────────

// The keyed form on the qty clock, same grid: the join pairs by key, and bar 0
// is 1035003. (A transient record for bar 1 under bar 0's qty is re-sent with
// bar 1's own once qty closes minute 1 — D-g; the last value per key wins.)
TEST(UnkeyedWindowInJoin, TheKeyedFormOnAnotherClockStillBuildsAndPairsByKey) {
  const auto r = replay(request(packAB(
    R"({"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"qty"},)"
    R"({"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}]})")));
  ASSERT_TRUE(r.buildError.empty()) << r.buildError;
  ASSERT_FALSE(r.out.empty());
  EXPECT_DOUBLE_EQ(r.out.front().value, 1035003.0) << firstOutputs(r);
  EXPECT_EQ(r.out.front().bucketStartMs, kT0Ms);
  double lastForBar1 = 0;
  for (const auto& o : r.out) if (o.bucketStartMs == kT0Ms + 60'000) lastForBar1 = o.value;
  EXPECT_DOUBLE_EQ(lastForBar1, 1075007.0) << "bar 1's last record per key";
}

// Two Refs to ONE Interval binding: one window's values, not two clocks.
TEST(UnkeyedWindowInJoin, TwoRefsToOneIntervalBindingStillBuild) {
  const auto r = replay(request(
    R"({"type":"Let","bindings":{"q":)" + intervalOnRequestClock(60000) +
    R"(},"body":{"type":"Pack","fields":{"a":{"type":"Ref","name":"q"},"b":{"type":"Ref","name":"q"}}}})"));
  EXPECT_TRUE(r.buildError.empty()) << r.buildError;
  EXPECT_FALSE(r.out.empty());
}

// An Interval on its own, not joined with another window, builds and fires.
TEST(UnkeyedWindowInJoin, AnIntervalOutsideAJoinStillBuilds) {
  const auto r = replay(request(R"({"type":"Interval","ms":60000,"child":{"type":"Pack","fields":{)"
    R"("a":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},)"
    R"("b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}}})"));
  ASSERT_TRUE(r.buildError.empty()) << r.buildError;
  ASSERT_FALSE(r.out.empty());
  // A join inside the Interval's child reads both inputs at the one pulse.
  EXPECT_DOUBLE_EQ(r.out.front().value, 1035003.0) << firstOutputs(r);
}
// REVIEW-PROBE
#include <cstdio>
namespace {
void dump(const char* name, const std::string& json) {
  auto r = replay(json);
  if (!r.buildError.empty()) { std::printf("[%s] REFUSED: %.160s\n", name, r.buildError.c_str()); return; }
  std::printf("[%s] BUILT:", name);
  for (auto& o : r.out) std::printf(" %.0f@%lld", o.value, (long long)((o.bucketStartMs? o.bucketStartMs - kT0Ms : -1)));
  std::printf("\n");
}
const std::string qtyClock = R"({"type":"Listener","streamKey":"BTC","field":"qty"})";
const std::string AAqty = R"({"type":"AtomicAccessor","streamKey":"BTC","field":"qty"})";
const std::string AApx = R"({"type":"AtomicAccessor","streamKey":"BTC","field":"px"})";
}
TEST(ReviewProbe, All) {
  // 1 Interval -> BucketTime (store read) on qty clock
  dump("int->BT", request(packAB(R"({"type":"Chain","stages":[)" + qtyClock + R"(,{"type":"Interval","ms":1000,"child":)" + AAqty + R"(},{"type":"BucketTime","ms":60000,"child":)" + AAqty + "}]}")));
  // 2 Interval -> TumblingWindow
  dump("int->TW", request(packAB(R"({"type":"Chain","stages":[)" + qtyClock + R"(,{"type":"Interval","ms":1000,"child":)" + AAqty + R"(},{"type":"TumblingWindow","periodMs":60000}]})")));
  // 3 Interval no child -> BT no child
  dump("int->BTnochild", request(packAB(R"({"type":"Chain","stages":[)" + qtyClock + R"(,{"type":"Interval","ms":1000,"child":)" + AAqty + R"(},{"type":"BucketTime","ms":60000}]})")));
  // 4 Interval -> Interval -> join (unkeyed but first one swallowed)
  dump("int->int", request(packAB(R"({"type":"Chain","stages":[)" + qtyClock + R"(,{"type":"Interval","ms":1000,"child":)" + AAqty + R"(},{"type":"Interval","ms":60000}]})")));
  // 5 two Intervals same clock same period
  dump("2int-sameclock", request(packAB(R"({"type":"Interval","ms":60000,"child":)" + AAqty + "}", R"({"type":"Interval","ms":60000,"child":)" + AApx + "}")));
  // 6 Aggregate by none
  dump("agg-none", R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Aggregate","arity":2,"by":"none","inputs":[)" + kBarA + R"(,{"type":"Chain","stages":[)" + qtyClock + R"(,{"type":"Interval","ms":1000,"child":)" + AAqty + "}]}]}}");
  // 7 nested Let shadowing: inner q is Interval, outer q is BT; join refs inner q beside kBarA
  dump("let-shadow", request(R"({"type":"Let","bindings":{"q":)" + kBarA + R"(},"body":{"type":"Let","bindings":{"q":)" + intervalOnQtyClock(1000) + R"(},"body":)" + packAB(R"({"type":"Ref","name":"q"})") + "}}"));
  // 8 Interval in pipeline after keyed Pack? control-ish
  dump("pipe-int", R"({"key":1,"streamKey":"BTC","field":"px","node":)" + packAB(kBarA) + R"(,"pipeline":[{"type":"Interval","ms":60000}]})");
  // 9 Interval at head of request; pipeline Pack?
  dump("node-int-pipe-pack", R"({"key":1,"streamKey":"BTC","field":"px","node":)" + intervalOnRequestClock(60000) + R"(,"pipeline":[)" + packAB(kBarA) + "]}");
  // 10 GroupSplit inside Interval child beside AA px
  dump("int-child-gs", request(R"({"type":"Interval","ms":60000,"child":{"type":"Pack","fields":{"a":)" + AApx + R"(,"b":{"type":"GroupSplit","child":)" + AAqty + "}}}}"));
  // 11 Interval child Pack: a pulse read, b BucketTime (keyed, under pulse)
  dump("int-child-bt", request(R"({"type":"Interval","ms":60000,"child":{"type":"Pack","fields":{"a":)" + AApx + R"(,"b":{"type":"BucketTime","ms":60000,"child":)" + AAqty + "}}}}"));
  // 12 BucketTime child Pack: pulse read beside Interval on qty clock (keyed pulse + unkeyed)
  dump("bt-child-int", request(R"({"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{"a":)" + AApx + R"(,"b":)" + intervalOnQtyClock(1000) + "}}}"));
  // 13 Tee with Interval output plus BT: input b receives both? (Tee outputs to same port)
  dump("tee-mix", request(packAB(R"({"type":"Tee","outputs":[)" + intervalOnQtyClock(60000) + "," + R"({"type":"BucketTime","ms":60000,"child":)" + AAqty + "}]}")));
  // 14 Let binding Interval used in join AND as pulse read of BT? Ref inside BT child
  dump("ref-in-bt-child", request(R"({"type":"Let","bindings":{"q":)" + intervalOnQtyClock(1000) + R"(},"body":)" + packAB(R"({"type":"BucketTime","ms":60000,"child":{"type":"Ref","name":"q"}})") + "}"));
  // 15 Over-refusal? one Interval on request clock, joined with a Field of itself via Let
  dump("let-int-expr", request(R"({"type":"Let","bindings":{"q":)" + intervalOnRequestClock(60000) + R"(},"body":{"type":"Pack","fields":{"a":{"type":"Ref","name":"q"},"b":{"type":"Chain","stages":[{"type":"Ref","name":"q"},{"type":"Expr","expr":{"op":"mul","args":[{"ref":"value"},2]}}]}}}})"));
  // 16 control keyed-same clock
  dump("bt-bt", request(packAB(R"({"type":"BucketTime","ms":60000,"child":)" + AAqty + "}")));
  // 17 GroupSplit with Interval child, twice (two probes -> two origins of same?)
  dump("gs-int-twice", request(R"({"type":"Let","bindings":{"q":{"type":"GroupSplit","child":)" + intervalOnRequestClock(60000) + R"(}},"body":{"type":"Pack","fields":{"a":{"type":"Ref","name":"q"},"b":{"type":"Ref","name":"q"}}}})"));
  // 18 Interval + Interval in Pack inside a single Interval-of-int? join inside Interval child both pulse reads (control)
  dump("int-child-2aa", request(R"({"type":"Interval","ms":60000,"child":{"type":"Pack","fields":{"a":)" + AApx + R"(,"b":)" + AAqty + "}}}"));
  // 19 TumblingWindow on qty clock beside BT px (keyed, other clock)
  dump("tw-qty", request(packAB(R"({"type":"Chain","stages":[)" + qtyClock + R"(,{"type":"TumblingWindow","periodMs":60000}]})")));
  // 20 Interval in Worker? Worker after Interval
  dump("int->worker", request(packAB(R"({"type":"Chain","stages":[)" + qtyClock + R"(,{"type":"Interval","ms":1000,"child":)" + AAqty + R"(},{"type":"Worker","fn":"mean","period":3}]})")));
}
TEST(ReviewProbe, More) {
  const std::string RED = R"(,{"type":"VectorReducer","fn":"last"})";
  dump("int->TW->last", request(packAB(R"({"type":"Chain","stages":[)" + qtyClock + R"(,{"type":"Interval","ms":1000,"child":)" + AAqty + R"(},{"type":"TumblingWindow","periodMs":60000})" + RED + "]}")));
  dump("TWqty->last", request(packAB(R"({"type":"Chain","stages":[)" + qtyClock + R"(,{"type":"TumblingWindow","periodMs":60000})" + RED + "]}")));
  dump("switch-sel0", request(packAB(R"({"type":"Switch","select":0,"cases":[{"type":"BucketTime","ms":60000,"child":)" + AAqty + "}," + intervalOnRequestClock(60000) + "]}")));
  dump("let-int-tee-notjoined", request(R"({"type":"Let","bindings":{"q":)" + intervalOnRequestClock(60000) + R"(},"body":{"type":"Tee","outputs":[{"type":"Ref","name":"q"},)" + packAB(R"({"type":"BucketTime","ms":60000,"child":)" + AAqty + "}") + "]}}"));
  dump("int-child-tw", request(R"({"type":"Interval","ms":60000,"child":{"type":"Pack","fields":{"a":)" + AApx + R"(,"b":{"type":"Chain","stages":[)" + AAqty + R"(,{"type":"TumblingWindow","periodMs":60000})" + RED + "]}}}}"));
  // two Intervals same clock, different period
  dump("2int-sameclock-1s60s", request(packAB(intervalOnRequestClock(1000), R"({"type":"Interval","ms":60000,"child":)" + AApx + "}")));
  // Interval inside Pack inside Interval-of-same? join of Interval output with its own pulse read? via Tee of Interval child
  dump("aggr-1input-int", R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Aggregate","arity":1,"inputs":[)" + intervalOnQtyClock(1000) + "]}}");
  // join of a BT and a Pack-inside-Interval (inner join one origin only)
  dump("bt-beside-int-of-pack", request(packAB(R"({"type":"Interval","ms":60000,"child":{"type":"Pack","fields":{"x":)" + AAqty + "}}}")));
  // Two Refs to one Interval binding where the Interval is on qty clock and request on px clock
  dump("2ref-qtyclock", request(R"({"type":"Let","bindings":{"q":)" + intervalOnQtyClock(60000) + R"(},"body":{"type":"Pack","fields":{"a":{"type":"Ref","name":"q"},"b":{"type":"Ref","name":"q"}}}})"));
}
TEST(ReviewProbe, NoChild) {
  dump("int-nochild", R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Interval","ms":60000}})");
  dump("bt-nochild", R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"BucketTime","ms":60000}})");
  // Interval (one origin) feeding a Pack beside a Ref to the same Interval through Worker
  dump("2int-sameclock-swapped", request(packAB(R"({"type":"Interval","ms":60000,"child":)" + AApx + "}", R"({"type":"Interval","ms":60000,"child":)" + AAqty + "}")));
}
