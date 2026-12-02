// ENC-1850 / SPEC specs/2026-12-01-chart-fill D-f (no look-ahead), D-g
// (history = live) — an event-time timer whose child routes before it reads.
//
// Follow-up to ENC-1848 (`TimerThroughTeeTest.cpp`). `BucketTime` / `Interval`
// sample a pull child at the clock only when the child answers
// `samplesAtClock()`; otherwise the child's `onValue` is deferred to the
// bucket's hand-out, which happens while the Dispatcher is delivering the NEXT
// bucket's first tick, already written into the store. Three shapes still read
// ahead after ENC-1848 — each gave 104 108 112 … where the bars are 103 107
// 111 …:
//
//   * Switch{cases:[AtomicAccessor]}       — FIXED: a clock hop. Its selector
//     reads only the value it is handed, so routing at the bind picks the
//     branch delivery would; the branch is bound now.
//   * GroupSplit{child: AtomicAccessor}    — FIXED: a clock hop. Routing reads
//     only the key; the key's child is found (or built) at the bind and bound.
//   * Chain[Expr, AtomicAccessor]          — REFUSED at build. The accessor is
//     fed by the Expr, not by the clock; binding through the Expr would run it
//     on the ingress thread (the adjacency rule in `INode::samplesAtClock`).
//
// Pool-less Dispatcher (the fill's replay shape): the look-ahead was
// deterministic, not a timing effect.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/Expr.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/GroupSplit.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Switch.hpp"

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

constexpr std::int64_t kMsNs   = 1'000'000;
constexpr std::int64_t kT0Ms   = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs  = 60'000;
constexpr std::int64_t kStepMs = 15'000;                // 4 ticks a minute
constexpr std::int64_t kSpanMs = 10 * kMinMs;           // ten minutes

struct Out {
  double       value;
  std::int64_t bucketStartMs;
  std::int64_t eventTimeNs;
};

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    const double* d = std::get_if<double>(&sv.value);
    out_.push_back(Out{d ? *d : -1.0, sv.bucketStartMs, sv.eventTimeNs});
  }
  void shutdown() noexcept override { ++shutdowns; }
  std::vector<Out> out() const { std::lock_guard<std::mutex> lk(mx_); return out_; }
  int shutdowns{0};
private:
  mutable std::mutex mx_;
  std::vector<Out> out_;
};

// Distinct per tick, so a value names the tick it came from.
double pxAt(std::int64_t t)  { return 100.0 + static_cast<double>(t / kStepMs); }
double qtyAt(std::int64_t t) { return 5000.0 + static_cast<double>(t / kStepMs); }

struct Replay {
  std::vector<Out> out;
  std::string      buildError;   // non-empty when the request was refused
  std::size_t      listenersAfterRefusal{0};
  int              sinkShutdownsAtBuild{0};
};

Replay replay(const char* json) {
  Replay r;
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;

  rapidjson::Document d;
  d.Parse(json);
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
  r.sinkShutdownsAtBuild = sink->shutdowns;

  // [0, kSpanMs]: the last tick opens minute 10 and so closes minute 9.
  for (std::int64_t t = 0; t <= kSpanMs; t += kStepMs) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px",  pxAt(t),  payload->GetAllocator());
    payload->AddMember("qty", qtyAt(t), payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t) * kMsNs;
    disp.onTick(ev);
  }

  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  r.out = sink->out();
  return r;
}

// Each minute's bar must read `field` as of the minute's own last tick — never
// the next minute's first tick, which is what closes it.
void expectNoLookAhead(const Replay& r, std::size_t perBar,
                       const std::vector<double (*)(std::int64_t)>& expectedOf,
                       bool stampsBucket) {
  ASSERT_TRUE(r.buildError.empty()) << "did not build: " << r.buildError;
  const auto& out = r.out;
  const std::size_t bars = static_cast<std::size_t>(kSpanMs / kMinMs);
  ASSERT_EQ(out.size(), bars * perBar) << "one pulse per output per minute";
  for (std::size_t i = 0; i < out.size(); ++i) {
    const std::size_t bar = i / perBar;
    const std::int64_t start = static_cast<std::int64_t>(bar) * kMinMs;
    const std::int64_t last  = start + kMinMs - kStepMs;
    EXPECT_EQ(out[i].bucketStartMs, stampsBucket ? kT0Ms + start : 0) << "out " << i;
    EXPECT_EQ(out[i].eventTimeNs, (kT0Ms + last) * kMsNs) << "out " << i;
    // The look-ahead value would be expectedOf(start + kMinMs).
    EXPECT_DOUBLE_EQ(out[i].value, expectedOf[i % perBar](last))
      << "bar " << bar << " (out " << i << ") read a value from after its bucket";
  }
}

void expectRefused(const Replay& r) {
  ASSERT_FALSE(r.buildError.empty()) << "built, and would read ahead";
  EXPECT_NE(r.buildError.find("look-ahead"), std::string::npos) << r.buildError;
  EXPECT_NE(r.buildError.find("ENC-1850"), std::string::npos) << r.buildError;
  EXPECT_EQ(r.listenersAfterRefusal, 0u) << "a refused build left a Listener subscribed";
}

// A tree the timer's clock value never reaches a reader through: it builds,
// and emits.
void expectBuildsAndEmits(const Replay& r) {
  EXPECT_TRUE(r.buildError.empty()) << "refused a tree that does not read ahead: "
                                    << r.buildError;
  EXPECT_FALSE(r.out.empty());
  EXPECT_EQ(r.sinkShutdownsAtBuild, 0) << "the build shut the request's downstream down";
}

// ─── Switch ─────────────────────────────────────────────────────────────────

// The ticket's shape.
constexpr const char* kBucketSwitch = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Switch","select":0,"cases":[
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}
})";

// The default branch is a branch too.
constexpr const char* kBucketSwitchDefault = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Switch","select":7,
            "cases":[{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}],
            "default":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}
})";

// The selector routes on the pulse: case 1 is chosen, and case 0 (which would
// read qty) never fires. Routing at the bind picks what delivery would.
constexpr const char* kBucketSwitchSelects = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Switch","select":{"op":"add","args":[{"ref":"value"},1]},
            "cases":[{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},
                     {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}
})";

constexpr const char* kIntervalSwitch = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"Interval","ms":60000,
          "child":{"type":"Switch","select":0,"cases":[
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}
})";

// ─── GroupSplit ─────────────────────────────────────────────────────────────

constexpr const char* kBucketGroupSplit = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"GroupSplit","child":
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}
})";

constexpr const char* kIntervalGroupSplit = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"Interval","ms":60000,
          "child":{"type":"GroupSplit","child":
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}
})";

// Hops compose: a GroupSplit whose child is a Switch over a Tee of two fields.
constexpr const char* kBucketSplitSwitchTee = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"GroupSplit","child":
            {"type":"Switch","select":0,"cases":[
              {"type":"Tee","outputs":[
                {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
                {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}]}}}
})";

// ─── Chain: a reader that is not the Chain's head ───────────────────────────

constexpr const char* kBucketChainExprAccessor = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Chain","stages":[
            {"type":"Expr","expr":{"ref":"value"}},
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}
})";

constexpr const char* kIntervalChainExprAccessor = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"Interval","ms":60000,
          "child":{"type":"Chain","stages":[
            {"type":"Expr","expr":{"ref":"value"}},
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}
})";

// The same defect behind a hop: the Tee binds the Chain's head (the Expr), not
// the accessor behind it.
constexpr const char* kBucketTeeChainExprAccessor = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Tee","outputs":[
            {"type":"Chain","stages":[
              {"type":"Expr","expr":{"ref":"value"}},
              {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}]}}
})";

// And inside a GroupSplit, whose child is built per key long after the timer's
// build — the probe is what sees it.
constexpr const char* kBucketSplitChainExprAccessor = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"GroupSplit","child":
            {"type":"Chain","stages":[
              {"type":"Expr","expr":{"ref":"value"}},
              {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}}
})";

// A Listener head feeds the accessor the pulse it is pushed — at hand-out.
constexpr const char* kBucketChainListenerAccessor = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Chain","stages":[
            {"type":"Listener","streamKey":"BTC","field":"px"},
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}
})";

// Controls: the accessor at the Chain's head is bound, and a non-head stage
// that reads only its input (an Expr after the accessor) is not a reader.
constexpr const char* kBucketChainAccessorExpr = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Chain","stages":[
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
            {"type":"Expr","expr":{"ref":"value"}}]}}
})";

// Outside a timer the placement keeps its pre-existing (execution-time)
// semantics and still builds: the refusal is a timer's, not the Chain's.
constexpr const char* kNoTimerChainExprAccessor = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"Chain","stages":[
    {"type":"Expr","expr":{"ref":"value"}},
    {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}
})";

} // namespace

// ─── The reproductions: fixed ───────────────────────────────────────────────

TEST(TimerThroughRouter, BucketTimeThroughASwitchReadsItsOwnBucket) {
  expectNoLookAhead(replay(kBucketSwitch), 1, {pxAt}, /*stampsBucket=*/true);
}

TEST(TimerThroughRouter, BucketTimeThroughASwitchDefaultReadsItsOwnBucket) {
  expectNoLookAhead(replay(kBucketSwitchDefault), 1, {pxAt}, true);
}

TEST(TimerThroughRouter, ASwitchRoutesAtTheBindAsDeliveryWould) {
  expectNoLookAhead(replay(kBucketSwitchSelects), 1, {pxAt}, true);
}

TEST(TimerThroughRouter, IntervalThroughASwitchReadsItsOwnBucket) {
  expectNoLookAhead(replay(kIntervalSwitch), 1, {pxAt}, /*stampsBucket=*/false);
}

TEST(TimerThroughRouter, BucketTimeThroughAGroupSplitReadsItsOwnBucket) {
  expectNoLookAhead(replay(kBucketGroupSplit), 1, {pxAt}, true);
}

TEST(TimerThroughRouter, IntervalThroughAGroupSplitReadsItsOwnBucket) {
  expectNoLookAhead(replay(kIntervalGroupSplit), 1, {pxAt}, false);
}

TEST(TimerThroughRouter, NestedHopsReadTheirOwnBucket) {
  expectNoLookAhead(replay(kBucketSplitSwitchTee), 2, {pxAt, qtyAt}, true);
}

// ─── The reproductions: refused ─────────────────────────────────────────────

TEST(TimerThroughRouter, ABucketTimeRefusesAReaderBehindAChainStage) {
  expectRefused(replay(kBucketChainExprAccessor));
}

TEST(TimerThroughRouter, AnIntervalRefusesAReaderBehindAChainStage) {
  expectRefused(replay(kIntervalChainExprAccessor));
}

TEST(TimerThroughRouter, TheRefusalSeesThroughATee) {
  expectRefused(replay(kBucketTeeChainExprAccessor));
}

TEST(TimerThroughRouter, TheRefusalSeesIntoAGroupSplitsLazyChild) {
  expectRefused(replay(kBucketSplitChainExprAccessor));
}

TEST(TimerThroughRouter, TheRefusalCoversAListenerFeedingAReader) {
  expectRefused(replay(kBucketChainListenerAccessor));
}

TEST(TimerThroughRouter, AReaderAtTheChainsHeadStillBuildsAndReadsItsBucket) {
  expectNoLookAhead(replay(kBucketChainAccessorExpr), 1, {pxAt}, true);
}

TEST(TimerThroughRouter, WithoutATimerTheChainStillBuilds) {
  const Replay r = replay(kNoTimerChainExprAccessor);
  EXPECT_TRUE(r.buildError.empty()) << r.buildError;
  EXPECT_FALSE(r.out.empty());
}

// ─── Found by the review: a reader fed by another reader ────────────────────
// Each built and read ahead (5004 5008 … where the bars are 5003 5007 …)
// before this change. A reader delivers its sample when it is handed out, so
// a reader after it reads then.

TEST(TimerThroughRouter, AReaderBehindAReaderInTheChildIsRefused) {
  expectRefused(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Chain","stages":[
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}})"));
}

TEST(TimerThroughRouter, AReaderBehindAFanInInTheChildIsRefused) {
  expectRefused(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Chain","stages":[
      {"type":"Aggregate","arity":1,"inputs":[
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}})"));
}

TEST(TimerThroughRouter, AReaderAfterTheTimerIsRefused) {
  expectRefused(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

TEST(TimerThroughRouter, AChildlessTimerBindsTheReaderAfterIt) {
  // Control for the rule above: with no child the timer binds its downstream.
  expectNoLookAhead(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}})"),
    1, {pxAt}, true);
}

// ─── Found by the review: trees the clock never reaches a reader through ────
// A `Chain[Listener, AtomicAccessor]` is bound by its Listener on every tick
// (the canonical Listener -> AtomicAccessor pattern). Where the timer's value
// is never handed to it, it must keep building.

TEST(TimerThroughRouter, AMaterializeOnlySplitChildIsNotRefused) {
  expectBuildsAndEmits(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"GroupSplit","child":
      {"type":"Chain","stages":[
        {"type":"Listener","streamKey":"BTC","field":"px"},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}}})"));
}

TEST(TimerThroughRouter, ASelfClockedFanInInputIsNotRefused) {
  expectBuildsAndEmits(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Chain","stages":[
        {"type":"Listener","streamKey":"BTC","field":"px"},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}})"));
}

TEST(TimerThroughRouter, ASelfClockedPackFieldIsNotRefused) {
  expectBuildsAndEmits(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{
      "c":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
      "q":{"type":"Chain","stages":[
        {"type":"Listener","streamKey":"BTC","field":"px"},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}}}})"));
}

TEST(TimerThroughRouter, ASelfClockedLetBindingIsNotRefused) {
  expectBuildsAndEmits(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Let","bindings":{
      "q":{"type":"Chain","stages":[
        {"type":"Listener","streamKey":"BTC","field":"px"},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}},
      "body":{"type":"Ref","name":"q"}}}})"));
}

// ─── Found by the review: the GroupSplit probe must not touch the request ───

TEST(TimerThroughRouter, TheSplitProbeNeverShutsTheRequestsDownstreamDown) {
  // A Let's consumer Tee shuts its consumers down; the probe's must not be
  // the request's real downstream.
  expectBuildsAndEmits(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"GroupSplit","child":{"type":"Let",
      "bindings":{"a":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      "body":{"type":"Tee","outputs":[{"type":"Ref","name":"a"},{"type":"Ref","name":"a"}]}}}})"));
}

TEST(TimerThroughRouter, ATimerUnderASplitOnATimersBindPathIsRefused) {
  const Replay r = replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"GroupSplit","child":
      {"type":"BucketTime","ms":300000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})");
  EXPECT_NE(r.buildError.find("nest one timer only"), std::string::npos) << r.buildError;
}

// ─── ENC-1852: a reader as a LATER stage after a timer ──────────────────────
// ENC-1850 refused a reader directly after a timer. A reader one or more
// stages further on is handed the bar at the same hand-out, after the next
// bucket's first tick was written, so it read ahead too (5004 5008 … where
// the bars are 5003 5007 …). The builder now carries, for every node it
// builds, whether anything after it reads the store (`Deps::downstreamReads`),
// so the timer sees a reader at any depth, through any wrapper.

namespace {

void expectRefused1852(const Replay& r) {
  if (r.buildError.empty()) {
    std::string seen;
    for (std::size_t i = 0; i < r.out.size() && i < 4; ++i)
      seen += " " + std::to_string(r.out[i].value);
    FAIL() << "built, and would read ahead; first outputs:" << seen;
  }
  EXPECT_NE(r.buildError.find("look-ahead"), std::string::npos) << r.buildError;
  EXPECT_NE(r.buildError.find("ENC-1852"), std::string::npos) << r.buildError;
  EXPECT_EQ(r.listenersAfterRefusal, 0u) << "a refused build left a Listener subscribed";
}

} // namespace

// The ticket's shape: Chain[timer, stage, reader].
TEST(TimerReaderLaterStage, ABucketTimeRefusesAReaderTwoStagesAfterIt) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

TEST(TimerReaderLaterStage, AnIntervalRefusesAReaderTwoStagesAfterIt) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"Interval","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

TEST(TimerReaderLaterStage, AReaderSeveralStagesOnIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"Filter","when":true},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

// The request's own pipeline is the other sequential composition.
TEST(TimerReaderLaterStage, TheRequestPipelineIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]})"));
}

TEST(TimerReaderLaterStage, ATimerNodeBeforeAPipelineIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
    "pipeline":[
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]})"));
}

// The reader after the timer, as a later stage of the request's pipeline,
// behind the `node` that holds the timer: ENC-1850's direct case, one level up.
TEST(TimerReaderLaterStage, ATimerNodeBeforeAPipelineReaderIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
    "pipeline":[{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]})"));
}

// A childless timer binds its downstream at the clock — but only that one.
TEST(TimerReaderLaterStage, AChildlessTimerRefusesAReaderAfterTheOneItBinds) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

TEST(TimerReaderLaterStage, AChildlessTimerRefusesAReaderBehindAPushStage) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

// Nesting: the timer's Chain ends before the reader does.
TEST(TimerReaderLaterStage, AReaderAfterANestedChainIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"Chain","stages":[
        {"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
        {"type":"Expr","expr":{"ref":"value"}}]},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

// Wrappers between the timer and the reader.
TEST(TimerReaderLaterStage, AReaderAfterATeeStageIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"Tee","outputs":[{"type":"Expr","expr":{"ref":"value"}}]},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

TEST(TimerReaderLaterStage, AReaderAfterASwitchStageIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"Switch","select":0,"cases":[{"type":"Expr","expr":{"ref":"value"}}]},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

// The timer as a fan-in's input: the fan-in hands its output on at hand-out.
TEST(TimerReaderLaterStage, AReaderAfterAFanInOverATimerIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"Aggregate","arity":1,"inputs":[
        {"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}]},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

// The timer as a Let binding: its consumer is a Ref placed mid-Chain.
TEST(TimerReaderLaterStage, AReaderAfterARefToATimerBindingIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Let","bindings":{
      "bar":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}},
      "body":{"type":"Chain","stages":[
        {"type":"Ref","name":"bar"},
        {"type":"Expr","expr":{"ref":"value"}},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}})"));
}

TEST(TimerReaderLaterStage, AReaderAfterOneOfTwoRefsToATimerBindingIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Let","bindings":{
      "bar":{"type":"BucketTime","ms":60000}},
      "body":{"type":"Tee","outputs":[
        {"type":"Chain","stages":[{"type":"Ref","name":"bar"},
          {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]},
        {"type":"Chain","stages":[{"type":"Ref","name":"bar"},
          {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
          {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}]}}})"));
}

// A GroupSplit builds its child per key, at run time, where a refusal reaches
// nobody: the probe build surfaces it at build time.
TEST(TimerReaderLaterStage, AReaderAfterASplitOfTimersIsRefusedAtBuild) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"GroupSplit","child":
        {"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"));
}

TEST(TimerReaderLaterStage, ALaterStageReaderInsideASplitChildIsRefusedAtBuild) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"GroupSplit","child":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}})"));
}

// A second timer after the first binds its reader at a clock the first one's
// hand-out moves — late, too.
TEST(TimerReaderLaterStage, ATimerReadingAfterATimerIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}]}})"));
}

// A TumblingWindow closes a bucket on the next bucket's first value, already
// written to the store: a reader after it reads that value.
TEST(TimerReaderLaterStage, AReaderAfterATumblingWindowIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[
      {"type":"TumblingWindow","ms":60000},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]})"));
}

TEST(TimerReaderLaterStage, AReaderLaterAfterATumblingWindowIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[
      {"type":"TumblingWindow","ms":60000},
      {"type":"VectorReducer","fn":"last"},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]})"));
}

// ─── ENC-1852 controls: no reader after the timer, or a bound one ───────────

TEST(TimerReaderLaterStage, PushStagesAfterATimerStillBuildAndReadTheirBucket) {
  expectNoLookAhead(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"Filter","when":true}]}})"),
    1, {pxAt}, true);
}

TEST(TimerReaderLaterStage, ATimerNodeBeforeAPushPipelineStillBuilds) {
  expectNoLookAhead(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
    "pipeline":[{"type":"Expr","expr":{"ref":"value"}}]})"),
    1, {pxAt}, true);
}

TEST(TimerReaderLaterStage, AChildlessTimerBindsItsReaderAndPushesOn) {
  expectNoLookAhead(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"BucketTime","ms":60000},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
      {"type":"Expr","expr":{"ref":"value"}}]}})"),
    1, {pxAt}, true);
}

TEST(TimerReaderLaterStage, AReaderBeforeTheTimerStillBuilds) {
  // Upstream of the timer, the reader is read on every tick and only moves
  // the clock: nothing reads at hand-out.
  expectBuildsAndEmits(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"Expr","expr":{"ref":"value"}}]}})"));
}

TEST(TimerReaderLaterStage, ALetBindingTimerWithABoundConsumerStillBuilds) {
  expectNoLookAhead(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Let","bindings":{
      "bar":{"type":"BucketTime","ms":60000}},
      "body":{"type":"Chain","stages":[
        {"type":"Ref","name":"bar"},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
        {"type":"Expr","expr":{"ref":"value"}}]}}})"),
    1, {pxAt}, true);
}

TEST(TimerReaderLaterStage, WithoutATimerAReaderLaterInTheChainStillBuilds) {
  expectBuildsAndEmits(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"Expr","expr":{"ref":"value"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]})"));
}

TEST(TimerReaderLaterStage, ATumblingWindowWithNoReaderAfterItStillBuilds) {
  expectBuildsAndEmits(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[
      {"type":"TumblingWindow","ms":60000},
      {"type":"VectorReducer","fn":"last"}]})"));
}

// ─── The hops' contracts, on bare nodes ─────────────────────────────────────

namespace {

class Push final : public INode {
public:
  void onValue(const StreamValue& sv) override { seen.push_back(sv); }
  void shutdown() noexcept override {}
  std::vector<StreamValue> seen;
};

expr::Compiled constSelector(int idx) {
  rapidjson::Document d;
  d.SetInt(idx);
  return expr::compile(d);
}

} // namespace

TEST(TimerThroughRouter, ASwitchOfPushBranchesIsNotAClockHop) {
  Switch sw(constSelector(0),
            {std::make_shared<Push>()}, std::make_shared<Push>());
  EXPECT_FALSE(sw.samplesAtClock());
  EXPECT_FALSE(sw.bindAdvancesClock());
}

TEST(TimerThroughRouter, ASwitchBindsAPullBranchNowAndDefersAPushBranch) {
  AtomicStore store;
  auto sink = std::make_shared<Sink>();
  auto acc  = std::make_shared<AtomicAccessor>("BTC", "px", &store, sink);
  auto push = std::make_shared<Push>();

  Switch toPull(constSelector(0), {acc, push}, nullptr);
  ASSERT_TRUE(toPull.samplesAtClock());
  store.set("BTC", "px", 1.0);
  auto deliver = toPull.bindAtClock(StreamValue{"", 0.0, 42, 7});
  ASSERT_TRUE(deliver);
  store.set("BTC", "px", 2.0);           // a later tick, written before delivery
  deliver();
  ASSERT_EQ(sink->out().size(), 1u);
  EXPECT_DOUBLE_EQ(sink->out()[0].value, 1.0) << "the pull branch was sampled at the bind";
  EXPECT_TRUE(push->seen.empty()) << "only the selected branch is routed to";

  Switch toPush(constSelector(1), {acc, push}, nullptr);
  auto deferred = toPush.bindAtClock(StreamValue{"", 0.0, 42, 7});
  ASSERT_TRUE(deferred);
  EXPECT_TRUE(push->seen.empty()) << "a push branch is deferred, not run at bind";
  deferred();
  ASSERT_EQ(push->seen.size(), 1u);
  EXPECT_EQ(push->seen[0].bucketStartMs, 42);
  EXPECT_EQ(push->seen[0].eventTimeNs, 7);

  Switch toNothing(constSelector(5), {acc, push}, nullptr);
  EXPECT_FALSE(toNothing.bindAtClock(StreamValue{"", 0.0, 0, 7}))
    << "out of range with no default binds nothing";
  toPull.shutdown();
  EXPECT_FALSE(toPull.bindAtClock(StreamValue{"", 0.0, 0, 7})) << "nothing after shutdown";
}

TEST(TimerThroughRouter, ATimerUnderASwitchOnATimersBindPathIsRefused) {
  AtomicStore store;
  auto inner = std::make_shared<BucketTime>(
    std::chrono::milliseconds(60000),
    std::make_shared<AtomicAccessor>("BTC", "px", &store, std::make_shared<Sink>()));
  auto sw = std::make_shared<Switch>(constSelector(0),
    std::vector<std::shared_ptr<INode>>{inner}, nullptr);
  EXPECT_TRUE(sw->samplesAtClock());
  EXPECT_TRUE(sw->bindAdvancesClock());
  EXPECT_THROW(BucketTime(std::chrono::milliseconds(60000), sw), std::invalid_argument);
}

TEST(TimerThroughRouter, AGroupSplitIsAHopOnlyWhenItsChildIsDeliveredToAndSamples) {
  auto make = [](const std::string&) { return std::make_shared<Push>(); };
  EXPECT_FALSE(GroupSplit(make, true, {false, false}).samplesAtClock());
  EXPECT_TRUE(GroupSplit(make, true, {true, false}).samplesAtClock());
  EXPECT_FALSE(GroupSplit(make, false, {true, true}).samplesAtClock())
    << "a materialize-only child never receives the value";
  EXPECT_FALSE(GroupSplit(make, false, {true, true}).bindAdvancesClock());
  EXPECT_TRUE(GroupSplit(make, true, {true, true}).bindAdvancesClock());
}

TEST(TimerThroughRouter, AGroupSplitBuildsAndBindsTheKeysChildAtTheBind) {
  AtomicStore store;
  auto sink = std::make_shared<Sink>();
  int built = 0;
  GroupSplit split(
    [&](const std::string&) {
      ++built;
      return std::make_shared<AtomicAccessor>("BTC", "px", &store, sink);
    },
    true, {true, false});
  store.set("BTC", "px", 1.0);
  auto deliver = split.bindAtClock(StreamValue{"", 0.0, 42, 7});
  ASSERT_TRUE(deliver);
  EXPECT_EQ(built, 1);
  store.set("BTC", "px", 2.0);
  deliver();
  ASSERT_EQ(sink->out().size(), 1u);
  EXPECT_DOUBLE_EQ(sink->out()[0].value, 1.0);

  // The same key reuses its child.
  auto again = split.bindAtClock(StreamValue{"", 0.0, 42, 8});
  ASSERT_TRUE(again);
  EXPECT_EQ(built, 1);

  split.shutdown();
  EXPECT_FALSE(split.bindAtClock(StreamValue{"", 0.0, 0, 9})) << "nothing after shutdown";
  EXPECT_EQ(built, 1) << "no child is built after shutdown (ENC-1833)";
}

TEST(TimerThroughRouter, AGroupSplitWhoseFactoryThrowsAtTheBindBindsNothing) {
  GroupSplit split(
    [](const std::string&) -> std::shared_ptr<INode> {
      throw std::runtime_error("refused");
    },
    true, {true, false});
  std::function<void()> deliver;
  EXPECT_NO_THROW(deliver = split.bindAtClock(StreamValue{"", 0.0, 0, 7}));
  EXPECT_FALSE(deliver);
}

// ===== TEMP REVIEW PROBES (revert) =====
namespace {
void probe(const char* name, const char* json) {
  const Replay r = replay(json);
  std::string s = std::string("PROBE ") + name + ": ";
  if (!r.buildError.empty()) {
    s += "REFUSED [" + r.buildError.substr(0, 90) + "...] listeners=" +
         std::to_string(r.listenersAfterRefusal);
  } else {
    s += "BUILT n=" + std::to_string(r.out.size()) + " :";
    for (std::size_t i = 0; i < r.out.size() && i < 6; ++i) {
      char b[96];
      std::snprintf(b, sizeof b, " %.0f@%lld", r.out[i].value,
        (long long)((r.out[i].eventTimeNs / kMsNs - kT0Ms) / kStepMs));
      s += b;
    }
  }
  std::printf("%s\n", s.c_str());
}
} // namespace
#define AAP R"({"type":"AtomicAccessor","streamKey":"BTC","field":"px"})"
#define AAQ R"({"type":"AtomicAccessor","streamKey":"BTC","field":"qty"})"
#define EXV R"({"type":"Expr","expr":{"ref":"value"}})"
#define BTP R"({"type":"BucketTime","ms":60000,"child":)" AAP "}"
#define HDR R"({"key":1,"streamKey":"BTC","field":"px",)"
TEST(ReviewProbe, All) {
  // expected bars (no look-ahead): px 103 107 111..., qty 5003 5007 ...
  probe("baseline_ok", HDR R"("node":)" BTP "}");
  probe("packSiblingAA_ab", HDR R"("node":{"type":"Pack","fields":{"a":)" BTP R"(,"b":)" AAQ R"(}},
     "pipeline":[{"type":"Expr","expr":{"ref":"b"}}]})");
  probe("packSiblingAA_ba", HDR R"("node":{"type":"Pack","fields":{"b":)" AAQ R"(,"a":)" BTP R"(}},
     "pipeline":[{"type":"Expr","expr":{"ref":"b"}}]})");
  probe("packSiblingListener", HDR R"("node":{"type":"Pack","fields":{"b":{"type":"Listener","streamKey":"BTC","field":"qty"},"a":)" BTP R"(}},
     "pipeline":[{"type":"Expr","expr":{"ref":"b"}}]})");
  probe("aggSiblingAA", HDR R"("node":{"type":"Aggregate","arity":2,"inputs":[)" AAQ "," BTP R"(]},
     "pipeline":[{"type":"Worker","fn":"min"}]})");
  probe("letRefPackSibling", HDR R"("node":{"type":"Let","bindings":{"bar":)" BTP R"(},
     "body":{"type":"Pack","fields":{"b":)" AAQ R"(,"a":{"type":"Ref","name":"bar"}}}},
     "pipeline":[{"type":"Expr","expr":{"ref":"b"}}]})");
  probe("timerChildPackListener", HDR R"("node":{"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{"b":{"type":"Listener","streamKey":"BTC","field":"qty"},"a":)" AAP R"(}}},
     "pipeline":[{"type":"Expr","expr":{"ref":"b"}}]})");
  probe("letStageAfterTimer_prodReader", HDR R"("node":{"type":"Chain","stages":[)" BTP R"(,
     {"type":"Let","bindings":{"q":)" AAQ R"(},"body":{"type":"Ref","name":"q"}}]}})");
  probe("letStageAfterTimer_refThenReader", HDR R"("node":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},
     {"type":"Let","bindings":{"q":)" EXV R"(},"body":{"type":"Ref","name":"q"}},)" AAQ R"(]}})");
  probe("childlessTimer_LetProdPush_bodyRefReader", HDR R"("node":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},
     {"type":"Let","bindings":{"q":)" EXV R"(},"body":{"type":"Tee","outputs":[)" AAP R"(,{"type":"Chain","stages":[{"type":"Ref","name":"q"},)" AAQ R"(]}]}}]}})");
  probe("nestedLetInnerProdRefOuter", HDR R"("node":{"type":"Let","bindings":{"bar":)" BTP R"(},
     "body":{"type":"Let","bindings":{"x":{"type":"Chain","stages":[{"type":"Ref","name":"bar"},)" EXV R"(]}},
       "body":{"type":"Chain","stages":[{"type":"Ref","name":"x"},)" AAQ R"(]}}}})");
  probe("nestedLetBodyRefOuterInFanIn", HDR R"("node":{"type":"Let","bindings":{"bar":)" BTP R"(},
     "body":{"type":"Chain","stages":[{"type":"Let","bindings":{"y":)" EXV R"(},
       "body":{"type":"Aggregate","arity":1,"inputs":[{"type":"Ref","name":"bar"}]}},)" AAQ R"(]}}})");
  probe("childlessTimerLetTwoConsumersBoundAndPushReader", HDR R"("node":{"type":"Let","bindings":{"bar":{"type":"BucketTime","ms":60000}},
     "body":{"type":"Tee","outputs":[{"type":"Chain","stages":[{"type":"Ref","name":"bar"},)" AAP R"(]},
       {"type":"Chain","stages":[{"type":"Ref","name":"bar"},)" EXV "," AAQ R"(]}]}}})");
  probe("childlessTimerLetConsumerIsReaderDirect", HDR R"("node":{"type":"Chain","stages":[
     {"type":"Let","bindings":{"bar":{"type":"BucketTime","ms":60000}},"body":{"type":"Ref","name":"bar"}},)" AAP "," EXV R"(]}})");
  probe("childlessTimerLetConsumerReaderThenReader", HDR R"("node":{"type":"Chain","stages":[
     {"type":"Let","bindings":{"bar":{"type":"BucketTime","ms":60000}},"body":{"type":"Ref","name":"bar"}},)" AAP "," AAQ R"(]}})");
  probe("teeSiblingTimerAndReader_shouldBuild", HDR R"("node":{"type":"Tee","outputs":[)" BTP "," AAQ R"(]}})");
  probe("readerAfterTimerViaSelfClockedSplitChild_shouldBuild", HDR R"("node":{"type":"Chain","stages":[)" BTP R"(,
     {"type":"GroupSplit","child":{"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"qty"},)" AAQ R"(]}}]}})");
  probe("splitChildTimerThenReaderOutside", HDR R"("node":{"type":"Chain","stages":[{"type":"GroupSplit","child":{"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"px"},)" BTP R"(]}},)" AAQ R"(]}})");
  probe("intervalChildlessInTimerChildTee", HDR R"("node":{"type":"Chain","stages":[{"type":"Tee","outputs":[{"type":"BucketTime","ms":60000}]},)" AAP "," EXV "," AAQ R"(]}})");
  probe("tumblingThenTimer", HDR R"("pipeline":[{"type":"TumblingWindow","ms":60000},{"type":"VectorReducer","fn":"last"},)" BTP "]}");
  probe("tumblingInPackFieldThenReaderAfter", HDR R"("node":{"type":"Chain","stages":[{"type":"Pack","fields":{"w":{"type":"Chain","stages":[{"type":"TumblingWindow","ms":60000},{"type":"VectorReducer","fn":"last"}]}}},{"type":"Field","name":"w"},)" AAQ R"(]}})");
  probe("switchAfterTimerReaderCase", HDR R"("node":{"type":"Chain","stages":[)" BTP R"(,{"type":"Switch","select":0,"cases":[)" AAQ R"(]}]}})");
  probe("timerInSwitchCaseThenReader", HDR R"("node":{"type":"Chain","stages":[{"type":"Switch","select":0,"cases":[)" BTP R"(]},)" AAQ R"(]}})");
  probe("filterWorkerFieldThenReader", HDR R"("node":{"type":"Chain","stages":[)" BTP R"(,{"type":"Filter","when":true},{"type":"Worker","fn":"min"},)" AAQ R"(]}})");
  probe("packAfterTimerReaderInput", HDR R"("node":{"type":"Chain","stages":[)" BTP R"(,{"type":"Pack","fields":{"a":)" EXV R"(,"b":)" AAQ R"(}},{"type":"Field","name":"b"}]}})");
  probe("childlessTimerPackBoundAndPushInputs_shouldBuild", HDR R"("node":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},{"type":"Pack","fields":{"a":)" EXV R"(,"b":)" AAQ R"(}},{"type":"Field","name":"b"}]}})");
}
#define AB R"({"type":"Expr","expr":{"op":"add","args":[{"op":"mul","args":[{"ref":"a"},10000]},{"ref":"b"}]}})"
TEST(ReviewProbe, Two) {
  probe("packSibling_ba_combined", HDR R"("node":{"type":"Pack","fields":{"b":)" AAQ R"(,"a":)" BTP R"(}},"pipeline":[)" AB "]}");
  probe("packSibling_ab_combined", HDR R"("node":{"type":"Pack","fields":{"a":)" BTP R"(,"b":)" AAQ R"(}},"pipeline":[)" AB "]}");
  probe("packSiblingListener_ba_combined", HDR R"("node":{"type":"Pack","fields":{"b":{"type":"Listener","streamKey":"BTC","field":"qty"},"a":)" BTP R"(}},"pipeline":[)" AB "]}");
  probe("packTwoTimers_canonical", HDR R"("node":{"type":"Pack","fields":{"b":{"type":"BucketTime","ms":60000,"child":)" AAQ R"(},"a":)" BTP R"(}},"pipeline":[)" AB "]}");
  probe("timerChildPackListener_combined", HDR R"("node":{"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{"b":{"type":"Listener","streamKey":"BTC","field":"qty"},"a":)" AAP R"(}}},"pipeline":[)" AB "]}");
  probe("fanInNodeTimerPipelineReader", HDR R"("node":{"type":"Pack","fields":{"a":)" BTP R"(}},"pipeline":[{"type":"Field","name":"a"},)" AAQ "]}");
  probe("fanInNodeChildlessTimerBoundReaderInField_ok", HDR R"("node":{"type":"Pack","fields":{"a":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},)" AAP R"(]}}},"pipeline":[{"type":"Field","name":"a"},)" EXV "]}");
  probe("childlessTee2Readers_ok", HDR R"("node":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},{"type":"Tee","outputs":[)" AAP "," AAQ R"(]},)" EXV R"(]}})");
  probe("childlessSwitch_ok", HDR R"("node":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},{"type":"Switch","select":0,"cases":[)" AAP R"(]},)" EXV R"(]}})");
  probe("childlessSplit_ok", HDR R"("node":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},{"type":"GroupSplit","child":)" AAP R"(},)" EXV R"(]}})");
  probe("childlessInnerChainHeadReader_ok", HDR R"("node":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},{"type":"Chain","stages":[)" AAP "," EXV R"(]},)" EXV R"(]}})");
  probe("letTwoBoundConsumers_ok", HDR R"("node":{"type":"Let","bindings":{"bar":{"type":"BucketTime","ms":60000}},
     "body":{"type":"Tee","outputs":[{"type":"Chain","stages":[{"type":"Ref","name":"bar"},)" AAP "," EXV R"(]},
       {"type":"Chain","stages":[{"type":"Ref","name":"bar"},)" AAQ "," EXV R"(]}]}}})");
  probe("readerBeforeTimerViaLet_ok", HDR R"("node":{"type":"Let","bindings":{"q":)" AAQ R"(},
     "body":{"type":"Chain","stages":[{"type":"Ref","name":"q"},)" BTP "," EXV R"(]}}})");
  probe("timerChildSplitChainHeadReader_pipelinePush_ok", HDR R"("node":{"type":"BucketTime","ms":60000,"child":{"type":"GroupSplit","child":{"type":"Chain","stages":[)" AAP "," EXV R"(]}}},"pipeline":[)" EXV "]}");
  probe("splitChildChildlessTimerBoundReader_ok", HDR R"("node":{"type":"GroupSplit","child":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},)" AAP R"(]}}})");
  probe("intervalChildlessThenReaderThenPush_ok", HDR R"("pipeline":[{"type":"Interval","ms":60000},)" AAP "," EXV "]}");
  probe("tumblingInTeeSiblingReader_ok", HDR R"("node":{"type":"Tee","outputs":[{"type":"Chain","stages":[{"type":"TumblingWindow","ms":60000},{"type":"VectorReducer","fn":"last"}]},)" AAQ R"(]}})");
  probe("teeAfterTimerOneOutputReader", HDR R"("node":{"type":"Chain","stages":[)" BTP R"(,{"type":"Tee","outputs":[)" EXV "," AAQ R"(]}]}})");
  probe("letBindingUnrefTimer_ok", HDR R"("node":{"type":"Let","bindings":{"bar":)" BTP R"(},"body":)" AAQ R"(}})");
  probe("letRefTwiceSameChain", HDR R"("node":{"type":"Let","bindings":{"bar":{"type":"BucketTime","ms":60000}},
     "body":{"type":"Chain","stages":[{"type":"Ref","name":"bar"},)" AAP R"(,{"type":"Ref","name":"bar"},)" AAQ R"(]}}})");
}
TEST(ReviewProbe, Three) {
  const Replay r = replay(HDR R"("node":{"type":"Pack","fields":{"b":)" AAQ R"(,"a":)" BTP R"(}},"pipeline":[)" AB "]}");
  for (std::size_t i = 0; i < r.out.size() && i < 12; ++i)
    std::printf("BA out %zu v=%.0f bucket=%lld evt=%lld\n", i, r.out[i].value,
      (long long)(r.out[i].bucketStartMs ? (r.out[i].bucketStartMs - kT0Ms)/kMinMs : -1),
      (long long)((r.out[i].eventTimeNs / kMsNs - kT0Ms) / kStepMs));
  probe("timerChildLetProducerChainReader", HDR R"("node":{"type":"BucketTime","ms":60000,"child":{"type":"Let","bindings":{"q":{"type":"Chain","stages":[)" EXV "," AAQ R"(]}},"body":{"type":"Ref","name":"q"}}}})");
  probe("letBindingSplitTimerReaderLater", HDR R"("node":{"type":"Let","bindings":{"s":{"type":"GroupSplit","child":{"type":"Chain","stages":[)" BTP "," EXV "," AAQ R"(]}}},"body":{"type":"Ref","name":"s"}}})");
  probe("letBodyRefThenPipelineReader", HDR R"("node":{"type":"Let","bindings":{"bar":)" BTP R"(},"body":{"type":"Ref","name":"bar"}},"pipeline":[)" EXV "," AAQ "]}");
}
