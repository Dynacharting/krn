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

// One tick of a custom replay: the fields it carries.
struct Tick {
  std::int64_t t;
  bool         px{true};
  bool         qty{true};
};

Replay replay(const char* json, const std::vector<Tick>* ticks = nullptr) {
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
  std::vector<Tick> every;
  if (!ticks) {
    for (std::int64_t t = 0; t <= kSpanMs; t += kStepMs) every.push_back(Tick{t});
    ticks = &every;
  }
  for (const Tick& tk : *ticks) {
    const std::int64_t t = tk.t;
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    if (tk.px)  payload->AddMember("px",  pxAt(t),  payload->GetAllocator());
    if (tk.qty) payload->AddMember("qty", qtyAt(t), payload->GetAllocator());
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

// ENC-1854: these two joins pair the pulse's sample with a value the Listener
// hands on at every tick — after the bucket, too — so they are refused now, by
// the join rule. What they pin is unchanged: the ENC-1850 rule (a reader
// behind the clock) does not fire on a self-clocked input.
void expectNotRefusedFor1850(const Replay& r) {
  EXPECT_EQ(r.buildError.find("ENC-1850"), std::string::npos) << r.buildError;
  EXPECT_EQ(r.buildError.find("ENC-1852"), std::string::npos) << r.buildError;
  EXPECT_NE(r.buildError.find("ENC-1854"), std::string::npos) << r.buildError;
  EXPECT_EQ(r.listenersAfterRefusal, 0u);
}

TEST(TimerThroughRouter, ASelfClockedFanInInputIsNotRefused) {
  expectNotRefusedFor1850(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Chain","stages":[
        {"type":"Listener","streamKey":"BTC","field":"px"},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}})"));
}

TEST(TimerThroughRouter, ASelfClockedPackFieldIsNotRefused) {
  expectNotRefusedFor1850(replay(R"({"key":1,"streamKey":"BTC","field":"px",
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

// A sampler after a window binds its reader on the window's hand-out, so the
// sample is taken after the next minute's first tick was written. This tree
// was `OutputKeysTest.WindowThenSamplerReportsTheSamplersKey`'s until
// ENC-1852.
TEST(TimerReaderLaterStage, ASamplerReadingAfterAWindowIsRefused) {
  expectRefused1852(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[
      {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"last"},
      {"type":"BucketTime","ms":300000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}]})"));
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

// ─── ENC-1854: a window's output BESIDE a current value in a join ──────────
//
// A window hands bar N on at a later clock than the one that sampled it (the
// next bucket's first value). A join input that is not under a window is
// read at the clock delivering it, so it can only offer a value from that
// clock — after N. Found by the ENC-1852 review: in the ticket's shape the
// store read is clocked by the join BEFORE the timer hands bar N out, so the
// record for bar 0 read 1035004 (px 103 with qty 5004) where it is 1035003.
//
// In the other order of the fields this replay happens to pair right, but the
// join is refused all the same: the pairing is right only because the join's
// inputs are clocked in declared order and the store read arrives after the
// bar. A BucketTime that re-fires a closed bucket for a straggler hands the
// bar on BEFORE the sibling's sample of that clock, which then pairs it with
// the previous tick's — any tick after the bucket. A Listener sibling's field
// may tick inside bucket N+1 before the window's own field closes N. No
// order of a join's inputs makes a current input safe beside a window.

namespace {

double barAt(std::int64_t t) { return pxAt(t) * 10000.0 + qtyAt(t); }

void expectRefused1854(const Replay& r) {
  if (r.buildError.empty()) {
    std::string seen;
    for (std::size_t i = 0; i < r.out.size() && i < 4; ++i)
      seen += " " + std::to_string(static_cast<long long>(r.out[i].value));
    FAIL() << "built, and would read ahead; first outputs:" << seen;
  }
  EXPECT_NE(r.buildError.find("look-ahead"), std::string::npos) << r.buildError;
  EXPECT_NE(r.buildError.find("ENC-1854"), std::string::npos) << r.buildError;
  EXPECT_EQ(r.listenersAfterRefusal, 0u) << "a refused build left a Listener subscribed";
}

constexpr const char* kBarExpr =
  R"("pipeline":[{"type":"Expr","expr":{"op":"add","args":[)"
  R"({"op":"mul","args":[{"ref":"a"},10000]},{"ref":"b"}]}}])";

// `request` is a whole request; the bar expression is added as its pipeline.
std::string withBar(const std::string& request) {
  const auto close = request.find_last_of('}');
  return request.substr(0, close) + "," + kBarExpr + "}";
}

} // namespace

// The ticket's repro, verbatim.
TEST(TimerBesideJoinInput, TheTicketShapeIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})").c_str()));
}

TEST(TimerBesideJoinInput, TheOtherFieldOrderIsRefusedToo) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}}})").c_str()));
}

// The ticket's Let/Ref form: the store read is a binding, joined through a Ref.
TEST(TimerBesideJoinInput, AStoreReadThroughALetBindingIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Let","bindings":{
      "q":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},
      "body":{"type":"Pack","fields":{
        "b":{"type":"Ref","name":"q"},
        "a":{"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}}})").c_str()));
}

// The timer is the binding: its Ref is known late only once the producer is
// built, after the body that holds the join.
TEST(TimerBesideJoinInput, ATimerBindingBesideAStoreReadIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Let","bindings":{
      "bar":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}},
      "body":{"type":"Pack","fields":{
        "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},
        "a":{"type":"Ref","name":"bar"}}}}})").c_str()));
}

// A Listener of its own is current too: its field can tick in bucket N+1
// before the window's clock field closes N.
TEST(TimerBesideJoinInput, AListenerBesideATimerIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      "b":{"type":"Listener","streamKey":"BTC","field":"qty"}}}})").c_str()));
}

// The window first and the Listener second, and still ahead: qty ticks alone
// at 60 s, inside minute 1, before px at 75 s closes minute 0. Before ENC-1854
// bar 0 read 1035004 (qty from 60 s), where it is 1035003.
TEST(TimerBesideJoinInput, AListenerTickingIntoTheNextBucketIsRefused) {
  const std::vector<Tick> ticks = {
    {0}, {15'000}, {30'000}, {45'000},
    {60'000, /*px=*/false, /*qty=*/true},
    {75'000}, {90'000}, {105'000}, {120'000}};
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      "b":{"type":"Listener","streamKey":"BTC","field":"qty"}}}})").c_str(),
    &ticks));
}

// The clock value itself, pushed through a stage, is current.
TEST(TimerBesideJoinInput, TheClockValueBesideATimerIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      "b":{"type":"Expr","expr":{"ref":"value"}}}}})").c_str()));
}

TEST(TimerBesideJoinInput, AnAggregateMixingATimerAndAStoreReadIsRefused) {
  expectRefused1854(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},
      {"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}]}})"));
}

TEST(TimerBesideJoinInput, AnIntervalBesideAStoreReadIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},
      "a":{"type":"Interval","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})").c_str()));
}

TEST(TimerBesideJoinInput, ATumblingWindowBesideAStoreReadIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "a":{"type":"Chain","stages":[
        {"type":"Listener","streamKey":"BTC","field":"px"},
        {"type":"TumblingWindow","ms":60000},
        {"type":"VectorReducer","fn":"last"}]},
      "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}}})").c_str()));
}

// Wrappers on either side change nothing: a stage after the timer keeps its
// output late, a hop before the reader keeps its read current.
TEST(TimerBesideJoinInput, WrappedInputsAreRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "a":{"type":"Chain","stages":[
        {"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
        {"type":"Expr","expr":{"ref":"value"}}]},
      "b":{"type":"Tee","outputs":[
        {"type":"Switch","select":0,"cases":[
          {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}]}}}})").c_str()));
}

// A join over timers is late as a whole: beside a store read it is refused.
TEST(TimerBesideJoinInput, AJoinOfTimersBesideAStoreReadIsRefused) {
  expectRefused1854(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "x":{"type":"Pack","fields":{
        "a":{"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
        "b":{"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}}},
      "y":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}}})"));
}

// A GroupSplit builds its child per key at run time; the probe build reports
// the join at build time.
TEST(TimerBesideJoinInput, ASplitChildJoinIsRefusedAtBuild) {
  expectRefused1854(replay(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"GroupSplit","child":{"type":"Pack","fields":{
      "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}}})"));
}

// Built without `buildForRequest` (no build-wide census): the fan-in, or the
// outermost Let, checks itself.
TEST(TimerBesideJoinInput, ADirectBuildIsRefusedToo) {
  for (const char* spec : {
         R"({"type":"Pack","fields":{
           "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},
           "a":{"type":"BucketTime","ms":60000,"child":
             {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}})",
         R"({"type":"Let","bindings":{
           "bar":{"type":"BucketTime","ms":60000,"child":
             {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}},
           "body":{"type":"Pack","fields":{
             "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},
             "a":{"type":"Ref","name":"bar"}}}})"}) {
    AtomicStore store;
    Dispatcher disp(/*threadPool=*/nullptr, &store);
    tree::Deps deps;
    deps.store      = &store;
    deps.dispatcher = &disp;
    rapidjson::Document d;
    d.Parse(spec);
    ASSERT_FALSE(d.HasParseError()) << spec;
    try {
      tree::buildOne(d, "BTC", deps, std::make_shared<Sink>());
      ADD_FAILURE() << "built: " << spec;
    } catch (const std::exception& ex) {
      EXPECT_NE(std::string(ex.what()).find("ENC-1854"), std::string::npos) << ex.what();
    }
    EXPECT_EQ(disp.subscriptionCount(), 0u);
  }
}

// ─── ENC-1854 controls ─────────────────────────────────────────────────────

// The canonical form: every input under its own window. One record per bar,
// each reading both fields as of the bar's last tick.
TEST(TimerBesideJoinInput, EveryInputUnderItsOwnTimerBuildsAndReadsItsBucket) {
  expectNoLookAhead(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "emit":"onBucketClose",
    "node":{"type":"Pack","fields":{
      "b":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})").c_str()),
    1, {barAt}, true);
}

// The join inside one window's child: both inputs read at the pulse.
TEST(TimerBesideJoinInput, AJoinInsideATimersChildBuildsAndReadsItsBucket) {
  expectNoLookAhead(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "emit":"onBucketClose",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{
      "a":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
      "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}}}})").c_str()),
    1, {barAt}, true);
}

// No window at all: every input is current, nothing to pair with an old bar.
TEST(TimerBesideJoinInput, AJoinOfCurrentInputsStillBuilds) {
  expectBuildsAndEmits(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "a":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
      "b":{"type":"Listener","streamKey":"BTC","field":"qty"}}}})").c_str()));
}

// A timer binding used by a join of timers and, elsewhere, on its own.
TEST(TimerBesideJoinInput, ATimerBindingJoinedOnlyWithTimersStillBuilds) {
  expectBuildsAndEmits(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "emit":"onBucketClose",
    "node":{"type":"Let","bindings":{
      "bar":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}},
      "body":{"type":"Pack","fields":{
        "a":{"type":"Ref","name":"bar"},
        "b":{"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}}}}})").c_str()));
}

// ─── ENC-1854 review: late and current values reaching ONE input ───────────
//
// "A window somewhere in the input" is not "the input hands on only late
// values". Each of these built after the first cut and read bar 0 as 1035004.

namespace {
// qty alone at 60 s, inside minute 1, before px at 75 s closes minute 0.
const std::vector<Tick> kQtyFirst = {
  {0}, {15'000}, {30'000}, {45'000},
  {60'000, /*px=*/false, /*qty=*/true},
  {75'000}, {90'000}, {105'000}, {120'000}};
} // namespace

// A router with a window in one branch and a store read in another.
TEST(TimerBesideJoinInput, ASwitchMixingAWindowAndAStoreReadIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "b":{"type":"Switch","select":1,"cases":[
        {"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]},
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})").c_str()));
}

TEST(TimerBesideJoinInput, ATeeMixingAWindowAndAStoreReadIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "b":{"type":"Tee","outputs":[
        {"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]},
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})").c_str()));
}

// A Ref as a window's child: the binding's producer feeds the window's
// downstream directly, at the Let's clock, so the window passes nothing.
TEST(TimerBesideJoinInput, ARefAsAWindowsChildIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Let","bindings":{
      "q":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},
      "body":{"type":"Pack","fields":{
        "b":{"type":"BucketTime","ms":60000,"child":{"type":"Ref","name":"q"}},
        "a":{"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}}})").c_str()));
}

// A Listener as a window's child hands its own ticks on, not the pulse's.
TEST(TimerBesideJoinInput, AListenerAsAWindowsChildIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Pack","fields":{
      "b":{"type":"BucketTime","ms":60000,"child":
        {"type":"Listener","streamKey":"BTC","field":"qty"}},
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})").c_str(),
    &kQtyFirst));
}

// A join inside one window's child is safe only when every input is read at
// the pulse: a Listener input is read at its own ticks.
TEST(TimerBesideJoinInput, AListenerInAJoinInsideAWindowsChildIsRefused) {
  expectRefused1854(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{
      "a":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
      "b":{"type":"Listener","streamKey":"BTC","field":"qty"}}}}})").c_str(),
    &kQtyFirst));
}

// ─── controls: wrappers holding windows only ───────────────────────────────

TEST(TimerBesideJoinInput, ASwitchOfWindowsBesideAWindowStillBuilds) {
  expectNoLookAhead(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "emit":"onBucketClose",
    "node":{"type":"Pack","fields":{
      "b":{"type":"Switch","select":0,"cases":[
        {"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}]},
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})").c_str()),
    1, {barAt}, true);
}

TEST(TimerBesideJoinInput, ASplitOfWindowsBesideAWindowStillBuilds) {
  expectNoLookAhead(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "emit":"onBucketClose",
    "node":{"type":"Pack","fields":{
      "b":{"type":"GroupSplit","child":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}},
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})").c_str()),
    1, {barAt}, true);
}

TEST(TimerBesideJoinInput, AListenerFeedingAWindowBesideAWindowStillBuilds) {
  expectNoLookAhead(replay(withBar(R"({"key":1,"streamKey":"BTC","field":"px",
    "emit":"onBucketClose",
    "node":{"type":"Pack","fields":{
      "b":{"type":"Chain","stages":[
        {"type":"Listener","streamKey":"BTC","field":"px"},
        {"type":"BucketTime","ms":60000,"child":
          {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}]},
      "a":{"type":"BucketTime","ms":60000,"child":
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})").c_str()),
    1, {barAt}, true);
}

// ===== SCRATCH (adversarial review round 2; to be reverted) =====
#include <iostream>
namespace {
void dump(const char* name, const Replay& r, std::size_t maxN = 6) {
  std::cout << "=== " << name << ": ";
  if (!r.buildError.empty()) {
    std::cout << "REFUSED (" << (r.buildError.find("ENC-1854") != std::string::npos ? "1854" : "other")
              << ") listeners=" << r.listenersAfterRefusal << " :: " << r.buildError.substr(0, 150) << "\n";
    return;
  }
  std::cout << "BUILT, " << r.out.size() << " outs\n";
  for (std::size_t i = 0; i < r.out.size() && i < maxN; ++i) {
    const auto& o = r.out[i];
    std::cout << "   v=" << static_cast<long long>(o.value)
              << " bucket=" << (o.bucketStartMs ? (o.bucketStartMs - kT0Ms) : -1)
              << " et=" << (o.eventTimeNs / kMsNs - kT0Ms) << "\n";
  }
}
std::string R(const std::string& s) { return withBar(s); }
const char* BTpx = R"({"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}})";
std::string req(const std::string& node, bool obc = false) {
  return R(std::string(R"({"key":1,"streamKey":"BTC","field":"px",)") + (obc ? R"("emit":"onBucketClose",)" : "") + R"("node":)" + node + "}");
}
}
TEST(ScratchReview2, Shapes) {
  const std::vector<Tick> qfirst = {
    {0}, {15'000}, {30'000}, {45'000}, {60'000, false, true}, {61'000, false, true},
    {75'000}, {90'000}, {105'000}, {120'000}, {135'000}};
  const std::string a = std::string(R"("a":)") + BTpx;
  // previous holes
  dump("H1 switch", replay(req(R"({"type":"Pack","fields":{"b":{"type":"Switch","select":1,"cases":[{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]},)" + a + "}}").c_str()));
  dump("H2 ref child", replay(req(R"({"type":"Let","bindings":{"q":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},"body":{"type":"Pack","fields":{"b":{"type":"BucketTime","ms":60000,"child":{"type":"Ref","name":"q"}},)" + a + "}}}").c_str()));
  dump("H3 listener child", replay(req(R"({"type":"Pack","fields":{"b":{"type":"BucketTime","ms":60000,"child":{"type":"Listener","streamKey":"BTC","field":"qty"}},)" + a + "}}").c_str(), &qfirst));
  dump("H4 join in child w/ listener", replay(req(R"({"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{"a":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},"b":{"type":"Listener","streamKey":"BTC","field":"qty"}}}})").c_str(), &qfirst));
  // FN attempts
  dump("FN1 child Chain[Listener, GroupSplit{Let}]", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"BucketTime","ms":60000,"child":{"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"qty"},{"type":"GroupSplit","child":{"type":"Let","bindings":{"q":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},"body":{"type":"Ref","name":"q"}}}]}}}})").c_str(), &qfirst));
  dump("FN2 split deliverToChild=false, Listener child", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"GroupSplit","child":{"type":"Listener","streamKey":"BTC","field":"qty"}}}})").c_str(), &qfirst));
  dump("FN3 split(false) child Chain[Listener qty, AA px] under window", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"BucketTime","ms":60000,"child":{"type":"GroupSplit","child":{"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"qty"},{"type":"Expr","expr":{"ref":"value"}}]}}}}})").c_str(), &qfirst));
  dump("FN4 window child: Pack{x: Ref q(late binding), y: AA qty}", replay(req(R"({"type":"Let","bindings":{"q":{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}},"body":{"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{"a":{"type":"Ref","name":"q"},"b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}}}})").c_str()));
  dump("FN5 nested Let ref chain current", replay(req(R"({"type":"Let","bindings":{"x":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},"body":{"type":"Let","bindings":{"y":{"type":"Ref","name":"x"}},"body":{"type":"Pack","fields":{"b":{"type":"Ref","name":"y"},)" + a + "}}}}").c_str()));
  dump("FN6 window child Let{q: Listener-chain}", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"BucketTime","ms":60000,"child":{"type":"Let","bindings":{"q":{"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"qty"},{"type":"Expr","expr":{"ref":"value"}}]}},"body":{"type":"Ref","name":"q"}}}}})").c_str(), &qfirst));
  dump("FN7 Tee[BucketTime, Listener-in-Chain-to-window]", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"Tee","outputs":[{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},{"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"qty"},{"type":"Expr","expr":{"ref":"value"}}]}]}}})").c_str(), &qfirst));
  // FP attempts
  dump("FP1 Chain[Expr, BucketTime{child}] beside BT (obc)", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"Chain","stages":[{"type":"Expr","expr":{"ref":"value"}},{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}]}}})", true).c_str()));
  dump("FP1b Chain[Filter, BucketTime{child}] beside BT (obc)", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"Chain","stages":[{"type":"Filter","when":true},{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}]}}})", true).c_str()));
  dump("FP1c Chain[AA qty, BucketTime childless] beside BT (obc)", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"Chain","stages":[{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},{"type":"BucketTime","ms":60000}]}}})", true).c_str()));
  dump("FP2 Chain[BucketTime childless, AA qty] beside BT (obc)", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000},{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}})", true).c_str()));
  dump("FP3 GroupSplit{BT} beside BT (obc)", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"GroupSplit","child":{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","field":"qty"}}}}})", true).c_str()));
  dump("FP4 Let body=BT, binding BT (obc)", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"Let","bindings":{"q":{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}},"body":{"type":"Ref","name":"q"}}}})", true).c_str()));
  dump("FP5 Tee[BT qty] beside BT (obc)", replay(req(R"({"type":"Pack","fields":{)" + a + R"(,"b":{"type":"Tee","outputs":[{"type":"Chain","stages":[{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},{"type":"Expr","expr":{"ref":"value"}}]}]}}})", true).c_str()));
  dump("FP6 window child Let{q: AA qty, body: Pack{a:Ref q,b:AA px}} (obc)", replay(req(R"({"type":"BucketTime","ms":60000,"child":{"type":"Let","bindings":{"q":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}},"body":{"type":"Pack","fields":{"b":{"type":"Ref","name":"q"},"a":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})", true).c_str()));
  dump("FP7 window child Pack{a: Switch[AA px], b: GroupSplit{AA qty}} (obc)", replay(req(R"({"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{"a":{"type":"Switch","select":0,"cases":[{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]},"b":{"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"qty"}}}}})", true).c_str()));
}
TEST(ScratchReview2, FpAlone) {
  dump("FP1 alone Chain[Expr, BT{AA qty}]", replay(R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[{"type":"Expr","expr":{"ref":"value"}},{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}]}})"), 4);
  dump("FP1c alone Chain[AA qty, BT childless]", replay(R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"},{"type":"BucketTime","ms":60000}]}})"), 4);
  dump("FP1 as Pack, b first (obc)", replay(req(R"({"type":"Pack","fields":{"b":{"type":"Chain","stages":[{"type":"Expr","expr":{"ref":"value"}},{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}]},"a":)" + std::string(BTpx) + "}}", true).c_str()), 3);
}
