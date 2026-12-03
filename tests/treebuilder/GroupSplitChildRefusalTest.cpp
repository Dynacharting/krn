// ENC-1863 / SPEC specs/2026-12-01-chart-fill §2.7 B (the exception paragraph),
// D-o (refuse, never approximate).
//
// A `GroupSplit` builds its child per key, lazily, when the key's first value
// arrives. A build error there is logged and binds nothing
// (`src/nodes/GroupSplit.cpp`), so the client gets no error and that key emits
// nothing. The builder therefore probes one child at build time
// (`probeChildClock` in `src/core/TreeBuilder.cpp`). It used to re-throw only
// the look-ahead refusals (B4–B6) and swallow every other error, so B1
// (a bad `latenessMs`), B2 (`latenessMs` on an `Interval`) and B3 (a timer on a
// timer's bind path) — and every other node-build refusal — built silently
// inside a child.
//
// THE CENSUS. Every case below is a shape §2.7 lists (or a generic build error,
// §2.7 E), built twice: once as the request's `node`, once as the child of a
// `GroupSplit` that is the request's `node`. The first must be refused (the
// case is live); the second must be refused WITH THE SAME MESSAGE. Phases A
// (key flow) and C (the join census) already reached the child; they are here
// so a regression there is caught too.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/rt/ThreadPool.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <ostream>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

class Sink final : public INode {
public:
  void onValue(const StreamValue&) override { ++values; }
  void shutdown() noexcept override {}
  std::atomic<int> values{0};
};

struct Built {
  std::string error;              // empty when the request built
  std::size_t listenersAfter{0};  // subscriptions left after a refusal
  int         sinkValues{0};      // values that reached the sink (built case)
};

std::string request(const std::string& node) {
  return R"({"streamKey":"BTC","field":"px","node":)" + node + "}";
}

std::string inGroupSplit(const std::string& child) {
  return R"({"type":"GroupSplit","child":)" + child + "}";
}

// Build the request on a pool-less Dispatcher (the fill's replay shape). When
// it builds, drive a few ticks through it so a child that cannot build is seen
// to emit nothing.
Built build(const std::string& json) {
  Built b;
  AtomicStore store;
  Dispatcher  disp(/*threadPool=*/nullptr, &store);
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
    b.error          = ex.what();
    b.listenersAfter = disp.subscriptionCount();
    return b;
  }
  constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;
  for (std::int64_t t = 0; t <= 5 * 60'000; t += 15'000) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px",  100.0 + static_cast<double>(t / 15'000), payload->GetAllocator());
    payload->AddMember("qty", 500.0 + static_cast<double>(t / 15'000), payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t) * 1'000'000;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  b.sinkValues = sink->values.load();
  return b;
}

const std::string kAA  = R"({"type":"AtomicAccessor","field":"px"})";
const std::string kAAq = R"({"type":"AtomicAccessor","field":"qty"})";

std::string bucketTime(const std::string& extra, const std::string& child) {
  return R"({"type":"BucketTime","ms":60000)" + extra + R"(,"child":)" + child + "}";
}
std::string interval(const std::string& extra, const std::string& child) {
  return R"({"type":"Interval","ms":60000)" + extra + R"(,"child":)" + child + "}";
}

struct Case {
  const char* name;
  std::string node;      // the shape, as the request's `node`
  const char* expect;    // a substring of the refusal
};

std::vector<Case> census() {
  return {
    // ── B1: a bad `latenessMs` on BucketTime / TumblingWindow ──────────────
    {"B1_BucketTime_negative",  bucketTime(R"(,"latenessMs":-1)", kAA),
     "BucketTime: 'latenessMs' must be a non-negative integer"},
    {"B1_BucketTime_string",    bucketTime(R"(,"latenessMs":"5")", kAA),
     "BucketTime: 'latenessMs' must be a non-negative integer"},
    {"B1_BucketTime_fraction",  bucketTime(R"(,"latenessMs":1.5)", kAA),
     "BucketTime: 'latenessMs' must be a non-negative integer"},
    {"B1_BucketTime_too_large", bucketTime(R"(,"latenessMs":5000000000000)", kAA),
     "BucketTime: 'latenessMs' is too large"},
    // Reduced before the terminal: a raw window is refused as an
    // array-valued terminal first (ENC-1470).
    {"B1_TumblingWindow_negative",
     R"({"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000,"latenessMs":-1},{"type":"VectorReducer","fn":"last"}]})",
     "TumblingWindow: 'latenessMs' must be a non-negative integer"},
    {"B1_TumblingWindow_too_large",
     R"({"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000,"latenessMs":5000000000000},{"type":"VectorReducer","fn":"last"}]})",
     "TumblingWindow: 'latenessMs' is too large"},

    // ── B2: `latenessMs` on an Interval ────────────────────────────────────
    {"B2_Interval_latenessMs",  interval(R"(,"latenessMs":0)", kAA),
     "Interval: 'latenessMs' is not supported"},

    // ── B3: a timer on a timer's bind path ─────────────────────────────────
    {"B3_BucketTime_over_Interval", bucketTime("", interval("", kAA)),
     "BucketTime: its child is sampled at the clock but is itself an event-time timer"},
    {"B3_Interval_over_BucketTime", interval("", bucketTime("", kAA)),
     "Interval: its child is sampled at the clock but is itself an event-time timer"},
    {"B3_BucketTime_over_BucketTime", bucketTime("", bucketTime("", kAA)),
     "BucketTime: its child is sampled at the clock but is itself an event-time timer"},
    {"B3_through_Tee",
     bucketTime("", R"({"type":"Tee","outputs":[)" + interval("", kAA) + "," + kAA + "]}"),
     "BucketTime: its child is sampled at the clock but is itself an event-time timer"},
    {"B3_through_join_input",
     bucketTime("", R"({"type":"Pack","fields":{"a":)" + interval("", kAA) +
                    R"(,"b":)" + kAAq + "}}"),
     "BucketTime: its child is sampled at the clock but is itself an event-time timer"},

    // ── B4–B6 (B7): look-ahead — already refused in a child before ENC-1863 ─
    {"B4_reader_behind_stage_in_timer_child",
     bucketTime("", R"({"type":"Chain","stages":[{"type":"Expr","expr":{"ref":"value"}},)" +
                    kAA + "]}"),
     "look-ahead"},
    {"B5_reader_after_timer",
     R"({"type":"Chain","stages":[)" + bucketTime("", kAA) + "," + kAAq + "]}",
     "look-ahead"},
    {"B6_reader_after_TumblingWindow",
     R"({"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000},)" + kAA + "]}",
     "look-ahead"},

    // ── A: key flow — the walk already reaches a child ─────────────────────
    {"A1_two_grids_merge",
     R"({"type":"Pack","fields":{"a":)" + bucketTime("", kAA) +
     R"(,"b":{"type":"BucketTime","ms":30000,"child":)" + kAAq + "}}}",
     ""},
    {"A7_rollup_not_a_multiple",
     R"({"type":"Chain","stages":[)" + bucketTime("", kAA) +
     R"(,{"type":"TumblingWindow","periodMs":90000}]})",
     ""},
    {"A11_rollup_lateness_shorter",
     R"({"type":"Chain","stages":[)" + bucketTime(R"(,"latenessMs":120000)", kAA) +
     R"(,{"type":"TumblingWindow","periodMs":60000,"latenessMs":0}]})",
     ""},

    // ── C: the join census — the probe already forwarded it ────────────────
    {"C1_window_beside_current",
     R"({"type":"Pack","fields":{"a":)" + bucketTime("", kAA) + R"(,"b":)" + kAAq + "}}",
     ""},
    {"C2_Interval_beside_BucketTime",
     R"({"type":"Pack","fields":{"a":)" + interval("", kAA) +
     R"(,"b":)" + bucketTime("", kAAq) + "}}",
     ""},

    // ── D: older refusals in the same family ───────────────────────────────
    {"D_by_unknown",
     R"({"type":"Pack","by":"typo","fields":{"a":)" + kAA + "}}", "'by'"},
    {"D_by_origin",
     R"({"type":"Pack","by":"origin","fields":{"a":)" + kAA + "}}", "origin"},
    {"D_by_repeated",
     R"({"type":"Pack","by":"none","by":"streamKey","fields":{"a":)" + kAA + "}}",
     "more than once"},
    {"D_by_not_a_string",
     R"({"type":"Pack","by":12,"fields":{"a":)" + kAA + "}}", "must be a string"},
    {"D_by_on_a_Worker",
     R"({"type":"Worker","fn":"last","by":"none"})", "'by'"},
    {"D_Aggregate_arity_mismatch",
     R"({"type":"Aggregate","arity":3,"inputs":[)" + kAA + "," + kAAq + "]}", "arity"},
    {"D_Aggregate_empty_inputs",
     R"({"type":"Aggregate","arity":1,"inputs":[]})", "Aggregate"},

    // ── E: generic build errors ────────────────────────────────────────────
    {"E_unknown_node_type",  R"({"type":"NoSuchNode"})", "unknown node type"},
    {"E_Worker_unknown_fn",  R"({"type":"Worker","fn":"no_such_fn"})", "unknown fn"},
    {"E_Worker_missing_fn",  R"({"type":"Worker"})", "missing 'fn'"},
    {"E_BucketTime_no_ms",   R"({"type":"BucketTime","child":)" + kAA + "}",
     "positive 'ms' required"},
    {"E_Interval_ms_too_large",
     R"({"type":"Interval","ms":4000000000001,"child":)" + kAA + "}", "exceeds maximum"},
    {"E_Expr_malformed",     R"({"type":"Expr","expr":{"op":"nope"}})", ""},
    {"E_Chain_empty",        R"({"type":"Chain","stages":[]})", "must not be empty"},
    {"E_AtomicAccessor_no_field", R"({"type":"AtomicAccessor"})", "missing 'field'"},
  };
}

void PrintTo(const Case& c, std::ostream* os) { *os << c.name; }

// The key-flow walk (phase A) names the JSON path of what it refuses, and
// inside the split that path is one `child` deeper. Nothing else may differ.
std::string withoutSplitPath(std::string s) {
  const std::string from = "node.child";
  for (std::size_t at = s.find(from); at != std::string::npos; at = s.find(from, at))
    s.replace(at, from.size(), "node");
  return s;
}

class GroupSplitChildRefusal : public ::testing::TestWithParam<Case> {};

TEST_P(GroupSplitChildRefusal, RefusedAtBuildWithTheSameMessageAsOutside) {
  const Case& c = GetParam();

  const Built outside = build(request(c.node));
  ASSERT_FALSE(outside.error.empty())
      << c.name << ": the shape must be refused outside a GroupSplit (the case "
                   "is not live)\n  " << c.node;
  EXPECT_NE(outside.error.find(c.expect), std::string::npos)
      << c.name << ": " << outside.error;

  const Built inside = build(request(inGroupSplit(c.node)));
  EXPECT_EQ(withoutSplitPath(inside.error), outside.error)
      << c.name << ": inside a GroupSplit child the shape "
      << (inside.error.empty() ? "BUILT (no error; " +
                                     std::to_string(inside.sinkValues) +
                                     " values reached the sink)"
                               : "was refused differently");
  // A refusal leaves nothing subscribed on the request's Dispatcher.
  EXPECT_EQ(inside.listenersAfter, 0u) << c.name;
}

INSTANTIATE_TEST_SUITE_P(
    Census, GroupSplitChildRefusal, ::testing::ValuesIn(census()),
    [](const ::testing::TestParamInfo<Case>& info) { return std::string(info.param.name); });

// ── Controls: a child that builds is not refused by the probe ─────────────────

TEST(GroupSplitChildRefusalControl, AGoodTimerChildStillBuildsAndEmits) {
  const Built b = build(request(inGroupSplit(bucketTime(R"(,"latenessMs":0)", kAA))));
  EXPECT_TRUE(b.error.empty()) << b.error;
  EXPECT_GT(b.sinkValues, 0);
}

TEST(GroupSplitChildRefusalControl, AGoodIntervalChildStillBuildsAndEmits) {
  const Built b = build(request(inGroupSplit(interval("", kAA))));
  EXPECT_TRUE(b.error.empty()) << b.error;
  EXPECT_GT(b.sinkValues, 0);
}

// The live shape: a ThreadPool and the strand `buildForRequest` mints. The
// probe is pool-less whatever the request is; a good child must not be
// refused for that, and must emit once built per key.
TEST(GroupSplitChildRefusalControl, AGoodChildBuildsAndEmitsWithAPool) {
  for (const std::string& child :
       {bucketTime("", kAA), interval("", kAA), std::string(kAA),
        R"({"type":"Pack","fields":{"a":)" + kAA + R"(,"b":)" + kAAq + "}}"}) {
    rt::ThreadPool pool(2);
    AtomicStore store;
    Dispatcher  disp(&pool, &store);
    tree::Deps deps;
    deps.store      = &store;
    deps.dispatcher = &disp;
    deps.pool       = &pool;
    rapidjson::Document d;
    const std::string json = request(inGroupSplit(child));
    d.Parse(json.c_str());
    ASSERT_FALSE(d.HasParseError()) << json;
    auto sink = std::make_shared<Sink>();
    tree::BuiltChain chain;
    ASSERT_NO_THROW(chain = tree::buildForRequest(d, deps, sink)) << json;
    constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;
    for (std::int64_t t = 0; t <= 5 * 60'000; t += 15'000) {
      auto payload = std::make_shared<rapidjson::Document>();
      payload->SetObject();
      payload->AddMember("px",  100.0, payload->GetAllocator());
      payload->AddMember("qty", 500.0, payload->GetAllocator());
      Event ev;
      ev.symbol      = "BTC";
      ev.payload     = payload;
      ev.eventTimeNs = (kT0Ms + t) * 1'000'000;
      disp.onTick(ev);
      pool.drain();
    }
    for (auto& n : chain.keepAlive) if (n) n->shutdown();
    if (chain.head) chain.head->shutdown();
    pool.drain();
    EXPECT_GT(sink->values.load(), 0) << json;
    pool.shutdown();
  }
}

TEST(GroupSplitChildRefusalControl, ATimerAroundASplitOfTimersIsStillRefused) {
  // B3 across the split: the outer timer's bind path reaches the child's timer
  // through the GroupSplit. Refused before ENC-1863 too (the probe answers
  // `bindAdvancesClock`); pinned here beside the cases it sits next to.
  const Built b = build(request(bucketTime("", inGroupSplit(bucketTime("", kAA)))));
  EXPECT_NE(b.error.find("itself an event-time timer"), std::string::npos) << b.error;
}

// The probe builds the child under the request's own default key. A child
// whose Listener names no `streamKey` builds per key under that key, so it
// must not be refused when the split is built with no default key — the
// per-key build always has the key.
TEST(GroupSplitChildRefusalControl, AChildListenerWithNoStreamKeyBuildsWithNoDefaultKey) {
  AtomicStore store;
  Dispatcher  disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(R"({"type":"GroupSplit","child":{"type":"Listener","field":"px"}})");
  ASSERT_FALSE(d.HasParseError());
  auto sink = std::make_shared<Sink>();
  std::shared_ptr<INode> root;
  EXPECT_NO_THROW(root = tree::buildOne(d, /*defaultStreamKey=*/"", deps, sink));
  if (root) root->shutdown();
}

} // namespace
