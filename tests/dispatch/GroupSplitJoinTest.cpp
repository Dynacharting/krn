// ENC-1822 — a join whose input is a GroupSplit over a live feed never fired.
//
// `AGG(GroupSplit{child: Listener}, …)`: the GroupSplit builds its child — and
// so the child's Listener — lazily, on the first value it is handed for a key.
// The join's clock rule (`declaredInputIsSelfClocked`) saw that Listener in the
// child's JSON, called the whole input self-clocked and did not clock it. So
// nothing ever handed the GroupSplit a value, the Listener was never built, and
// the join never completed a tuple: 0 outputs, no error (found by ENC-1761's
// reviewer, krn #128).
//
// The fix clocks the GroupSplit (its child cannot be its clock: it does not
// exist yet) and keeps the clock out of a child that has its own clock, so the
// clock's value never becomes a join member (SPEC
// specs/2026-09-20-krn-join-correctness §5 Q1). Every qty here is negative and
// every px positive, so a px value on the qty port is visible.
//
// Driven through `buildForRequest` and a real Dispatcher, pool-less (the fill
// replay shape) and pooled (a live session's shape). Nothing reads a clock.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/rt/ThreadPool.hpp"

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

constexpr std::int64_t kT0Ns   = 1'789'862'400'000LL * 1'000'000LL;
constexpr std::int64_t kStepNs = 15'000LL * 1'000'000LL;
constexpr int          kTicks  = 20;

struct Out {
  std::string symbol;
  double      value;
};

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    const double* d = std::get_if<double>(&sv.value);
    out_.push_back(Out{sv.symbol, d ? *d : 0.0});
  }
  void shutdown() noexcept override {}
  std::vector<Out> out() const { std::lock_guard<std::mutex> lk(mx_); return out_; }
private:
  mutable std::mutex mx_;
  std::vector<Out> out_;
};

double pxAt(int i)  { return 100.0 + i; }    // always positive
double qtyAt(int i) { return -1.0 - i; }     // always negative

void tick(Dispatcher& disp, const std::string& sym, int i) {
  auto payload = std::make_shared<rapidjson::Document>();
  payload->SetObject();
  payload->AddMember("px",  pxAt(i),  payload->GetAllocator());
  payload->AddMember("qty", qtyAt(i), payload->GetAllocator());
  Event ev;
  ev.symbol      = sym;
  ev.payload     = payload;
  ev.eventTimeNs = kT0Ns + i * kStepNs;
  disp.onTick(ev);
}

// Build `json`, feed `kTicks` ticks for each of `symbols` (interleaved), tear
// down, return what the terminal saw. `pool` null = the pool-less replay shape.
std::vector<Out> run(const char* json, const std::vector<std::string>& symbols,
                     rt::ThreadPool* pool, std::size_t* subsDuring = nullptr,
                     std::size_t* subsAfter = nullptr) {
  AtomicStore store;
  Dispatcher disp(pool, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  deps.pool       = pool;

  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  auto sink = std::make_shared<Sink>();
  const std::size_t before = disp.subscriptionCount();
  tree::BuiltChain chain;
  try {
    chain = tree::buildForRequest(d, deps, sink);
  } catch (const std::exception& ex) {
    ADD_FAILURE() << "did not build: " << ex.what();
    return {};
  }

  for (int i = 0; i < kTicks; ++i) {
    for (const auto& s : symbols) {
      tick(disp, s, i);
      if (pool) pool->drain();   // a deterministic order, not a timing
    }
  }
  if (subsDuring) *subsDuring = disp.subscriptionCount() - before;

  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  if (pool) pool->drain();
  if (subsAfter) *subsAfter = disp.subscriptionCount() - before;
  return sink->out();
}

// The ticket's minimal tree: one input is a GroupSplit over the live feed.
constexpr const char* kSplitJoin = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"Aggregate","arity":2,"inputs":[
    {"type":"GroupSplit","child":{"type":"Listener","field":"qty"}},
    {"type":"Listener","streamKey":"BTC","field":"px"}]}})";

// Each output tuple is forwarded member by member in declared port order, so
// even positions are port 0 (qty) and odd ones port 1 (px).
void expectQtyPxTuples(const std::vector<Out>& out, const char* what) {
  ASSERT_FALSE(out.empty()) << what << ": the join never fired";
  ASSERT_EQ(out.size() % 2, 0u) << what;
  for (std::size_t i = 0; i < out.size(); i += 2) {
    EXPECT_LT(out[i].value, 0.0)
        << what << ": tuple " << i / 2 << " port 0 carried " << out[i].value
        << " — a px (clock) value on the qty port";
    EXPECT_GT(out[i + 1].value, 0.0) << what << ": tuple " << i / 2;
  }
}

} // namespace

TEST(GroupSplitJoin, AGroupSplitInputOfAJoinFires_PoolLess) {
  std::size_t during = 0, after = 0;
  const auto out = run(kSplitJoin, {"BTC"}, nullptr, &during, &after);
  expectQtyPxTuples(out, "pool-less");
  // The group is discovered by the first tick, so its Listener hears from the
  // second tick on; every later tick completes one tuple.
  ASSERT_EQ(out.size(), 2u * (kTicks - 1));
  EXPECT_DOUBLE_EQ(out.front().value, qtyAt(1));
  EXPECT_EQ(during, 3u) << "head Listener, px Listener, and the group's qty Listener";
  EXPECT_EQ(after, 0u) << "teardown left a Listener subscribed";
}

TEST(GroupSplitJoin, AGroupSplitInputOfAJoinFires_Pooled) {
  rt::ThreadPool pool(2);
  std::size_t after = 0;
  const auto out = run(kSplitJoin, {"BTC"}, &pool, nullptr, &after);
  expectQtyPxTuples(out, "pooled");
  EXPECT_EQ(out.size(), 2u * (kTicks - 1));
  EXPECT_EQ(after, 0u);
  pool.shutdown();
}

// Both inputs split. The split's key comes from the clock (the head Listener),
// so each child listens to BTC; an interleaved ETH feed must not leak in, and
// each tuple pairs one tick's qty with the same tick's px.
TEST(GroupSplitJoin, TwoSplitInputsJoinOneTickWithItself) {
  constexpr const char* kBoth = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"GroupSplit","child":{"type":"Listener","field":"qty"}},
      {"type":"SymbolSplit","child":{"type":"Listener","field":"px"}}]}})";
  std::size_t after = 0;
  const auto out = run(kBoth, {"BTC", "ETH"}, nullptr, nullptr, &after);
  expectQtyPxTuples(out, "two splits");
  ASSERT_EQ(out.size(), 2u * (kTicks - 1));
  for (std::size_t i = 0; i < out.size(); i += 2) {
    EXPECT_EQ(out[i].symbol, "BTC");
    EXPECT_EQ(out[i + 1].symbol, "BTC");
    // px(i) + qty(i) == 99 for every tick i: both members are from one tick.
    EXPECT_DOUBLE_EQ(out[i].value + out[i + 1].value, 99.0)
        << "qty and px of one tuple come from different ticks";
  }
  EXPECT_EQ(after, 0u);
}

// Outside a join, a split whose child is a pure transform is unchanged: the
// upstream value is the child's data (corpus 136-145's shape).
TEST(GroupSplitJoin, ASplitOverATransformStillReceivesItsUpstream) {
  constexpr const char* kTransform = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"GroupSplit","child":{"type":"Worker","fn":"last"}}})";
  const auto out = run(kTransform, {"BTC"}, nullptr);
  ASSERT_EQ(out.size(), static_cast<std::size_t>(kTicks));
  for (int i = 0; i < kTicks; ++i) EXPECT_DOUBLE_EQ(out[i].value, pxAt(i));
}

// Review finding 1: a split over a FAN-IN that mixes a pull input with a
// Listener must still hand the fan-in its value — the fan-in uses it only as
// the clock for its pull input, never as a member. (An early draft withheld it
// because a Listener appears in the child, and this shape went from 20 outputs
// to 0.) The accessor reads qty, the Listener reads px.
TEST(GroupSplitJoin, ASplitOverAMixedFanInStillClocksItsPullInput) {
  constexpr const char* kMixed = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"GroupSplit","child":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"AtomicAccessor","field":"qty"},
      {"type":"Listener","field":"px"}]}}})";
  const auto out = run(kMixed, {"BTC"}, nullptr);
  expectQtyPxTuples(out, "split over a mixed fan-in");
  EXPECT_GE(out.size(), 2u * (kTicks - 1));

  // And as a join input: the outer join clocks the split, the split clocks the
  // inner fan-in, and the inner accessor fires.
  constexpr const char* kNested = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"GroupSplit","child":{"type":"Aggregate","arity":2,"inputs":[
        {"type":"AtomicAccessor","field":"qty"},
        {"type":"Listener","field":"px"}]}},
      {"type":"Listener","streamKey":"BTC","field":"px"}]}})";
  EXPECT_FALSE(run(kNested, {"BTC"}, nullptr).empty())
      << "the split's inner fan-in was never clocked";
}

// Review finding 2: the split's child is built lazily, after an enclosing
// `Let` builder has returned, so a `Ref` in it used to resolve through a
// dangling binding scope (ASan: stack-use-after-return). Refused at build
// time, leaving nothing subscribed.
TEST(GroupSplitJoin, ARefInASplitChildIsRefused) {
  constexpr const char* kRef = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Let","bindings":{"q":{"type":"AtomicAccessor","field":"qty"}},
      "body":{"type":"GroupSplit","child":{"type":"Aggregate","arity":2,"inputs":[
        {"type":"Ref","name":"q"},
        {"type":"Listener","field":"px"}]}}}})";
  // Review round 3: a Let's binding producers see only the OUTER scope, so a
  // producer naming a sibling binding is free too. It used to pass the build
  // and throw "unknown binding" out of the first tick.
  constexpr const char* kSibling = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"GroupSplit","child":{"type":"Let",
      "bindings":{"a":{"type":"AtomicAccessor","field":"qty"},
                  "b":{"type":"Chain","stages":[{"type":"Ref","name":"a"},
                                                {"type":"Worker","fn":"last"}]}},
      "body":{"type":"Ref","name":"b"}}}})";
  for (const char* json : {kRef, kSibling}) {
    AtomicStore store;
    Dispatcher disp(nullptr, &store);
    tree::Deps deps;
    deps.store      = &store;
    deps.dispatcher = &disp;
    rapidjson::Document d;
    d.Parse(json);
    ASSERT_FALSE(d.HasParseError());
    const std::size_t before = disp.subscriptionCount();
    std::string why;
    try {
      tree::buildForRequest(d, deps, std::make_shared<Sink>());
    } catch (const std::exception& ex) {
      why = ex.what();
    }
    EXPECT_NE(why.find("may not contain a 'Ref'"), std::string::npos)
        << "'" << why << "' " << json;
    EXPECT_EQ(disp.subscriptionCount(), before);
  }
}

// Review round 2: a Listener LATER in a Chain child is reached too — the value
// flows through the Worker into it, and it forwards the value as its own
// data. Checking only stages[0] put the clock's px on the qty port. Also
// wrapped in a Tee and in a nested split.
TEST(GroupSplitJoin, TheClockNeverReachesALaterListenerInASplitChild) {
  const char* kShapes[] = {
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Aggregate","arity":2,"inputs":[
          {"type":"GroupSplit","child":{"type":"Chain","stages":[
            {"type":"Worker","fn":"last"},{"type":"Listener","field":"qty"}]}},
          {"type":"Listener","streamKey":"BTC","field":"px"}]}})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Aggregate","arity":2,"inputs":[
          {"type":"GroupSplit","child":{"type":"Tee","outputs":[
            {"type":"Chain","stages":[
              {"type":"Worker","fn":"last"},{"type":"Listener","field":"qty"}]}]}},
          {"type":"Listener","streamKey":"BTC","field":"px"}]}})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Aggregate","arity":2,"inputs":[
          {"type":"GroupSplit","child":{"type":"GroupSplit","child":{"type":"Chain","stages":[
            {"type":"Worker","fn":"last"},{"type":"Listener","field":"qty"}]}}},
          {"type":"Listener","streamKey":"BTC","field":"px"}]}})",
  };
  rt::ThreadPool pool(2);
  for (rt::ThreadPool* p : {static_cast<rt::ThreadPool*>(nullptr), &pool}) {
    for (const char* json : kShapes) {
      const auto out = run(json, {"BTC", "ETH"}, p);
      EXPECT_FALSE(out.empty()) << (p ? "pooled: " : "inline: ") << json;
      for (std::size_t i = 0; i + 1 < out.size(); i += 2)
        EXPECT_LT(out[i].value, 0.0)
            << (p ? "pooled" : "inline") << ", tuple " << i / 2
            << " port 0 carried " << out[i].value
            << " — the clock's px leaked through the Chain: " << json;
    }
  }
  pool.shutdown();
}

// Review round 2: a `Let` INSIDE the split's child binds its own scope during
// the lazy build, so its `Ref`s are safe and must still build and fire.
TEST(GroupSplitJoin, ALetInsideASplitChildStillBuilds) {
  constexpr const char* kLetInside = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"GroupSplit","child":{"type":"Let",
      "bindings":{"q":{"type":"AtomicAccessor","field":"qty"}},
      "body":{"type":"Aggregate","arity":2,"inputs":[
        {"type":"Ref","name":"q"},
        {"type":"Listener","field":"px"}]}}}})";
  const auto out = run(kLetInside, {"BTC"}, nullptr);
  expectQtyPxTuples(out, "Let inside the split child");
}

// A GroupSplit whose child has no clock of its own still receives the clock,
// as before: the clock is what drives a pull child.
TEST(GroupSplitJoin, AGroupSplitOverAPullChildIsStillClocked) {
  constexpr const char* kPull = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"qty"}},
      {"type":"Listener","streamKey":"BTC","field":"px"}]}})";
  const auto out = run(kPull, {"BTC"}, nullptr);
  expectQtyPxTuples(out, "pull child");
  EXPECT_EQ(out.size(), 2u * kTicks);
}
