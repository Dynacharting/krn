// ENC-1829 — a `Chain` owns every one of its stages.
//
// A `Listener` holds its downstream only as a weak_ptr, and nothing propagates
// `shutdown()` downstream through a `Worker`. So a `Chain` that returned just
// stages[0]'s head left its later stages owned by nobody but that head:
//
//   * `GroupSplit{child: Chain[Listener qty, Worker last]}` — the split keeps
//     only the Chain's head (the Listener), so the Worker was freed and the
//     split's child produced 0 outputs.
//   * `AGG(Chain[Worker last, GroupSplit{child: Listener qty}], Listener px)` —
//     the join keeps the Chain's head (the Worker) as its lifecycle root, so
//     teardown never reached the GroupSplit and its child Listener stayed
//     subscribed. The same leak under a plain `node`.
//
// Found by ENC-1822's adversarial review. Driven through `buildForRequest` and
// a real Dispatcher, pool-less (the fill replay shape) and pooled. Every qty
// is negative and every px positive, so which field arrived is visible.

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

struct Result {
  std::vector<Out> out;
  std::size_t      subsDuring{0};
  std::size_t      subsAfter{0};
};

// Build `json`, feed `kTicks` BTC ticks, tear down exactly as a session does
// (every keepAlive node, then the head), and report what the terminal saw and
// how many Dispatcher subscriptions the request held during and after.
Result run(const char* json, rt::ThreadPool* pool) {
  Result r;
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
    return r;
  }

  for (int i = 0; i < kTicks; ++i) {
    tick(disp, "BTC", i);
    if (pool) pool->drain();   // a deterministic order, not a timing
  }
  r.subsDuring = disp.subscriptionCount() - before;

  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  if (pool) pool->drain();
  r.subsAfter = disp.subscriptionCount() - before;
  r.out = sink->out();
  return r;
}

// Shape 1: a split whose child is a Chain headed by a Listener.
constexpr const char* kSplitOfListenerChain = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"GroupSplit","child":{"type":"Chain","stages":[
    {"type":"Listener","field":"qty"},
    {"type":"Worker","fn":"last"}]}}})";

void expectSplitOfListenerChain(const Result& r, const char* what) {
  // The first px tick names the key and builds the child; its qty Listener
  // hears every tick from the next one on, through the Worker.
  ASSERT_EQ(r.out.size(), static_cast<std::size_t>(kTicks - 1))
      << what << ": the Chain's Worker was freed, the split's child is dead";
  for (std::size_t i = 0; i < r.out.size(); ++i)
    EXPECT_DOUBLE_EQ(r.out[i].value, qtyAt(static_cast<int>(i) + 1)) << what;
  EXPECT_EQ(r.subsDuring, 2u) << what << ": head px Listener + the group's qty Listener";
  EXPECT_EQ(r.subsAfter, 0u) << what << ": teardown left a Listener subscribed";
}

TEST(ChainLifecycle, ASplitChildChainHeadedByAListenerKeepsItsLaterStages_PoolLess) {
  expectSplitOfListenerChain(run(kSplitOfListenerChain, nullptr), "pool-less");
}

TEST(ChainLifecycle, ASplitChildChainHeadedByAListenerKeepsItsLaterStages_Pooled) {
  rt::ThreadPool pool(2);
  expectSplitOfListenerChain(run(kSplitOfListenerChain, &pool), "pooled");
  pool.shutdown();
}

// The same Chain as a join input: the join keeps only the input's head.
TEST(ChainLifecycle, AJoinInputChainHeadedByAListenerKeepsItsLaterStages) {
  constexpr const char* kJoin = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Chain","stages":[
        {"type":"Listener","streamKey":"BTC","field":"qty"},
        {"type":"Worker","fn":"last"}]},
      {"type":"Listener","streamKey":"BTC","field":"px"}]}})";
  const auto r = run(kJoin, nullptr);
  ASSERT_FALSE(r.out.empty()) << "the Chain's Worker was freed, the join never fired";
  ASSERT_EQ(r.out.size() % 2, 0u);
  for (std::size_t i = 0; i < r.out.size(); i += 2) {
    EXPECT_LT(r.out[i].value, 0.0) << "tuple " << i / 2 << " port 0";
    EXPECT_GT(r.out[i + 1].value, 0.0) << "tuple " << i / 2 << " port 1";
  }
  EXPECT_EQ(r.subsAfter, 0u);
}

// Shape 2: a Chain whose LATER stage is a GroupSplit, as a join input. The
// join's lifecycle root was only the Chain's head (the Worker), so the split —
// and the Listener it built — was never shut down.
TEST(ChainLifecycle, ASplitInsideAJoinInputChainIsTornDown) {
  constexpr const char* kJoin = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Chain","stages":[
        {"type":"Worker","fn":"last"},
        {"type":"GroupSplit","child":{"type":"Listener","field":"qty"}}]},
      {"type":"Listener","streamKey":"BTC","field":"px"}]}})";
  for (int pooled = 0; pooled < 2; ++pooled) {
    rt::ThreadPool pool(2);
    const auto r = run(kJoin, pooled ? &pool : nullptr);
    const char* what = pooled ? "pooled" : "pool-less";
    ASSERT_FALSE(r.out.empty()) << what << ": the join never fired";
    EXPECT_EQ(r.subsDuring, 3u) << what << ": head, px, and the group's qty Listener";
    EXPECT_EQ(r.subsAfter, 0u) << what << ": the split's Listener outlived teardown";
    pool.shutdown();
  }
}

// Shape 2 under a plain `node`: the request keeps only the Chain's head.
TEST(ChainLifecycle, ASplitInsideANodeChainIsTornDown) {
  constexpr const char* kNode = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"Worker","fn":"last"},
      {"type":"GroupSplit","child":{"type":"Listener","field":"qty"}}]}})";
  for (int pooled = 0; pooled < 2; ++pooled) {
    rt::ThreadPool pool(2);
    const auto r = run(kNode, pooled ? &pool : nullptr);
    const char* what = pooled ? "pooled" : "pool-less";
    ASSERT_EQ(r.out.size(), static_cast<std::size_t>(kTicks - 1)) << what;
    for (const auto& o : r.out) EXPECT_LT(o.value, 0.0) << what << ": a px on the qty child";
    EXPECT_EQ(r.subsDuring, 2u) << what;
    EXPECT_EQ(r.subsAfter, 0u) << what << ": the split's Listener outlived teardown";
    pool.shutdown();
  }
}

// A Chain is built tail-first, so a bad EARLIER stage throws after the later
// ones — a GroupSplit, a Listener — already exist. They must be torn down, or
// every rejected subscribe leaks a subscription (review of ENC-1829).
TEST(ChainLifecycle, AFailedChainBuildLeavesNoSubscription) {
  constexpr const char* kBad = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[
      {"type":"Worker","fn":"no_such_fn"},
      {"type":"GroupSplit","child":{"type":"Listener","field":"qty"}},
      {"type":"Listener","field":"qty"}]}})";
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(kBad);
  ASSERT_FALSE(d.HasParseError());
  const std::size_t before = disp.subscriptionCount();
  EXPECT_THROW(tree::buildForRequest(d, deps, std::make_shared<Sink>()),
               std::exception);
  EXPECT_EQ(disp.subscriptionCount() - before, 0u)
      << "a stage built before the throw stayed subscribed";
}

// A one-stage Chain is its stage: nothing to own, and it still tears down.
TEST(ChainLifecycle, AOneStageChainIsUnchanged) {
  constexpr const char* kOne = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[{"type":"Worker","fn":"last"}]}})";
  const auto r = run(kOne, nullptr);
  ASSERT_EQ(r.out.size(), static_cast<std::size_t>(kTicks));
  for (int i = 0; i < kTicks; ++i) EXPECT_DOUBLE_EQ(r.out[i].value, pxAt(i));
  EXPECT_EQ(r.subsAfter, 0u);
}

} // namespace
