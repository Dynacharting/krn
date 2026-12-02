// ENC-1837 — a `Let` never shuts down a node it did not build.
//
// A binding with 2+ `Ref`s fans its producer into the Refs' DOWNSTREAMS. Those
// are borrowed — often the caller's own `downstream`. The fan-out used to be a
// `Tee`, which shuts down every output, so tearing the Let down (a normal
// teardown, or a SubBuildUnwind after a later sibling threw) shut down the
// caller's node. Inside a GroupSplit that silenced every healthy sibling key
// sharing the downstream, and in a pooled deployment nothing said so. Found by
// ENC-1832's adversarial review.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Tee.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <atomic>
#include <functional>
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

// A terminal that records what reached it and how often it was shut down.
class Probe final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    out_.push_back(sv.symbol);
  }
  void shutdown() noexcept override { shutdowns.fetch_add(1); }
  std::size_t count(const std::string& sym) const {
    std::lock_guard<std::mutex> lk(mx_);
    std::size_t n = 0;
    for (const auto& s : out_) if (s == sym) ++n;
    return n;
  }
  std::atomic<int> shutdowns{0};
private:
  mutable std::mutex mx_;
  std::vector<std::string> out_;
};

void tick(Dispatcher& disp, const std::string& sym, int i) {
  auto payload = std::make_shared<rapidjson::Document>();
  payload->SetObject();
  payload->AddMember("px", 100.0 + i, payload->GetAllocator());
  payload->AddMember("f",  7.0 + i,   payload->GetAllocator());
  Event ev;
  ev.symbol      = sym;
  ev.payload     = payload;
  ev.eventTimeNs = kT0Ns + i * kStepNs;
  disp.onTick(ev);
}

// --- The Tee mode itself --------------------------------------------------

// A probe that samples at the clock, so the clock-hop answers are not all false.
class ClockProbe final : public INode {
public:
  void onValue(const StreamValue&) override { values.fetch_add(1); }
  void shutdown() noexcept override { shutdowns.fetch_add(1); }
  bool samplesAtClock() const noexcept override { return true; }
  std::function<void()> bindAtClock(const StreamValue& sv) override {
    return [this, sv] { onValue(sv); };
  }
  std::atomic<int> values{0};
  std::atomic<int> shutdowns{0};
};

TEST(LetBorrowedConsumer, ABorrowingTeeForwardsLikeAnOwningOneAndShutsNothing) {
  for (const auto mode : {Tee::Outputs::Owned, Tee::Outputs::Borrowed}) {
    auto a = std::make_shared<ClockProbe>();
    auto b = std::make_shared<Probe>();
    Tee tee({a, b}, mode);
    // The data plane and the clock-hop answers do not depend on ownership.
    EXPECT_TRUE(tee.samplesAtClock());
    EXPECT_FALSE(tee.withholdsValue());
    StreamValue sv;
    sv.symbol = "BTC";
    tee.onValue(sv);
    if (auto deliver = tee.bindAtClock(sv)) deliver();
    EXPECT_EQ(a->values.load(), 2);
    EXPECT_EQ(b->count("BTC"), 2u);

    tee.shutdown();
    const int expected = mode == Tee::Outputs::Owned ? 1 : 0;
    EXPECT_EQ(a->shutdowns.load(), expected);
    EXPECT_EQ(b->shutdowns.load(), expected);
    EXPECT_EQ(tee.size(), 0u) << "a shut Tee still holds its outputs";
    tee.onValue(sv);
    EXPECT_EQ(a->values.load(), 2) << "a shut Tee still forwards";
  }
}

// --- The Let alone, against a probe terminal --------------------------------

// Build `letJson` with the probe as its downstream, feed it, tear it down, and
// report how many times the Let shut the probe down. `refs` is how many Ref
// consumers the binding has, so the delivery count is the positive control:
// the probe really is the Refs' downstream.
void expectLetLeavesProbeUp(const char* letJson, std::size_t refs) {
  AtomicStore store;
  Dispatcher  disp(nullptr, &store);
  tree::Deps  deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(letJson);
  ASSERT_FALSE(d.HasParseError()) << letJson;

  auto probe = std::make_shared<Probe>();
  auto let   = tree::buildOne(d, "BTC", deps, probe);
  ASSERT_TRUE(let);
  tick(disp, "BTC", 0);
  tick(disp, "BTC", 1);
  EXPECT_EQ(probe->count("BTC"), 2 * refs)
      << "control: the probe is not the Refs' downstream, so 0 shutdowns proves nothing";

  let->shutdown();
  EXPECT_EQ(probe->shutdowns.load(), 0)
      << "tearing the Let down shut down a node it did not build";
  EXPECT_EQ(disp.subscriptionCount(), 0u) << "the Let's own Listener stayed subscribed";

  tick(disp, "BTC", 2);
  EXPECT_EQ(probe->count("BTC"), 2 * refs) << "a torn-down Let still delivers";
}

TEST(LetBorrowedConsumer, TwoRefsNeverShutTheCallersDownstream) {
  expectLetLeavesProbeUp(R"({"type":"Let",
    "bindings":{"x":{"type":"Listener","field":"px"}},
    "body":{"type":"Tee","outputs":[
      {"type":"Ref","name":"x"},{"type":"Ref","name":"x"}]}})", 2);
}

TEST(LetBorrowedConsumer, ThreeRefsNeverShutTheCallersDownstream) {
  expectLetLeavesProbeUp(R"({"type":"Let",
    "bindings":{"x":{"type":"Listener","field":"px"}},
    "body":{"type":"Tee","outputs":[
      {"type":"Ref","name":"x"},{"type":"Ref","name":"x"},
      {"type":"Ref","name":"x"}]}})", 3);
}

// One Ref was never a Tee; pinned so the two paths agree.
TEST(LetBorrowedConsumer, OneRefNeverShutsTheCallersDownstream) {
  expectLetLeavesProbeUp(R"({"type":"Let",
    "bindings":{"x":{"type":"Listener","field":"px"}},
    "body":{"type":"Ref","name":"x"}})", 1);
}

// --- The silenced sibling (the reviewer's live shape) -----------------------

// Store-write elision on, only BTC/f declared. The split builds BTC's child on
// BTC's first tick; ETH's child then throws at its AtomicAccessor (ETH/f was
// never declared and the read set is sealed), and its unwind tears down the
// Let it had already built. Before the fix that Let shut down the shared
// Worker, and BTC — whose child is healthy — went silent.
//
// The request's head Listener is on BTC, so ETH's value is handed to that head
// the way any multi-symbol upstream would (a Listener forwards a pushed value
// as its own); the split keys on the value's symbol.
constexpr const char* kSiblings = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"Chain","stages":[
    {"type":"GroupSplit","child":{"type":"Tee","outputs":[
      {"type":"Let",
       "bindings":{"x":{"type":"Listener","field":"px"}},
       "body":{"type":"Tee","outputs":[
         {"type":"Ref","name":"x"},{"type":"Ref","name":"x"}]}},
      {"type":"AtomicAccessor","field":"f"}]}},
    {"type":"Worker","fn":"last"}]}})";

struct SiblingRun {
  std::size_t btcBeforeEth{0};
  std::size_t btcAfterEth{0};
  bool        ethThrew{false};
};

SiblingRun runSiblings(bool sendEth) {
  SiblingRun r;
  AtomicStore store;
  util::Config cfg;
  cfg.storeWriteElision = true;
  Dispatcher disp(nullptr, &store, cfg);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;

  rapidjson::Document d;
  d.Parse(kSiblings);
  EXPECT_FALSE(d.HasParseError());
  auto probe = std::make_shared<Probe>();
  tree::BuiltChain chain;
  try {
    chain = tree::buildForRequest(d, deps, probe);
  } catch (const std::exception& ex) {
    ADD_FAILURE() << "did not build: " << ex.what();
    return r;
  }
  EXPECT_TRUE(store.declareRead("BTC", "f"));

  int i = 0;
  for (; i < 4; ++i) tick(disp, "BTC", i);
  EXPECT_TRUE(store.readsSealed()) << "elision not in force: ETH's child would not throw";
  r.btcBeforeEth = probe->count("BTC");

  if (sendEth) {
    StreamValue eth;
    eth.symbol      = "ETH";
    eth.value       = 100.0 + i;
    eth.eventTimeNs = kT0Ns + i * kStepNs;
    try { chain.head->onValue(eth); } catch (const std::exception&) { r.ethThrew = true; }
    ++i;
  }
  const std::size_t mark = probe->count("BTC");
  for (int j = 0; j < 4; ++j, ++i) tick(disp, "BTC", i);
  r.btcAfterEth = probe->count("BTC") - mark;

  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  EXPECT_EQ(disp.subscriptionCount(), 0u) << "teardown left a Listener subscribed";
  EXPECT_EQ(probe->count("ETH"), 0u) << "ETH's child never built, so nothing of ETH's is emitted";
  return r;
}

TEST(LetBorrowedConsumer, AFailedSiblingKeyDoesNotSilenceAHealthyOne) {
  // Control: with no ETH, BTC keeps emitting — the number the real run must match.
  const SiblingRun control = runSiblings(false);
  ASSERT_GT(control.btcBeforeEth, 0u) << "BTC's child never emitted; the shape proves nothing";
  ASSERT_GT(control.btcAfterEth, 0u);

  const SiblingRun r = runSiblings(true);
  EXPECT_TRUE(r.ethThrew) << "ETH's child did not fail; the unwind never ran";
  EXPECT_EQ(r.btcBeforeEth, control.btcBeforeEth);
  EXPECT_EQ(r.btcAfterEth, control.btcAfterEth)
      << "ETH's unwind shut down the Worker BTC's healthy child shares";
}

} // namespace
