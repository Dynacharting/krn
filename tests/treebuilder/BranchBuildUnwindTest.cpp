// ENC-1832 — a failed `Tee` or `Switch` branch build leaves nothing subscribed.
//
// Both builders build their branches in order into one shared `downstream`. A
// branch that throws after earlier branches were built used to strand those
// earlier branches: a `Listener` branch stayed registered with the Dispatcher,
// walked on every tick, delivering to nothing, and nothing could stop it.
// JsonValidator does not check `fn` names, so a client could leak one
// subscription per rejected subscribe. The fan-ins closed this hole in
// ENC-1291 and `Chain` in ENC-1829; this is the same `SubBuildUnwind`, applied
// to the two branch builders. Found by ENC-1829's adversarial review.
//
// Each refusal is paired with the same shape built successfully, so a
// subscription count of 0 cannot pass because the branch was never subscribed
// in the first place.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstddef>
#include <memory>
#include <string>

using namespace krn;

namespace {

class NullSink final : public INode {
public:
  void onValue(const StreamValue&) override {}
  void shutdown() noexcept override {}
};

struct Outcome {
  bool        threw{false};
  std::size_t subsAfterBuild{0};
};

// Build `json` against a fresh Dispatcher and report whether it threw and how
// many subscriptions it left behind. A successful build is torn down by the
// test, not here, so its count is what the build itself subscribed.
Outcome build(const char* json, Dispatcher& disp, AtomicStore& store,
              tree::BuiltChain* keep) {
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  Outcome o;
  const std::size_t before = disp.subscriptionCount();
  try {
    auto chain = tree::buildForRequest(d, deps, std::make_shared<NullSink>());
    if (keep) *keep = std::move(chain);
  } catch (const std::exception&) {
    o.threw = true;
  }
  o.subsAfterBuild = disp.subscriptionCount() - before;
  return o;
}

void teardown(tree::BuiltChain& c) {
  for (auto& n : c.keepAlive) if (n) n->shutdown();
  if (c.head) c.head->shutdown();
}

// The refused shape and its control differ only in the failing branch's `fn`.
void expectNoLeak(const char* bad, const char* good, std::size_t goodSubs) {
  {
    AtomicStore store;
    Dispatcher  disp(nullptr, &store);
    tree::BuiltChain c;
    const auto o = build(good, disp, store, &c);
    ASSERT_FALSE(o.threw) << "control did not build: " << good;
    EXPECT_EQ(o.subsAfterBuild, goodSubs)
        << "control: the branches did not subscribe, so a 0 below proves nothing";
    teardown(c);
    EXPECT_EQ(disp.subscriptionCount(), 0u) << "control teardown";
  }
  {
    AtomicStore store;
    Dispatcher  disp(nullptr, &store);
    const auto o = build(bad, disp, store, nullptr);
    ASSERT_TRUE(o.threw) << "the bad branch did not throw: " << bad;
    EXPECT_EQ(o.subsAfterBuild, 0u)
        << "a branch built before the throw stayed subscribed";
  }
}

// --- Tee ------------------------------------------------------------------

TEST(BranchBuildUnwind, AFailedTeeOutputLeavesNoSubscription) {
  expectNoLeak(
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Tee","outputs":[
          {"type":"Listener","field":"qty"},
          {"type":"Worker","fn":"no_such_fn"}]}})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Tee","outputs":[
          {"type":"Listener","field":"qty"},
          {"type":"Worker","fn":"last"}]}})",
    2u);   // head px Listener + the qty branch
}

// Several earlier branches, one of them a Chain whose own shutdown must run.
TEST(BranchBuildUnwind, AFailedLaterTeeOutputUnwindsEveryEarlierOne) {
  expectNoLeak(
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Tee","outputs":[
          {"type":"Listener","field":"qty"},
          {"type":"Chain","stages":[
            {"type":"Listener","field":"px"},
            {"type":"Worker","fn":"last"}]},
          {"type":"Worker","fn":"no_such_fn"}]}})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Tee","outputs":[
          {"type":"Listener","field":"qty"},
          {"type":"Chain","stages":[
            {"type":"Listener","field":"px"},
            {"type":"Worker","fn":"last"}]},
          {"type":"Worker","fn":"last"}]}})",
    3u);
}

// --- Switch ---------------------------------------------------------------

// The ticket's shape: the cases build, then the default throws.
TEST(BranchBuildUnwind, AFailedSwitchDefaultLeavesNoSubscription) {
  expectNoLeak(
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Switch","select":0,
          "cases":[{"type":"Listener","field":"qty"}],
          "default":{"type":"Worker","fn":"no_such_fn"}}})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Switch","select":0,
          "cases":[{"type":"Listener","field":"qty"}],
          "default":{"type":"Worker","fn":"last"}}})",
    2u);
}

// A later case throws after an earlier case was built.
TEST(BranchBuildUnwind, AFailedSwitchCaseLeavesNoSubscription) {
  expectNoLeak(
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Switch","select":0,
          "cases":[{"type":"Listener","field":"qty"},
                   {"type":"Worker","fn":"no_such_fn"}]}})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Switch","select":0,
          "cases":[{"type":"Listener","field":"qty"},
                   {"type":"Worker","fn":"last"}]}})",
    2u);
}

// --- A lazily built GroupSplit child ---------------------------------------

// A GroupSplit builds its child per key, at tick time, so a half-built Tee
// there leaked one subscription per tick rather than per subscribe. Since
// ENC-1863 a child that cannot build refuses the split at build (the probe
// re-throws it), so that per-tick path is no longer reachable from this shape:
// the refusal leaves nothing subscribed on the request's Dispatcher — the
// probe's own half-built Tee was on the probe's sandbox Dispatcher. The control
// builds the same split with a good child: only the head Listener subscribes
// at build, the child being built per key.
TEST(BranchBuildUnwind, AFailedTeeInAGroupSplitChildIsRefusedAndLeavesNoSubscription) {
  expectNoLeak(
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"GroupSplit","child":{"type":"Tee","outputs":[
          {"type":"Listener","field":"qty"},
          {"type":"Worker","fn":"no_such_fn"}]}}})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"GroupSplit","child":{"type":"Tee","outputs":[
          {"type":"Listener","field":"qty"},
          {"type":"Worker","fn":"last"}]}}})",
    1u);
}

// The per-key path itself is still reachable by a child that builds in the
// probe and fails only per key: with `storeWriteElision` on, the store's read
// set is sealed by the first tick, and the per-key `AtomicAccessor` is built
// after it (the probe declares its read on its own sandbox store). The Tee's
// qty Listener is built before the accessor throws, so this is the old
// per-tick leak shape. (That the child is not refused at build is a separate
// gap — see ENC-1863's follow-up; this test pins only the unwind.)
TEST(BranchBuildUnwind, AFailedPerKeyGroupSplitChildBuildLeavesNoSubscriptionPerTick) {
  constexpr const char* kBad = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"GroupSplit","child":{"type":"Tee","outputs":[
      {"type":"Listener","field":"qty"},
      {"type":"AtomicAccessor","field":"px"}]}}})";
  util::Config cfg;
  cfg.storeWriteElision = true;
  AtomicStore store;
  Dispatcher  disp(nullptr, &store, cfg);
  tree::BuiltChain c;
  const auto o = build(kBad, disp, store, &c);
  ASSERT_FALSE(o.threw) << "the probe builds this child; only the per-key build fails";
  ASSERT_EQ(o.subsAfterBuild, 1u) << "the head px Listener";

  // A failed key is retried on its next value, so every tick is a fresh build.
  int failedBuilds = 0;
  for (int i = 0; i < 3; ++i) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px",  100.0 + i, payload->GetAllocator());
    payload->AddMember("qty", -1.0 - i,  payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = 1'000'000'000LL * (i + 1);
    try { disp.onTick(ev); } catch (const std::exception&) { ++failedBuilds; }
  }
  EXPECT_EQ(failedBuilds, 3) << "control: the per-key build must actually fail";
  EXPECT_EQ(disp.subscriptionCount(), 1u)
      << "each failed lazy child build left its qty Listener subscribed";
  teardown(c);
  EXPECT_EQ(disp.subscriptionCount(), 0u);
}

} // namespace
