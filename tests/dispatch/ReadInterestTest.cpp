// ENC-1900 — read interest: the generation and the per-key is-read check a
// computer uses to compute only the outputs something reads.
//
// Design: specs/2026-12-01-chart-fill/SPEC.md D-y. Follows ENC-1896
// (krn-common), whose MarketTickComputer rebuilt its read set on every trade
// because the engine had no change signal for Listeners or pull reads.
//
// A stored key is read in exactly three ways: a Listener on it (push), a
// declared pull read (`AtomicStore::declareRead`), a live lookback
// (`AtomicStore::declareLookback`). These tests assert:
//
//   1. `ComputeContext::readInterestGeneration` moves on each of the five
//      events (register, unregister, declareRead, declareLookback,
//      withdrawLookback), and on nothing else: not on a tick, a store write,
//      a repeated declareRead, an unregister or withdraw that finds nothing;
//   2. `ComputeContext::isRead` agrees with each of the three sources, per
//      key and per stream, sealed read set and unsealed alike, and goes false
//      again when the last Listener or lookback is withdrawn;
//   3. a real tree (Listener, AtomicAccessor, BucketTime over a pull child)
//      makes exactly the keys it reads read, and moves the generation at
//      build and teardown only — and a computer that reads the generation
//      during its ticks sees it still;
//   4. without a dispatcher or a store, each half is absent, not a crash.
//
// NO PROCESS-GLOBAL REGISTRY IS WRITTEN BY THIS FILE (ENC-1102): its computer
// is added to its own Dispatcher with `addComputer`.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/FieldSource.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/util/Config.hpp"
#include "../support/ScopedComputerRegistrations.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

using namespace krn;

namespace {

struct NullNode : INode {
  void onValue(const StreamValue&) override {}
  void shutdown() noexcept override {}
};

engine::ComputeContext ctxOf(AtomicStore* store, Dispatcher* disp) {
  engine::ComputeContext c;
  c.store      = store;
  c.dispatcher = disp;
  return c;
}

void tick(Dispatcher& d, const std::string& sym, double px, std::int64_t ns,
          const char* type = "trade") {
  auto payload = std::make_shared<rapidjson::Document>();
  payload->SetObject();
  payload->AddMember("px", rapidjson::Value(px), payload->GetAllocator());
  Event ev;
  ev.type        = type;
  ev.symbol      = sym;
  ev.payload     = payload;
  ev.eventTimeNs = ns;
  d.onTick(ev);
}

// Writes `out` through the timed contract and records what it saw of the
// read interest on every compute.
class ProbeComputer : public engine::IEventComputer {
public:
  std::string_view eventType() const override { return "trade"; }
  void compute(const std::string& symbol, const engine::FieldSource&,
               engine::ComputeContext& ctx) override {
    gens.push_back(ctx.readInterestGeneration());
    outRead.push_back(ctx.isRead(symbol, "out"));
    ctx.setAt(symbol, "out", 1.0);
  }
  std::vector<std::uint64_t> gens;
  std::vector<bool>          outRead;
};

} // namespace

// 1. Each of the five events moves the generation; nothing else does.
TEST(ReadInterest, GenerationMovesOnEachOfTheFiveEventsAndNotOnATick) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  const auto ctx = ctxOf(&store, &disp);
  auto node = std::make_shared<NullNode>();

  std::uint64_t g = ctx.readInterestGeneration();
  auto moved = [&] {
    const std::uint64_t now = ctx.readInterestGeneration();
    const bool m = now != g;
    g = now;
    return m;
  };

  disp.registerListener("S", "px", node);
  EXPECT_TRUE(moved()) << "registerListener";
  disp.unregisterListener("S", "px", node);
  EXPECT_TRUE(moved()) << "unregisterListener";
  ASSERT_TRUE(store.declareRead("S", "bid"));
  EXPECT_TRUE(moved()) << "declareRead";
  store.declareLookback("S", "ask", 1'000);
  EXPECT_TRUE(moved()) << "declareLookback";
  store.withdrawLookback("S", "ask", 1'000);
  EXPECT_TRUE(moved()) << "withdrawLookback";

  // Nothing that leaves the read interest as it was moves it.
  disp.unregisterListener("S", "px", node);        // not registered
  EXPECT_FALSE(moved()) << "unregister of nothing";
  store.withdrawLookback("S", "ask", 1'000);        // never declared now
  EXPECT_FALSE(moved()) << "withdraw of nothing";
  ASSERT_TRUE(store.declareRead("S", "bid"));       // already declared
  EXPECT_FALSE(moved()) << "repeated declareRead";

  // Ticks and writes, with a Listener, a read and a lookback live.
  disp.registerListener("S", "px", node);
  store.declareLookback("S", "ask", 1'000);
  ASSERT_TRUE(moved());
  for (int i = 1; i <= 50; ++i) tick(disp, "S", 100.0 + i, i * 1'000'000);
  store.set("S", "x", 1.0);
  store.setAt("S", "ask", 2.0, 5);
  EXPECT_FALSE(moved()) << "ticks and store writes";

  // A refused declareRead (sealed, new key) changes nothing either.
  store.sealReads();
  EXPECT_FALSE(store.declareRead("S", "new"));
  EXPECT_FALSE(moved()) << "refused declareRead";
  disp.unregisterListener("S", "px", node);
  store.withdrawLookback("S", "ask", 1'000);
}

// 2. isRead agrees with each source, per key and per stream.
TEST(ReadInterest, IsReadAgreesWithListenersReadsAndLookbacks) {
  for (const bool sealed : {false, true}) {
    SCOPED_TRACE(sealed ? "sealed read set" : "unsealed read set");
    AtomicStore store;
    Dispatcher disp(nullptr, &store);
    const auto ctx = ctxOf(&store, &disp);
    auto a = std::make_shared<NullNode>();
    auto b = std::make_shared<NullNode>();

    disp.registerListener("S", "pushed", a);
    disp.registerListener("S", "pushed", b);
    ASSERT_TRUE(store.declareRead("S", "pulled"));
    auto floor = std::make_shared<AsOfFloor>();
    store.declareLookback("S", "clocked", 0, floor);
    store.declareLookback("S", "clocked", 5'000);
    if (sealed) store.sealReads();

    for (const char* f : {"pushed", "pulled", "clocked"}) {
      EXPECT_TRUE(ctx.isRead("S", f)) << f;
      EXPECT_FALSE(ctx.isRead("T", f)) << f << " on another stream";
    }
    EXPECT_FALSE(ctx.isRead("S", "unread"));
    // Each source alone, as its own half says.
    EXPECT_TRUE(disp.hasListener("S", "pushed"));
    EXPECT_FALSE(store.isKeyRead("S", "pushed"));
    EXPECT_TRUE(store.isKeyRead("S", "pulled"));
    EXPECT_FALSE(disp.hasListener("S", "pulled"));
    EXPECT_TRUE(store.isKeyRead("S", "clocked"));
    EXPECT_FALSE(disp.hasListener("S", "clocked"));

    // Read until the LAST Listener / lookback goes.
    disp.unregisterListener("S", "pushed", a);
    EXPECT_TRUE(ctx.isRead("S", "pushed"));
    disp.unregisterListener("S", "pushed", b);
    EXPECT_FALSE(ctx.isRead("S", "pushed"));
    store.withdrawLookback("S", "clocked", 5'000);
    EXPECT_TRUE(ctx.isRead("S", "clocked"));
    store.withdrawLookback("S", "clocked", 0, floor);
    EXPECT_FALSE(ctx.isRead("S", "clocked"));
    // A pull read is never undeclared (ENC-1627: the set only grows).
    EXPECT_TRUE(ctx.isRead("S", "pulled"));
  }
}

// 3. A real tree: build makes its keys read and moves the generation; ticks
// do not; teardown removes the push and the clock's lookback.
TEST(ReadInterest, RealTreeMakesExactlyItsKeysReadAndTicksDoNotMoveTheGeneration) {
  testsupport::ScopedComputerRegistrations scope;   // no stray non-as-of factory
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  auto probe = std::make_unique<ProbeComputer>();
  ProbeComputer* p = probe.get();
  disp.addComputer(std::move(probe), /*asOfWrites=*/true);
  const auto ctx = ctxOf(&store, &disp);

  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  auto sink = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{1});
  std::vector<tree::BuiltChain> chains;
  auto build = [&](const std::string& json) {
    rapidjson::Document d;
    d.Parse(json.c_str());
    ASSERT_FALSE(d.HasParseError()) << json;
    chains.push_back(tree::buildForRequest(d, deps, sink));
  };

  const std::uint64_t g0 = ctx.readInterestGeneration();
  EXPECT_FALSE(ctx.isRead("S", "px"));
  EXPECT_FALSE(ctx.isRead("S", "out"));
  // A bucketing clock on px over a pull read of the computer's `out`.
  build(R"({"key":1,"streamKey":"S","field":"px","node":{"type":"BucketTime","ms":60000,)"
        R"("latenessMs":0,"child":{"type":"AtomicAccessor","streamKey":"S","field":"out"}}})");
  const std::uint64_t g1 = ctx.readInterestGeneration();
  EXPECT_NE(g1, g0) << "the build registered and declared";
  EXPECT_TRUE(ctx.isRead("S", "px"))  << "the clock's Listener";
  EXPECT_TRUE(ctx.isRead("S", "out")) << "the accessor's pull read";
  EXPECT_TRUE(disp.hasListener("S", "px"));
  EXPECT_TRUE(store.isKeyRead("S", "out"));
  EXPECT_GE(store.lookbackNs("S", "out"), 0) << "the clock declared a lookback";
  EXPECT_FALSE(ctx.isRead("S", "unread"));
  EXPECT_FALSE(ctx.isRead("T", "out"));

  for (int i = 1; i <= 200; ++i) tick(disp, "S", 100.0 + i, std::int64_t{i} * 1'000'000'000);
  EXPECT_EQ(ctx.readInterestGeneration(), g1) << "200 ticks moved it";
  ASSERT_EQ(p->gens.size(), 200u);
  for (std::size_t i = 0; i < p->gens.size(); ++i) {
    EXPECT_EQ(p->gens[i], g1) << "compute " << i;
    EXPECT_TRUE(p->outRead[i]) << "compute " << i;
  }

  for (auto& c : chains) {
    for (auto& n : c.keepAlive) if (n) n->shutdown();
    if (c.head) c.head->shutdown();
  }
  EXPECT_NE(ctx.readInterestGeneration(), g1) << "teardown unregistered and withdrew";
  EXPECT_FALSE(disp.hasListener("S", "px"));
  EXPECT_LT(store.lookbackNs("S", "out"), 0);
  EXPECT_TRUE(ctx.isRead("S", "out")) << "the pull read stays declared (ENC-1627)";
  EXPECT_FALSE(ctx.isRead("S", "px"));
}

// 4. Each half is absent without its owner.
TEST(ReadInterest, ContextWithoutDispatcherOrStore) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  auto node = std::make_shared<NullNode>();
  disp.registerListener("S", "pushed", node);
  ASSERT_TRUE(store.declareRead("S", "pulled"));

  const auto storeOnly = ctxOf(&store, nullptr);
  EXPECT_TRUE(storeOnly.isRead("S", "pulled"));
  EXPECT_FALSE(storeOnly.isRead("S", "pushed"));
  EXPECT_EQ(storeOnly.readInterestGeneration(), store.readInterestGeneration());

  const auto dispOnly = ctxOf(nullptr, &disp);
  EXPECT_TRUE(dispOnly.isRead("S", "pushed"));
  EXPECT_FALSE(dispOnly.isRead("S", "pulled"));
  EXPECT_EQ(dispOnly.readInterestGeneration(), disp.listenerGeneration());

  const engine::ComputeContext none;
  EXPECT_FALSE(none.isRead("S", "pushed"));
  EXPECT_EQ(none.readInterestGeneration(), 0u);
  disp.unregisterListener("S", "pushed", node);
}
