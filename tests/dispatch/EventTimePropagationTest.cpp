// ENC-1760 — event time on StreamValue, from ingress through every node.
//
// Design: workspace specs/2026-12-01-chart-fill/SPEC.md D-f ("every window keys
// off the data; no wall clock, ever").
//
// What is pinned here:
//
//   1. INGRESS STAMPS IT. A record fed through `Dispatcher::onRecord` with a
//      known `eventTimeNs`, and an `Event` with one through `onTick`, produce
//      raw Listener values, Dispatcher-derived builtins (`mean`) and
//      computer-notified values that all carry exactly that time. Ingress that
//      supplies none (the two-argument `onRecord`, a `notifyListeners` from
//      outside an ingest) carries 0.
//   2. EVERY NODE CARRIES IT. Real request DAGs, built by
//      `tree::buildForRequest` exactly as a WS subscribe builds them, are fed
//      records with distinct, non-round timestamps; each terminal value's
//      event time is checked against the tick that produced it — tick by tick,
//      not "some nonzero number". Covered: Listener (strand path and the bare
//      pool path), Worker, Expr, Field, Filter, Switch, Tee, GroupSplit,
//      Aggregate, Pack, AtomicAccessor, TumblingWindow and VectorReducer.
//   3. THE CHECK CAN FAIL. The same harness, fed through the two-argument
//      `onRecord` (no time), sees 0 everywhere — so a green run is not a
//      harness that reads `eventTimeNs` from somewhere it could not miss.
//
// NO PROCESS-GLOBAL REGISTRY IS WRITTEN BY THIS FILE (ENC-1102): it uses the
// builtins test_bootstrap.cpp registers and `addComputer` on its own
// Dispatcher.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/FieldSource.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/engine/SymbolTable.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Listener.hpp"
#include "krn/nodes/TumblingWindow.hpp"
#include "krn/nodes/VectorReducer.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace krn;

namespace enc1760 {

constexpr char        kSym[]  = "EVT";
constexpr std::size_t kTicks  = 40;

// Distinct, deliberately NOT ms-aligned and nowhere near "now": a value that
// came from any clock could not land on these.
std::int64_t timeOf(std::size_t n) {
  return 1'600'000'000'123'456'789LL + static_cast<std::int64_t>(n) * 1'000'003LL;
}

// One tick: ask = n + 0.5, bid = n, so a delivered value names its tick.
class TickFields final : public engine::FieldSource {
public:
  explicit TickFields(std::size_t n) : n_(static_cast<double>(n)) {}
  bool isObject() const noexcept override { return true; }
  std::size_t fieldCountHint() const noexcept override { return 2; }
  bool has(const std::string& name) const override {
    return name == "ask" || name == "bid";
  }
  bool tryGetNumber(const std::string& name, double& out) const override {
    if (name == "ask") { out = n_ + 0.5; return true; }
    if (name == "bid") { out = n_;       return true; }
    return false;
  }
  bool tryGetUint64(const std::string&, std::uint64_t&) const override { return false; }
  void forEachNumber(engine::NumericFieldSink& sink) const override {
    sink.field("ask", n_ + 0.5);
    sink.field("bid", n_);
  }
private:
  double n_;
};

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx);
    got.push_back(sv);
  }
  void shutdown() noexcept override {}
  std::vector<StreamValue> values() {
    std::lock_guard<std::mutex> lk(mx);
    return got;
  }
  std::mutex               mx;
  std::vector<StreamValue> got;
};

// A computer that derives a value on every tick and notifies it two ways:
// synchronously through the three-argument `notifyListeners` (must be dated
// automatically), and through the four-argument overload from
// `ComputeContext::eventTimeNs` (the explicit route).
class DerivingComputer final : public engine::IEventComputer {
public:
  std::string_view eventType() const noexcept override { return "tick"; }
  void compute(const std::string& symbol, const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override {
    double bid = 0.0;
    if (!fields.tryGetNumber("bid", bid) || !ctx.dispatcher) return;
    ctx.dispatcher->notifyListeners(symbol, "derived.sync", bid * 2.0);
    ctx.dispatcher->notifyListeners(symbol, "derived.ctx", bid * 3.0,
                                    ctx.eventTimeNs);
  }
};

struct Rig {
  explicit Rig(unsigned threads = 4) : pool(threads), disp(&pool, &store, cfg()) {
    symbols.intern("PAD");
    id = symbols.intern(kSym);
    disp.setSymbolTable(&symbols);
  }
  static util::Config cfg() { util::Config c; return c; }

  std::shared_ptr<Sink> subscribe(const char* json) {
    rapidjson::Document d;
    d.Parse(json);
    EXPECT_FALSE(d.HasParseError()) << json;
    tree::Deps deps;                      // one Deps (and so one strand) per request
    deps.store = &store;
    deps.pool = &pool;
    deps.dispatcher = &disp;
    auto sink = std::make_shared<Sink>();
    chains.push_back(tree::buildForRequest(d, deps, sink));
    return sink;
  }

  void feed(bool withTime) {
    for (std::size_t n = 0; n < kTicks; ++n) {
      const TickFields f(n);
      if (withTime) disp.onRecord(id, Dispatcher::recordEventType(), f, timeOf(n));
      else          disp.onRecord(id, f);
    }
    pool.drain();
  }

  ~Rig() {
    for (auto& c : chains) if (c.head) c.head->shutdown();
    pool.drain();
  }

  rt::ThreadPool                 pool;
  AtomicStore                    store;
  data::SymbolTable              symbols;
  data::SymbolId                 id = 0;
  Dispatcher                     disp;
  std::vector<tree::BuiltChain>  chains;
};

// Each request names the tick index sequence its terminal must see: one entry
// per delivered value, in order, giving the tick whose event time it carries.
struct Case {
  const char*              name;
  const char*              request;
  std::vector<std::size_t> (*expected)();
};

std::vector<std::size_t> oncePerTick() {
  std::vector<std::size_t> v;
  for (std::size_t n = 0; n < kTicks; ++n) v.push_back(n);
  return v;
}
std::vector<std::size_t> twicePerTick() {
  std::vector<std::size_t> v;
  for (std::size_t n = 0; n < kTicks; ++n) { v.push_back(n); v.push_back(n); }
  return v;
}
// Pack(ask,bid), OnUpdate: tick 0 completes on its bid (one emit); every later
// tick emits on its ask and again on its bid. Each is dated by the arriving
// field's tick — including the ask-completed record that still holds the
// PREVIOUS tick's bid.
std::vector<std::size_t> packSequence() {
  std::vector<std::size_t> v{0};
  for (std::size_t n = 1; n < kTicks; ++n) { v.push_back(n); v.push_back(n); }
  return v;
}

const std::vector<Case>& cases() {
  static const std::vector<Case> c = {
    {"Listener raw",
     R"({"streamKey":"EVT","field":"bid"})", oncePerTick},
    // Flat builtin namespace (ENC-1008 off): `mean` is recomputed for each
    // subscribed source field — ask and bid — so twice per tick.
    {"Dispatcher builtin (mean)",
     R"({"streamKey":"EVT","field":"mean"})", twicePerTick},
    {"computer notify, synchronous",
     R"({"streamKey":"EVT","field":"derived.sync"})", oncePerTick},
    {"computer notify, ctx.eventTimeNs",
     R"({"streamKey":"EVT","field":"derived.ctx"})", oncePerTick},
    {"Worker",
     R"({"streamKey":"EVT","field":"bid","pipeline":[{"type":"Worker","fn":"last"}]})",
     oncePerTick},
    {"Expr",
     R"({"streamKey":"EVT","field":"bid","pipeline":[
         {"type":"Expr","expr":{"op":"mul","args":[{"ref":"value"},10]}}]})",
     oncePerTick},
    {"Filter",
     R"({"streamKey":"EVT","field":"bid","pipeline":[
         {"type":"Filter","when":{"op":"gt","args":[1,0]}}]})", oncePerTick},
    {"Switch",
     R"({"streamKey":"EVT","field":"bid","pipeline":[
         {"type":"Switch","select":{"ref":"value"},
          "cases":[{"type":"Worker","fn":"last"}],
          "default":{"type":"Worker","fn":"last"}}]})", oncePerTick},
    {"Tee",
     R"({"streamKey":"EVT","field":"bid","pipeline":[
         {"type":"Tee","outputs":[{"type":"Worker","fn":"last"}]}]})", oncePerTick},
    {"GroupSplit",
     R"({"streamKey":"EVT","field":"bid","pipeline":[
         {"type":"GroupSplit","child":{"type":"Worker","fn":"last"}}]})", oncePerTick},
    {"Aggregate",
     R"({"streamKey":"EVT","field":"bid","node":{"type":"Aggregate","arity":2,"inputs":[
         {"type":"Listener","streamKey":"EVT","field":"ask"},
         {"type":"Listener","streamKey":"EVT","field":"bid"}]}})", twicePerTick},
    {"AtomicAccessor (clocked by a Listener)",
     R"({"streamKey":"EVT","field":"bid","node":{"type":"Aggregate","arity":2,"inputs":[
         {"type":"AtomicAccessor","streamKey":"EVT","field":"ask"},
         {"type":"AtomicAccessor","streamKey":"EVT","field":"mean"}]}})", twicePerTick},
    {"Pack + Field",
     R"({"streamKey":"EVT","field":"bid","node":{"type":"Pack","fields":{
         "ask":{"type":"Listener","streamKey":"EVT","field":"ask"},
         "bid":{"type":"Listener","streamKey":"EVT","field":"bid"}}},
         "pipeline":[{"type":"Field","name":"bid"}]})", packSequence},
  };
  return c;
}

void expectTimes(const char* name, const std::vector<StreamValue>& got,
                 const std::vector<std::size_t>& ticks, bool withTime) {
  ASSERT_EQ(got.size(), ticks.size()) << name;
  for (std::size_t i = 0; i < got.size(); ++i) {
    const std::int64_t want = withTime ? timeOf(ticks[i]) : 0;
    EXPECT_EQ(got[i].eventTimeNs, want)
        << name << ": value " << i << " should carry tick " << ticks[i]
        << "'s event time";
  }
}

} // namespace enc1760

using namespace enc1760;

// (1) + (2): every derived value, through every node, carries its tick's time.
TEST(EventTimePropagationTest, EveryDerivedValueCarriesItsTicksEventTime) {
  Rig rig;
  rig.disp.addComputer(std::make_unique<DerivingComputer>());
  std::vector<std::shared_ptr<Sink>> sinks;
  for (const auto& c : cases()) sinks.push_back(rig.subscribe(c.request));
  rig.feed(/*withTime=*/true);
  for (std::size_t i = 0; i < cases().size(); ++i)
    expectTimes(cases()[i].name, sinks[i]->values(), cases()[i].expected(), true);

  // The values themselves still name their ticks — the times above are not a
  // coincidence of order. Raw bid IS the tick index.
  const auto raw = sinks[0]->values();
  for (std::size_t n = 0; n < raw.size(); ++n)
    EXPECT_DOUBLE_EQ(std::get<double>(raw[n].value), static_cast<double>(n));
}

// (3): the negative control. Same DAGs, records with no time: 0 everywhere.
TEST(EventTimePropagationTest, RecordsWithoutATimeCarryZeroEverywhere) {
  Rig rig;
  rig.disp.addComputer(std::make_unique<DerivingComputer>());
  std::vector<std::shared_ptr<Sink>> sinks;
  for (const auto& c : cases()) sinks.push_back(rig.subscribe(c.request));
  rig.feed(/*withTime=*/false);
  for (std::size_t i = 0; i < cases().size(); ++i)
    expectTimes(cases()[i].name, sinks[i]->values(), cases()[i].expected(), false);
}

// The JSON ingress stamps `Event::eventTimeNs` the same way.
TEST(EventTimePropagationTest, OnTickStampsTheEventsTime) {
  Rig rig;
  auto sink = rig.subscribe(R"({"streamKey":"EVT","field":"bid",
      "pipeline":[{"type":"Worker","fn":"last"}]})");
  auto mean = rig.subscribe(R"({"streamKey":"EVT","field":"mean"})");
  for (std::size_t n = 0; n < 5; ++n) {
    auto doc = std::make_shared<rapidjson::Document>();
    doc->SetObject();
    doc->AddMember("bid", static_cast<double>(n), doc->GetAllocator());
    rig.disp.onTick(Event{kSym, doc, "tick", timeOf(n)});
  }
  rig.pool.drain();
  expectTimes("onTick Worker", sink->values(), {0, 1, 2, 3, 4}, true);
  expectTimes("onTick mean", mean->values(), {0, 1, 2, 3, 4}, true);
}

// A notify from outside any ingest has no event to be dated by.
TEST(EventTimePropagationTest, NotifyOutsideAnIngestCarriesNoTime) {
  Rig rig;
  auto sink = rig.subscribe(R"({"streamKey":"EVT","field":"x"})");
  rig.disp.notifyListeners(kSym, "x", 1.0);
  rig.disp.notifyListeners(kSym, "x", 2.0, timeOf(7));
  rig.pool.drain();
  const auto got = sink->values();
  ASSERT_EQ(got.size(), 2u);
  EXPECT_EQ(got[0].eventTimeNs, 0);
  EXPECT_EQ(got[1].eventTimeNs, timeOf(7));
}

// A computer notifying a DIFFERENT Dispatcher from inside this one's ingest
// does not lend it this tick's time.
TEST(EventTimePropagationTest, IngestTimeDoesNotLeakToAnotherDispatcher) {
  Rig other;
  auto sink = other.subscribe(R"({"streamKey":"EVT","field":"y"})");

  class CrossNotifier final : public engine::IEventComputer {
  public:
    explicit CrossNotifier(Dispatcher* d) : d_(d) {}
    std::string_view eventType() const noexcept override { return "tick"; }
    void compute(const std::string& s, const engine::FieldSource&,
                 engine::ComputeContext&) override {
      d_->notifyListeners(s, "y", 1.0);
    }
  private:
    Dispatcher* d_;
  };

  Rig rig;
  rig.disp.addComputer(std::make_unique<CrossNotifier>(&other.disp));
  rig.disp.onRecord(rig.id, Dispatcher::recordEventType(), TickFields(0), timeOf(3));
  rig.pool.drain();
  other.pool.drain();
  const auto got = sink->values();
  ASSERT_EQ(got.size(), 1u);
  EXPECT_EQ(got[0].eventTimeNs, 0);
}

// The Listener's bare-pool path (no strand — `tree::buildNode`, the
// pre-ENC-1005 route) forwards the whole value. It used to rebuild a
// two-field StreamValue and would have dropped the time.
TEST(EventTimePropagationTest, ListenerPoolPathKeepsTheTime) {
  Rig rig;
  auto sink = std::make_shared<Sink>();
  auto made = nodes::Listener::Create(kSym, "bid", sink, &rig.pool, &rig.disp,
                                      /*strand=*/nullptr);
  ASSERT_TRUE(made.has_value());
  auto listener = made.value();
  ASSERT_FALSE(listener->deliversOnOwnExecutor());
  rig.disp.onRecord(rig.id, Dispatcher::recordEventType(), TickFields(4), timeOf(4));
  rig.pool.drain();
  const auto got = sink->values();
  ASSERT_EQ(got.size(), 1u);
  EXPECT_EQ(got[0].eventTimeNs, timeOf(4));
  listener->shutdown();
}

// TumblingWindow -> VectorReducer: a window is as late as its latest event
// (max, not arrival order), and the reducer carries it on. The window still
// CLOSES on the wall clock today — ENC-1761 moves that onto event time — so
// which wall-clock window each value lands in is not controlled here. The
// values 1, 2 and 4 make every window's sum name exactly which values it
// holds, and each emitted window must carry the latest time among THOSE.
TEST(EventTimePropagationTest, WindowCarriesItsLatestEventTime) {
  rt::ThreadPool pool(1);
  auto sink = std::make_shared<Sink>();
  auto reducer = std::make_shared<VectorReducer>(
      FunctionMap::instance().getFunction("sum"), sink);
  auto window = std::make_shared<TumblingWindow>(std::chrono::milliseconds(20),
                                                 reducer, &pool);
  window->start();
  // Out of order on purpose: the middle value is the latest.
  const std::vector<std::pair<double, std::int64_t>> in = {
      {1.0, timeOf(1)}, {2.0, timeOf(9)}, {4.0, timeOf(2)}};
  for (const auto& [v, t] : in) window->onValue(StreamValue{kSym, v, 0, t});

  auto total = [&] {
    double s = 0.0;
    for (const auto& sv : sink->values()) s += std::get<double>(sv.value);
    return s;
  };
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (total() < 7.0 && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  window->shutdown();
  pool.drain();

  const auto got = sink->values();
  ASSERT_DOUBLE_EQ(total(), 7.0) << "every buffered value must be flushed";
  for (const auto& sv : got) {
    const auto bits = static_cast<int>(std::get<double>(sv.value));
    std::int64_t want = 0;
    for (const auto& [v, t] : in)
      if (bits & static_cast<int>(v)) want = std::max(want, t);
    EXPECT_EQ(sv.eventTimeNs, want) << "window with sum " << bits;
  }
}
