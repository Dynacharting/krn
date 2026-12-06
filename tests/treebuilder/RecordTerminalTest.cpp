// ENC-1700 — a Record-valued terminal BUILDS AND EMITS.
// SPEC specs/2026-11-30-manifest-view-plan/SPEC.md D2, D11.
//
// ─────────────────────────────────────────────────────────────────────────────
// WHAT CHANGED. ENC-1293 (SPEC specs/2026-09-20-krn-join-correctness D7) made a
// Record-valued terminal a build-time error, because embassy's inbound path was
// scalar-only and dropped a JSON object in silence. This file used to prove
// that rejection. ENC-1700 removed it, and this file now proves the opposite:
// a request whose terminal receives a `krn::Record` builds, and the Record
// reaches the terminal intact.
//
// WHY. D11: krn is consumer-agnostic. It does not care who asks and expects
// nothing; it computes what is requested. Whether a consumer can draw a record
// is the consumer's concern, so krn carries no guard for it. D2: a bar is a krn
// product, and a `Pack` record IS the bar, so it has to get out of krn.
//
// NOT JUST OHLC. The bar is the worked example, not the feature. The feature is
// "any FLAT `Pack` may terminate a request": a joined quote, a record behind a
// pass-through `Filter`, a record per bucket. The generic shapes come first
// below, then the bucketed bar.
//
// BUT FLAT ONLY (ENC-1470, Nick's ruling Q84/R11 on ENC-1386): a nested
// Record, an array inside a Record, an array-valued terminal, and a Field
// projecting a nested Record are refused at build. Section 1b pins each
// refusal beside a flat control that still builds.
//
// ─────────────────────────────────────────────────────────────────────────────
// BOTH DIRECTIONS ARE STILL ASSERTED, because a test that can only pass gates
// nothing (ENC-1289):
//
//   EMIT     — each Record-terminated shape builds AND the terminal receives the
//              exact Record, field names and order included. Build success alone
//              is not accepted as proof.
//   CONTROL  — the scalar reductions (`Pack -> Field`, `Pack -> Expr`) still
//              deliver a scalar and no Record, so "the terminal saw a Record" is
//              a property of the request, not of the harness.
//   NEUTRAL  — all 272 checked-in corpus requests still build.
//
// The wire half (the Record serialised as a JSON object on the `update` frame,
// with `bucketStartMs`) is `ClientSessionTest.SubscribeEmitsRecordValuedTerminalOnTheWire`.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/rt/ThreadPool.hpp"

#include "../support/CorpusPath.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <rapidjson/istreamwrapper.h>

#include <chrono>
#include <cstdint>
#include <fstream>
#include <initializer_list>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace {

using namespace krn;

// One emitted value, as the terminal saw it.
struct Seen {
  std::string  symbol;
  ArgType      value;
  std::int64_t bucketStartMs{0};
};

// ─── Recording terminal ──────────────────────────────────────────────────────
// Records the whole StreamValue — value, symbol and bucket stamp — so "it
// emitted something" can never be mistaken for "it emitted the right record".
class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    seen_.push_back(Seen{sv.symbol, sv.value, sv.bucketStartMs});
  }
  void shutdown() noexcept override {}

  std::vector<Seen> seen() const { std::lock_guard<std::mutex> lk(mx_); return seen_; }

  std::vector<Record> records() const {
    std::lock_guard<std::mutex> lk(mx_);
    std::vector<Record> out;
    for (const auto& s : seen_)
      if (const Record* r = std::get_if<Record>(&s.value)) out.push_back(*r);
    return out;
  }
  std::vector<double> doubles() const {
    std::lock_guard<std::mutex> lk(mx_);
    std::vector<double> out;
    for (const auto& s : seen_)
      if (const double* d = std::get_if<double>(&s.value)) out.push_back(*d);
    return out;
  }

private:
  mutable std::mutex mx_;
  std::vector<Seen>  seen_;
};

// "{ask=1000.02, bid=1000}" — for failure messages; nested records recurse.
std::string render(const ArgType& v);
std::string render(const Record& r) {
  std::ostringstream os;
  os << "{";
  for (std::size_t i = 0; i < r.fields.size(); ++i)
    os << (i ? ", " : "") << r.fields[i].name << "=" << render(r.fields[i].value.value);
  os << "}";
  return os.str();
}
std::string render(const ArgType& v) {
  if (const double* d = std::get_if<double>(&v)) {
    std::ostringstream os; os << *d; return os.str();
  }
  if (const Record* r = std::get_if<Record>(&v)) return render(*r);
  return "<non-double scalar/vector>";
}

// Assert `r` is exactly `expected`: same field names, same ORDER (the order is
// the declared `fields` order and is what the wire serialises), same values.
void expectRecord(const Record& r,
                  std::initializer_list<std::pair<const char*, double>> expected,
                  const std::string& what) {
  ASSERT_EQ(r.fields.size(), expected.size()) << what << ": " << render(r);
  std::size_t i = 0;
  for (const auto& [name, value] : expected) {
    EXPECT_EQ(r.fields[i].name, name) << what << " field " << i << ": " << render(r);
    const double* d = std::get_if<double>(&r.fields[i].value.value);
    ASSERT_NE(d, nullptr) << what << " field '" << name << "' is not a double: "
                          << render(r);
    EXPECT_DOUBLE_EQ(*d, value) << what << " field '" << name << "': " << render(r);
    ++i;
  }
}

// ─── Fixture ────────────────────────────────────────────────────────────────
// One worker thread: nothing here is a race test, and a single FIFO worker
// makes delivery order deterministic.
class RecordTerminal : public ::testing::Test {
protected:
  void SetUp() override {
    prevPool_   = gThreadPool;
    pool_       = std::make_shared<rt::ThreadPool>(1);
    gThreadPool = pool_;
    dispatcher_ = std::make_unique<Dispatcher>(pool_.get(), &store_);
    deps_.store      = &store_;
    deps_.pool       = pool_.get();
    deps_.dispatcher = dispatcher_.get();
  }

  void TearDown() override {
    dispatcher_.reset();
    if (pool_) pool_->shutdown();
    pool_.reset();
    gThreadPool = prevPool_;
  }

  // Build `json`; fail the test if it throws. The caller owns teardown.
  tree::BuiltChain build(const char* json, std::shared_ptr<Sink> sink) {
    rapidjson::Document d;
    d.Parse(json);
    EXPECT_FALSE(d.HasParseError()) << "test JSON is malformed: " << json;
    tree::BuiltChain chain;
    try {
      chain = tree::buildForRequest(d, deps_, std::move(sink));
    } catch (const std::exception& ex) {
      ADD_FAILURE() << "a Record-valued terminal must BUILD (ENC-1700, SPEC "
                       "D11: krn is consumer-agnostic); it threw: " << ex.what();
    }
    return chain;
  }

  static void teardown(tree::BuiltChain& chain) {
    for (auto& n : chain.keepAlive) if (n) n->shutdown();
    if (chain.head) chain.head->shutdown();
  }

  void tick(const char* symbol,
            std::initializer_list<std::pair<const char*, double>> fields,
            std::int64_t eventTimeNs = 0) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    auto& al = payload->GetAllocator();
    for (const auto& [name, value] : fields)
      payload->AddMember(rapidjson::StringRef(name), value, al);
    Event ev;
    ev.symbol      = symbol;     // ev.type defaults to "tick" — the production type
    ev.payload     = payload;
    ev.eventTimeNs = eventTimeNs;   // ENC-1761: what moves a window's clock
    dispatcher_->onTick(ev);
  }

  AtomicStore                     store_;
  std::shared_ptr<rt::ThreadPool> pool_;
  std::shared_ptr<rt::ThreadPool> prevPool_;
  std::unique_ptr<Dispatcher>     dispatcher_;
  tree::Deps                      deps_;
};

// ═══ 1. THE GENERIC PATTERN — any Pack may terminate a request ═══════════════
//
// Each of these was REFUSED under ENC-1293. Each now builds and delivers the
// exact Record. One tick carries both sides, so `Pack` completes exactly once
// (on whichever field arrives last) and the terminal sees exactly one Record.

TEST_F(RecordTerminal, PackAtPipelineZeroEmitsTheRecord) {
  auto sink = std::make_shared<Sink>();
  auto chain = build(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "pipeline":[{"type":"Pack","fields":{
        "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
        "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}}]
  })", sink);
  ASSERT_NE(chain.head, nullptr);

  tick("AAPL", {{"bid", 1000.00}, {"ask", 1000.02}});
  pool_->drain();

  const auto recs = sink->records();
  EXPECT_TRUE(sink->doubles().empty()) << "the terminal must see the Record, not a scalar";
  ASSERT_EQ(recs.size(), 1u) << "expected exactly one assembled Record";
  expectRecord(recs[0], {{"ask", 1000.02}, {"bid", 1000.00}}, "Pack{ask,bid}");
  EXPECT_EQ(sink->seen()[0].symbol, "AAPL");
  EXPECT_EQ(sink->seen()[0].bucketStartMs, 0)
      << "an un-bucketed Record declares no bucket basis";

  teardown(chain);
}

TEST_F(RecordTerminal, PackUnderNodeKeyEmitsTheRecord) {
  auto sink = std::make_shared<Sink>();
  auto chain = build(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "node":{"type":"Pack","fields":{
        "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
        "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}}
  })", sink);
  ASSERT_NE(chain.head, nullptr);

  tick("AAPL", {{"bid", 1000.00}, {"ask", 1000.02}});
  pool_->drain();

  const auto recs = sink->records();
  ASSERT_EQ(recs.size(), 1u);
  expectRecord(recs[0], {{"ask", 1000.02}, {"bid", 1000.00}}, "node:Pack{ask,bid}");

  teardown(chain);
}

// `Filter` forwards its input unchanged, so a Record passes through it and the
// predicate reads the Record's own fields (Expr `ref`).
TEST_F(RecordTerminal, PackBehindAPassThroughFilterEmitsOnlyPassingRecords) {
  auto sink = std::make_shared<Sink>();
  auto chain = build(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "pipeline":[
      {"type":"Pack","fields":{
        "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
        "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}},
      {"type":"Filter","when":{"op":"gt","args":[{"ref":"bid"},1000.5]}}]
  })", sink);
  ASSERT_NE(chain.head, nullptr);

  tick("AAPL", {{"bid", 1000.00}, {"ask", 1000.02}});   // bid fails the predicate
  pool_->drain();
  EXPECT_TRUE(sink->records().empty()) << "the Filter must still filter Records";

  // Field-at-a-time arrival into a retained record: ask (bid still 1000.00,
  // filtered), then bid=1001 (passes).
  tick("AAPL", {{"bid", 1001.00}, {"ask", 1001.02}});
  pool_->drain();

  const auto recs = sink->records();
  ASSERT_EQ(recs.size(), 1u) << "exactly one record clears the predicate";
  expectRecord(recs[0], {{"ask", 1001.02}, {"bid", 1001.00}}, "Pack -> Filter");

  teardown(chain);
}

// ═══ 1b. NO NESTING ON THE WIRE — refused at build (ENC-1470) ═══════════════
//
// Nick's ruling (2026-12-03, Q84/R11) on ENC-1386's wire shape: a Record on
// the wire is FLAT. A nested Record, an array inside a Record, an array-valued
// terminal and a Field projecting a nested Record are refused, each with a
// message naming the shape and the path. Each refusal case below is paired
// with the closest FLAT shape that must still build, so the gate is shown to
// be narrow, not a blanket Record refusal (the one ENC-1700 deleted).
//
// Falsified (ENC-1470): with the ENC-1470 block in buildForRequest and the
// Pack-field throw in `shapeInto` deleted, every `...IsRefused` case below
// goes RED; restored, green.

// The refusal message for `json`, or "" when it built.
std::string refusalOf(const char* json, const tree::Deps& deps) {
  rapidjson::Document d;
  d.Parse(json);
  if (d.HasParseError()) return "<test JSON is malformed>";
  try {
    auto chain = tree::buildForRequest(d, deps, std::make_shared<Sink>());
    for (auto& n : chain.keepAlive) if (n) n->shutdown();
    if (chain.head) chain.head->shutdown();
    return "";
  } catch (const std::exception& ex) {
    return ex.what();
  }
}

void expectRefused(const std::string& msg, std::initializer_list<const char*> names) {
  ASSERT_FALSE(msg.empty()) << "must be REFUSED at build (ENC-1470), but it built";
  for (const char* n : names)
    EXPECT_NE(msg.find(n), std::string::npos) << "message must name '" << n << "': " << msg;
}

// A Record whose field is itself a Record (a quote inside a trade record).
TEST_F(RecordTerminal, NestedPackIsRefused) {
  const std::string msg = refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "node":{"type":"Pack","fields":{
        "quote":{"type":"Pack","fields":{
          "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
          "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}},
        "trade":{"type":"Listener","streamKey":"AAPL","field":"trade"}}}
  })", deps_);
  expectRefused(msg, {"NESTED Record", "'quote'", "node.fields.quote"});
}

// The same nesting reached through a pass-through, a Chain and a Let binding:
// the walk follows the value, not the literal JSON nesting.
TEST_F(RecordTerminal, NestedPackThroughARefIsRefused) {
  const std::string msg = refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "node":{"type":"Let",
      "bindings":{"q":{"type":"Pack","fields":{
          "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
          "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}}},
      "body":{"type":"Pack","fields":{
          "quote":{"type":"Chain","stages":[{"type":"Ref","name":"q"},
                                            {"type":"Filter","when":{"op":"gt","args":[1,0]}}]},
          "trade":{"type":"Listener","streamKey":"AAPL","field":"trade"}}}}
  })", deps_);
  expectRefused(msg, {"NESTED Record", "'quote'", "node.bindings.q"});
}

// The ruling's third item: projecting the inner Record out of a nested Pack
// does not make it legal — the nested Record is refused where it is built.
TEST_F(RecordTerminal, FieldProjectingANestedRecordIsRefused) {
  const std::string msg = refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "pipeline":[
      {"type":"Pack","fields":{
        "quote":{"type":"Pack","fields":{
          "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
          "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}},
        "trade":{"type":"Listener","streamKey":"AAPL","field":"trade"}}},
      {"type":"Field","name":"quote"}]
  })", deps_);
  expectRefused(msg, {"NESTED Record", "'quote'", "Field"});
}

// A window's vector as a Record field.
TEST_F(RecordTerminal, ArrayValuedPackFieldIsRefused) {
  const std::string msg = refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"px",
    "node":{"type":"Pack","fields":{
        "w":{"type":"TumblingWindow","periodMs":200},
        "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}}
  })", deps_);
  expectRefused(msg, {"ARRAY-VALUED Record field", "'w'", "node.fields.w"});
}

// A window's vector reaching the terminal, directly and through a Let/Ref.
TEST_F(RecordTerminal, ArrayValuedTerminalIsRefused) {
  expectRefused(refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"px",
    "pipeline":[{"type":"TumblingWindow","periodMs":200}]
  })", deps_), {"ARRAY-VALUED terminal", "pipeline[0]"});

  expectRefused(refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"px",
    "node":{"type":"Let","bindings":{"w":{"type":"TumblingWindow","periodMs":200}},
            "body":{"type":"Chain","stages":[{"type":"Ref","name":"w"},
                                             {"type":"Filter","when":{"op":"gt","args":[1,0]}}]}}
  })", deps_), {"ARRAY-VALUED terminal", "node.bindings.w"});
}

// A Listener after a node forwards what reaches it (Listener::onValue), so a
// Record or an array passes THROUGH it. Found by ENC-1470's review: the walk
// once treated every Listener as a fresh scalar, and these three built and
// put a vector / a nested Record on the terminal.
TEST_F(RecordTerminal, NestingPassedThroughAListenerIsRefused) {
  expectRefused(refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "pipeline":[{"type":"TumblingWindow","periodMs":1000},
                {"type":"Listener","field":"bid"}]
  })", deps_), {"ARRAY-VALUED terminal", "pipeline[0]"});

  expectRefused(refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "pipeline":[{"type":"Pack","fields":{
      "p":{"type":"Listener","field":"lastPrice"},
      "q":{"type":"Chain","stages":[
        {"type":"Pack","fields":{"a":{"type":"Listener","field":"ask"},
                                 "b":{"type":"Listener","field":"bid"}}},
        {"type":"Listener","field":"bid"}]}}}]
  })", deps_), {"NESTED Record", "'q'"});

  expectRefused(refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "node":{"type":"Let",
      "bindings":{"p":{"type":"Pack","fields":{"a":{"type":"Listener","field":"ask"}}}},
      "body":{"type":"Pack","fields":{
        "x":{"type":"Chain","stages":[{"type":"Ref","name":"p"},
                                      {"type":"Listener","field":"bid"}]},
        "y":{"type":"Listener","field":"lastPrice"}}}}
  })", deps_), {"NESTED Record", "'x'", "node.bindings.p"});
}

// Found by ENC-1470's review: the walk visited every Let binding, unread ones
// included, with no cache, so Lets whose bindings each read the previous one
// four times cost 4^n (n=14, 2.4 KB: 37 s). A binding no Ref reads is never
// built, so the walk no longer visits it, and a read binding is walked once
// per scope. At n=20 the old walk would not finish (4^20); this builds.
TEST_F(RecordTerminal, UnreadBindingsAreNotWalkedExponentially) {
  std::string node = R"({"type":"Listener","streamKey":"AAPL","field":"bid"})";
  std::string open, close;
  for (int i = 1; i <= 20; ++i) {
    const std::string me = "b" + std::to_string(i);
    std::string producer = R"({"type":"Listener","streamKey":"AAPL","field":"bid"})";
    if (i > 1) {
      const std::string ref = R"({"type":"Ref","name":"b)" + std::to_string(i - 1) + R"("})";
      producer = R"({"type":"Tee","outputs":[)" + ref + "," + ref + "," + ref + "," + ref + "]}";
    }
    open += R"({"type":"Let","bindings":{")" + me + R"(":)" + producer + R"(},"body":)";
    close += "}";
  }
  const std::string json = R"({"key":1,"streamKey":"AAPL","field":"lastPrice","node":)" +
                           open + node + close + "}";
  EXPECT_EQ(refusalOf(json.c_str(), deps_), "");
}

// CONTROLS — the narrow half. Each is the refused shape made flat, and builds.
TEST_F(RecordTerminal, FlatShapesBesideTheRefusalsStillBuild) {
  // A Pack field that BUILDS a Record and reduces it to a scalar is flat.
  EXPECT_EQ(refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "node":{"type":"Pack","fields":{
        "bid":{"type":"Chain","stages":[
          {"type":"Pack","fields":{
            "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
            "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}},
          {"type":"Field","name":"bid"}]},
        "trade":{"type":"Listener","streamKey":"AAPL","field":"trade"}}}
  })", deps_), "");
  // A window reduced before the terminal.
  EXPECT_EQ(refusalOf(R"({
    "key":1,"streamKey":"AAPL","field":"px",
    "pipeline":[{"type":"TumblingWindow","periodMs":200},
                {"type":"VectorReducer","fn":"last"}]
  })", deps_), "");
  // (The OHLC bar below — a window binding reduced four ways into a flat Pack,
  // the demo path's shape — is the third control; section 2 builds it.)
}

// ═══ 2. THE WORKED EXAMPLE — a Pack-terminated OHLC bar per bucket ═══════════
//
// SPEC D2's shape: TumblingWindow -> VectorReducer x4 -> Pack{o,h,l,c}. ONE
// window (a `Let` binding) feeds four reducers through `Ref`s, so all four see
// the same bucket's vector under the same `bucketStartMs`; the Pack is the
// terminal. The request's head Listener (AAPL, px) clocks the window, so `px`
// ticks are the bar's raw prices.
//
// What is pinned, per bucket:
//   * the LAST record stamped with that bucket is exactly {o:first, h:max,
//     l:min, c:last} of the prices that landed in it, in that field order;
//   * every record carries that bucket's grid-aligned epoch (`bucketStartMs`),
//     which `Pack` takes from the field that completed it (ENC-1280).
//
// ONE COPY PER BAR PER TICK, under every policy (ENC-1988, Nick 2026-12-06).
// The window's one emission per bucket reaches the four reducers through the
// Let's Tee, one after another. Until ENC-1988 an onUpdate `Pack` (combineLatest,
// ENC-643) emitted on each of those field arrivals: one record in the first
// bucket, FOUR in every later one, the first three mixing the new bucket's
// leading fields with the previous bucket's trailing ones (a new open with the
// old high/low/close) — bars that never existed. ENC-1720 (SPEC D13) had pinned
// that per-field emission for onUpdate and given onBucketClose one bar per
// bucket; ENC-1939 collapsed the fan-out for onBucketClose only. ENC-1988 revises
// D13: the fan-out is one update for onUpdate too, so this request now sends
// `kRecordsPerLaterBucket` = 1 record per bucket under the default, explicit
// onUpdate and onBucketClose alike — each pinned below on this same request.
constexpr const char* kOhlcRequest = R"({
  "key":1,"streamKey":"AAPL","field":"px",
  "node":{"type":"Let",
    "bindings":{"w":{"type":"TumblingWindow","periodMs":200}},
    "body":{"type":"Pack","fields":{
      "o":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"first"}]},
      "h":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"max"}]},
      "l":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"min"}]},
      "c":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"last"}]}}}}
})";
constexpr std::int64_t kOhlcPeriodMs          = 200;
constexpr std::size_t  kRecordsPerLaterBucket = 1;   // ENC-1988 (was 4)

// ENC-1720 / SPEC D13: the same request with an explicit emit policy. The
// policy is a top-level request member, so it is spliced in front of "key".
std::string ohlcRequestWithEmit(const char* policy) {
  std::string json = kOhlcRequest;
  const std::string at = R"("key":1,)";
  json.insert(json.find(at), std::string(R"("emit":")") + policy + R"(",)");
  return json;
}

// What driving buckets A and B through a request produced: every record
// grouped by its bucket stamp, in arrival order.
struct TwoBuckets {
  std::int64_t bucketA{0};
  std::int64_t bucketB{0};
  std::map<std::int64_t, std::vector<Record>> byBucket;
  bool ok{false};   // false: a fatal assertion fired inside the driver
};

// Drives bucket A {5,9,2,7} and bucket B {10,12,8,11} through `json` and
// collects what the terminal saw. Shared by the default, explicit-onUpdate
// and onBucketClose cases so the three differ ONLY in the request.
class RecordTerminalOhlc : public RecordTerminal {
protected:
  void drive(const std::string& json, TwoBuckets& out) {
    auto sink = std::make_shared<Sink>();
    auto chain = build(json.c_str(), sink);
    ASSERT_NE(chain.head, nullptr);

    // Tear the chain down and drain the pool on every exit path, so an early
    // ASSERT return cannot leave work queued against a pool TearDown destroys.
    struct ChainGuard {
      tree::BuiltChain& c; rt::ThreadPool& p; bool done{false};
      void now() { if (!done) { done = true; teardown(c); p.drain(); } }
      ~ChainGuard() { now(); }
    } guard{chain, *pool_};

    // ENC-1761 (chart-fill D-f): the window runs on EVENT time, so the test
    // puts each burst in a known bucket by the time it stamps on the ticks —
    // no wall clock is read and nothing waits. The grid origin is any
    // period-aligned instant.
    constexpr std::int64_t kMsNs = 1'000'000;
    const std::int64_t bucketA = 1'789'862'400'000LL;   // on the 200 ms grid
    const std::int64_t bucketB = bucketA + kOhlcPeriodMs;
    auto at = [&](std::int64_t ms) { return ms * kMsNs; };

    // Bucket A: open 5, high 9, low 2, close 7.
    std::int64_t off = 10;
    for (double px : {5.0, 9.0, 2.0, 7.0}) tick("AAPL", {{"px", px}}, at(bucketA + (off += 10)));
    // Bucket B, the next one: its first tick closes A. Open 10, high 12, low 8, close 11.
    off = 10;
    for (double px : {10.0, 12.0, 8.0, 11.0}) tick("AAPL", {{"px", px}}, at(bucketB + (off += 10)));
    // One tick in the bucket after B closes B (it opens a bucket that never closes).
    tick("AAPL", {{"px", 99.0}}, at(bucketB + kOhlcPeriodMs + 10));
    pool_->drain();
    guard.now();

    const auto seen = sink->seen();
    std::map<std::int64_t, std::vector<Record>> byBucket;
    for (const auto& s : seen) {
      const Record* r = std::get_if<Record>(&s.value);
      ASSERT_NE(r, nullptr) << "the terminal received a non-Record value: " << render(s.value);
      EXPECT_EQ(s.symbol, "AAPL");
      EXPECT_NE(s.bucketStartMs, 0) << "a bucketed bar lost its epoch";
      EXPECT_EQ(s.bucketStartMs % kOhlcPeriodMs, 0)
          << "epoch " << s.bucketStartMs << " is off the " << kOhlcPeriodMs << " ms grid";
      byBucket[s.bucketStartMs].push_back(*r);
    }

    out.bucketA  = bucketA;
    out.bucketB  = bucketB;
    out.byBucket = byBucket;
    out.ok       = true;
  }
};

// Common to every policy: exactly buckets A and B, and the LAST record of
// each bucket is that bucket's true bar.
void expectTrueBars(TwoBuckets& r) {
  auto& byBucket = r.byBucket;
  const std::int64_t bucketA = r.bucketA;
  const std::int64_t bucketB = r.bucketB;
  ASSERT_EQ(byBucket.size(), 2u) << "expected bars for exactly buckets A and B";
  ASSERT_EQ(byBucket.count(bucketA), 1u) << "no bar stamped with bucket A's epoch";
  ASSERT_EQ(byBucket.count(bucketB), 1u) << "no bar stamped with bucket B's epoch";

  expectRecord(byBucket[bucketA].back(), {{"o", 5.0}, {"h", 9.0}, {"l", 2.0}, {"c", 7.0}},
               "bar A");
  expectRecord(byBucket[bucketB].back(), {{"o", 10.0}, {"h", 12.0}, {"l", 8.0}, {"c", 11.0}},
               "bar B");

  EXPECT_EQ(byBucket[bucketA].size(), 1u)
      << "the first bucket completes the Pack exactly once";
}

// ENC-1988: the default (onUpdate) sends bucket B's bar ONCE, whole — never a
// part-updated copy first. Reverting the fix sends four, the first three torn.
TEST_F(RecordTerminalOhlc, OhlcPackTerminalEmitsOneBarPerBucketWithTheBucketEpoch) {
  TwoBuckets r;
  drive(kOhlcRequest, r);
  ASSERT_TRUE(r.ok);
  expectTrueBars(r);
  EXPECT_EQ(r.byBucket[r.bucketB].size(), kRecordsPerLaterBucket)
      << "one window emission fanned out to four fields must be ONE onUpdate "
         "record (ENC-1988) — see the comment above kOhlcRequest";
  for (const auto& rec : r.byBucket[r.bucketB])
    expectRecord(rec, {{"o", 10.0}, {"h", 12.0}, {"l", 8.0}, {"c", 11.0}},
                 "every bar B sent (no part-updated copy)");
}

// ENC-1720 / SPEC D13: `emit:"onUpdate"` spelled out is the default — the
// same one record per bucket (ENC-1988), the same bar.
TEST_F(RecordTerminalOhlc, ExplicitOnUpdateIsTheDefaultEmission) {
  TwoBuckets r;
  drive(ohlcRequestWithEmit("onUpdate"), r);
  ASSERT_TRUE(r.ok);
  expectTrueBars(r);
  EXPECT_EQ(r.byBucket[r.bucketB].size(), kRecordsPerLaterBucket)
      << "explicit onUpdate must behave exactly as an omitted policy";
}

// ENC-1988 (3): a change that moves ONE field still emits exactly once. The
// two fields here are separate Listeners, no fan-out between them, so each
// tick that carries one of them is one update to one field.
TEST_F(RecordTerminal, OnUpdateSingleFieldChangeEmitsExactlyOnce) {
  auto sink = std::make_shared<Sink>();
  auto chain = build(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "node":{"type":"Pack","fields":{
        "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
        "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}}
  })", sink);
  ASSERT_NE(chain.head, nullptr);

  tick("AAPL", {{"bid", 1000.00}, {"ask", 1000.02}});
  pool_->drain();
  ASSERT_EQ(sink->records().size(), 1u);
  tick("AAPL", {{"ask", 1000.05}});
  pool_->drain();
  tick("AAPL", {{"bid", 1000.01}});
  pool_->drain();

  const auto recs = sink->records();
  ASSERT_EQ(recs.size(), 3u) << "each single-field tick must emit exactly once";
  expectRecord(recs[1], {{"ask", 1000.05}, {"bid", 1000.00}}, "after the ask tick");
  expectRecord(recs[2], {{"ask", 1000.05}, {"bid", 1000.01}}, "after the bid tick");

  teardown(chain);
}

// ENC-1988 (1), unbucketed: one raw tick fanned out by a Let's Tee to two
// fields is one update — one record per tick, carrying BOTH fields' post-tick
// values. Before ENC-1988 every tick after the first sent two, the first with
// `y` still holding the previous tick's value.
TEST_F(RecordTerminal, OnUpdateUnbucketedFanOutEmitsOneWholeRecordPerTick) {
  auto sink = std::make_shared<Sink>();
  auto chain = build(R"({
    "key":1,"streamKey":"AAPL","field":"px",
    "node":{"type":"Let",
      "bindings":{"p":{"type":"Listener","streamKey":"AAPL","field":"px"}},
      "body":{"type":"Pack","fields":{
        "x":{"type":"Ref","name":"p"},
        "y":{"type":"Ref","name":"p"}}}}
  })", sink);
  ASSERT_NE(chain.head, nullptr);

  for (double px : {1.0, 2.0, 3.0}) { tick("AAPL", {{"px", px}}); pool_->drain(); }

  const auto recs = sink->records();
  ASSERT_EQ(recs.size(), 3u) << "one record per tick through the fan-out";
  expectRecord(recs[0], {{"x", 1.0}, {"y", 1.0}}, "tick 1");
  expectRecord(recs[1], {{"x", 2.0}, {"y", 2.0}}, "tick 2");
  expectRecord(recs[2], {{"x", 3.0}, {"y", 3.0}}, "tick 3");
  for (const auto& s : sink->seen()) EXPECT_EQ(s.bucketStartMs, 0);

  teardown(chain);
}

// ENC-1720 / SPEC D13 — THE ACCEPTANCE CASE. `emit:"onBucketClose"`: exactly
// one record per bucket, and it is the true bar — every field from that
// bucket. Under onUpdate bucket B carries three torn records first.
TEST_F(RecordTerminalOhlc, OnBucketCloseEmitsExactlyOneCompleteBarPerBucket) {
  TwoBuckets r;
  drive(ohlcRequestWithEmit("onBucketClose"), r);
  ASSERT_TRUE(r.ok);
  expectTrueBars(r);
  EXPECT_EQ(r.byBucket[r.bucketB].size(), 1u)
      << "onBucketClose must emit exactly one record for bucket B";
}

// ENC-1720: an invalid policy is refused before any node is built, and the
// message names the field.
TEST_F(RecordTerminal, InvalidEmitPolicyIsRefusedNamingTheField) {
  for (const char* bad : {R"("emit":"onClose",)", R"("emit":"",)",
                          R"("emit":1,)", R"("emit":null,)",
                          R"("emit":"OnBucketClose",)"}) {
    std::string json = ohlcRequestWithEmit("onUpdate");
    const std::string good = R"("emit":"onUpdate",)";
    json.replace(json.find(good), good.size(), bad);
    rapidjson::Document d;
    d.Parse(json.c_str());
    ASSERT_FALSE(d.HasParseError()) << json;
    try {
      auto chain = tree::buildForRequest(d, deps_, std::make_shared<Sink>());
      teardown(chain);
      ADD_FAILURE() << "built with " << bad;
    } catch (const std::exception& ex) {
      EXPECT_NE(std::string(ex.what()).find("'emit'"), std::string::npos)
          << bad << " -> " << ex.what();
    }
  }
}

// ENC-1720: onBucketClose governs a Pack. A request with no Pack is refused
// naming `emit` rather than silently behaving as onUpdate.
TEST_F(RecordTerminal, OnBucketCloseWithoutAPackIsRefusedNamingTheField) {
  rapidjson::Document d;
  d.Parse(R"({"emit":"onBucketClose","key":1,"streamKey":"AAPL","field":"px"})");
  ASSERT_FALSE(d.HasParseError());
  try {
    auto chain = tree::buildForRequest(d, deps_, std::make_shared<Sink>());
    teardown(chain);
    ADD_FAILURE() << "onBucketClose with no Pack must not build";
  } catch (const std::exception& ex) {
    EXPECT_NE(std::string(ex.what()).find("'emit'"), std::string::npos) << ex.what();
  }
  // onUpdate on the same Pack-free request is accepted: it is the default.
  rapidjson::Document ok;
  ok.Parse(R"({"emit":"onUpdate","key":1,"streamKey":"AAPL","field":"px"})");
  auto chain = tree::buildForRequest(ok, deps_, std::make_shared<Sink>());
  EXPECT_NE(chain.head, nullptr);
  teardown(chain);
}

// ═══ 3. CONTROLS — a scalar reduction still delivers a scalar ═══════════════

TEST_F(RecordTerminal, PackFieldResponderEmitsTheProjectedScalar) {
  auto sink = std::make_shared<Sink>();
  auto chain = build(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "pipeline":[
      {"type":"Pack","fields":{
        "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
        "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}},
      {"type":"Field","name":"bid"}]
  })", sink);
  ASSERT_NE(chain.head, nullptr);

  tick("AAPL", {{"bid", 1000.00}, {"ask", 1000.02}});
  pool_->drain();

  EXPECT_TRUE(sink->records().empty()) << "Field must reduce the Record to a scalar";
  const auto vals = sink->doubles();
  ASSERT_EQ(vals.size(), 1u);
  EXPECT_DOUBLE_EQ(vals[0], 1000.00);

  teardown(chain);
}

TEST_F(RecordTerminal, PackExprResponderEmitsTheComputedScalar) {
  auto sink = std::make_shared<Sink>();
  auto chain = build(R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "pipeline":[
      {"type":"Pack","fields":{
        "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
        "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}},
      {"type":"Expr","expr":{"op":"sub","args":[{"ref":"ask"},{"ref":"bid"}]}}]
  })", sink);
  ASSERT_NE(chain.head, nullptr);

  tick("AAPL", {{"bid", 1000.00}, {"ask", 1000.02}});
  pool_->drain();

  EXPECT_TRUE(sink->records().empty());
  const auto vals = sink->doubles();
  ASSERT_EQ(vals.size(), 1u);
  EXPECT_NEAR(vals[0], 0.02, 1e-9);

  teardown(chain);
}

// ═══ 4. THE REAL CORPUS ══════════════════════════════════════════════════════
//
// `AllCorpusRequestsBuild` (tests/treebuilder/CorpusTest.cpp) is the gate; this
// says the quantity out loud: 272 of 272 build, measured the same way ENC-1293
// measured its 0-of-272 refusals. ENC-1470's nesting refusal changes no
// verdict here — the corpus has no `Pack` and no `TumblingWindow`, the only
// engine nodes that make a Record or an array.
TEST_F(RecordTerminal, EveryCheckedInCorpusRequestBuilds) {
  std::ifstream ifs = krn::testsupport::openCorpusRequests();
  ASSERT_TRUE(ifs.is_open())
      << "a missing corpus must not silently green this gate (ENC-807 L17).\n"
      << krn::testsupport::corpusNotFoundDiagnostic();

  rapidjson::IStreamWrapper isw(ifs);
  rapidjson::Document doc;
  doc.ParseStream(isw);
  ifs.close();
  ASSERT_FALSE(doc.HasParseError());
  ASSERT_TRUE(doc.IsArray());
  ASSERT_EQ(doc.Size(), 272u) << "the corpus changed size; re-measure";

  int built = 0;
  for (const auto& entry : doc.GetArray()) {
    if (!entry.IsObject() || !entry.HasMember("request")) continue;
    const int id = (entry.HasMember("corpus_id") && entry["corpus_id"].IsInt())
                     ? entry["corpus_id"].GetInt() : -1;
    auto sink = std::make_shared<Sink>();
    try {
      auto chain = tree::buildForRequest(entry["request"], deps_, sink);
      teardown(chain);
      ++built;
    } catch (const std::exception& ex) {
      ADD_FAILURE() << "corpus_id " << id << " no longer builds: " << ex.what();
    }
  }
  EXPECT_EQ(built, 272);
}

} // namespace
