// ENC-1883 (chart-fill SPEC M6, D-f no look-ahead, D-g history = live).
//
// INTERVAL READS ITS PULL CHILD AS OF THE OPEN BAR'S LAST EVENT TIME. Before
// this, `Interval` declared no as-of read, so its `AtomicAccessor` child read
// `get()` — the latest ARRIVAL. A field that runs ahead of the clock, such as
// another symbol's, was then read ahead of the bar: a value from after it.
// Now the Interval declares an as-of read with a floor (`AsOfDemand::floor`,
// ENC-1871) at its open bar's last event, the same rule as `BucketTime`'s
// (ENC-1841 option B). Where the version a read needs is gone, the read
// answers unknown, counted, never a later value (the manager ruling).
//
// Every case runs the ticks as live delivers them and in event-time order (an
// L1 fill) and pins the expected pulses absolutely.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/nodes/Interval.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/nodes/Tee.hpp"
#include <chrono>
#include <map>
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <algorithm>
#include <cstdint>
#include <memory>
#include <ostream>
#include <string>
#include <utility>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;   // a UTC midnight

struct Tick {
  std::string                                 symbol;
  std::int64_t                                ms;
  std::vector<std::pair<std::string, double>> fields;
};

std::vector<Tick> inEventTimeOrder(std::vector<Tick> ticks) {
  std::stable_sort(ticks.begin(), ticks.end(),
                   [](const Tick& a, const Tick& b) { return a.ms < b.ms; });
  return ticks;
}

struct Pulse {
  std::int64_t atMs;    // the event time it was sampled as of, from kT0Ms
  double       value;
  bool operator==(const Pulse& o) const { return atMs == o.atMs && value == o.value; }
};
void PrintTo(const Pulse& p, std::ostream* os) {
  *os << "{as of +" << p.atMs << "ms: " << p.value << "}";
}

struct Result {
  std::vector<Pulse> pulses;   // in delivery order
  std::uint64_t unknownReads{0};
  std::uint64_t capDrops{0};
  std::size_t   versionsKept{0};      // of the read key, before teardown
  std::int64_t  lookbackAfterTeardown{0};
};

// One-minute Interval clocked by BTC `px`, the child reading
// `(readKey, readField)`. `extra`: more subscriptions (a builtin is computed
// only while one is subscribed).
Result run(const std::string& readKey, const std::string& readField,
           const std::vector<Tick>& ticks, std::size_t maxVersions = 0,
           const std::vector<std::string>& extra = {}) {
  AtomicStore store;
  if (maxVersions) store.setMaxAsOfVersions(maxVersions);
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  Result r;
  auto responder = std::make_shared<nodes::Responder>(
      [&r](const server::RequestKey&, const StreamValue& sv) {
        EXPECT_EQ(sv.bucketStartMs, 0) << "an Interval pulse names no bucket";
        const double* d = std::get_if<double>(&sv.value);
        r.pulses.push_back(Pulse{sv.eventTimeNs / kMsNs - kT0Ms, d ? *d : -1.0});
      },
      server::RequestKey{1});
  auto sink = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{2});
  const std::string json =
      R"({"key":1,"streamKey":"BTC","field":"px",
          "node":{"type":"Interval","ms":60000,
                  "child":{"type":"AtomicAccessor","streamKey":")" + readKey +
      R"(","field":")" + readField + R"("}}})";
  std::vector<tree::BuiltChain> chains;
  {
    rapidjson::Document d;
    d.Parse(json.c_str());
    EXPECT_FALSE(d.HasParseError()) << json;
    chains.push_back(tree::buildForRequest(d, deps, responder));
  }
  for (const std::string& e : extra) {
    rapidjson::Document d;
    d.Parse(e.c_str());
    EXPECT_FALSE(d.HasParseError()) << e;
    chains.push_back(tree::buildForRequest(d, deps, sink));
  }
  for (const Tick& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    for (const auto& [name, v] : t.fields) {
      rapidjson::Value k(name.c_str(), payload->GetAllocator());
      payload->AddMember(k, rapidjson::Value(v), payload->GetAllocator());
    }
    Event ev;
    ev.symbol      = t.symbol;
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  r.unknownReads = store.asOfUnknownReads();
  r.capDrops     = store.asOfVersionsDropped();
  r.versionsKept = store.versionCount(readKey, readField);
  for (auto& c : chains) {
    for (auto& n : c.keepAlive) if (n) n->shutdown();
    if (c.head) c.head->shutdown();
  }
  r.lookbackAfterTeardown = store.lookbackNs(readKey, readField);
  return r;
}

Tick px(std::int64_t ms) { return {"BTC", ms, {{"px", 1.0}}}; }

std::vector<Tick> theTicketRepro() {
  std::vector<Tick> live = {px(0)};
  for (std::int64_t ms = 0; ms <= 300'000; ms += 10'000)
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
  live.push_back(px(50'000));    // bar 0's last event: sampled as of 50 s
  live.push_back(px(360'000));   // closes bar 0
  return live;
}

} // namespace

// The ticket's repro: ETH vol runs to 300 s before the BTC trade at 50 s. Bar
// 0 is sampled as of 50 s and must read vol@50 s; latest arrival read 300 s.
TEST(IntervalAsOf, ACrossSymbolFieldRunningAheadOfTheClock) {
  const auto live = theTicketRepro();
  const auto l = run("ETH", "vol", live);
  const auto f = run("ETH", "vol", inEventTimeOrder(live));
  const std::vector<Pulse> want = {{50'000, 50'000.0}};
  EXPECT_EQ(f.pulses, want) << "fill";
  EXPECT_EQ(l.pulses, want) << "live: bar 0 read a value from after its last event";
  EXPECT_EQ(l.unknownReads, 0u);
  EXPECT_EQ(l.lookbackAfterTeardown, -1) << "the declaration is withdrawn on teardown";
}

// The same through a builtin (ENC-1842's half of the store): ETH's `last`.
TEST(IntervalAsOf, ABuiltinOfAFieldRunningAheadOfTheClock) {
  const auto live = theTicketRepro();
  const std::vector<std::string> subs = {
      R"({"key":2,"streamKey":"ETH","field":"vol"})",
      R"({"key":3,"streamKey":"ETH","field":"last"})"};
  const auto l = run("ETH", "last", live, 0, subs);
  const auto f = run("ETH", "last", inEventTimeOrder(live), 0, subs);
  const std::vector<Pulse> want = {{50'000, 50'000.0}};
  EXPECT_EQ(f.pulses, want) << "fill";
  EXPECT_EQ(l.pulses, want) << "live";
}

// Several bars, each sampled as of its own last event, with ETH running a
// bar ahead of the clock throughout.
TEST(IntervalAsOf, EveryBarReadsAsOfItsOwnLastEvent) {
  std::vector<Tick> live;
  for (std::int64_t bar = 0; bar < 4; ++bar) {
    for (std::int64_t ms = bar * 60'000; ms < (bar + 2) * 60'000; ms += 15'000)
      live.push_back({"ETH", ms, {{"vol", double(ms)}}});   // re-writes are same values
    live.push_back(px(bar * 60'000 + 20'000));
    live.push_back(px(bar * 60'000 + 40'000));
  }
  live.push_back(px(600'000));
  const auto l = run("ETH", "vol", live);
  const auto f = run("ETH", "vol", inEventTimeOrder(live));
  const std::vector<Pulse> want = {{40'000, 30'000.0},
                                   {100'000, 90'000.0},
                                   {160'000, 150'000.0},
                                   {220'000, 210'000.0}};
  EXPECT_EQ(f.pulses, want) << "fill";
  EXPECT_EQ(l.pulses, want) << "live";
  EXPECT_EQ(l.unknownReads, 0u);
}

// The floor moves with the clock: a long in-order run keeps only the read
// key's versions at or after the open bar's last event (plus the one in force
// at it), not every version up to the cap.
TEST(IntervalAsOf, TheFloorBoundsTheHistoryKept) {
  std::vector<Tick> live;
  for (std::int64_t ms = 0; ms <= 3'600'000; ms += 1'000) {
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
    live.push_back(px(ms));
  }
  const auto l = run("ETH", "vol", live);
  ASSERT_EQ(l.pulses.size(), 60u);
  for (std::size_t i = 0; i < l.pulses.size(); ++i)
    EXPECT_EQ(l.pulses[i], (Pulse{std::int64_t(i) * 60'000 + 59'000,
                                  double(std::int64_t(i) * 60'000 + 59'000)}));
  // 3601 versions were written. A write prunes against the floor as it stands
  // then (one clock value behind), so a handful are kept, never the run.
  EXPECT_LE(l.versionsKept, 3u) << "kept back to the clock's floor only";
  EXPECT_EQ(l.capDrops, 0u);
}

// The manager ruling: where the version a read needs is gone (here the version
// cap dropped it while ETH ran ahead), the read answers UNKNOWN — nothing is
// sent, counted — and never a later ETH value.
TEST(IntervalAsOf, AVersionTheStoreCouldNotKeepAnswersUnknownNeverLater) {
  std::vector<Tick> live = {px(0)};
  for (std::int64_t ms = 0; ms <= 300'000; ms += 1'000)
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
  live.push_back(px(50'000));    // as of 50 s: dropped by the cap
  live.push_back(px(360'000));   // closes bar 0
  const auto l = run("ETH", "vol", live, /*maxVersions=*/100);
  EXPECT_GT(l.capDrops, 0u) << "control: the cap was reached";
  EXPECT_TRUE(l.pulses.empty()) << "bar 0 must not read a value from after 50 s";
  EXPECT_GE(l.unknownReads, 1u) << "the unanswerable read is counted";
  // Control: the same ticks in event-time order keep up, and read vol@50 s.
  const auto f = run("ETH", "vol", inEventTimeOrder(live), /*maxVersions=*/100);
  EXPECT_EQ(f.pulses, (std::vector<Pulse>{{50'000, 50'000.0}}));
}

// ---------------------------------------------------------------------------
// ENC-1885: A LATE WRITE TO A READ KEY RE-TAKES THE OPEN BAR. The Interval
// watches the keys its child reads, so a timed write at or before the open
// bar's last event that arrives after that bar's last sample (cross-symbol
// ingress out of event-time order, e.g. two feed connections) re-takes the
// bar's pending sample. No lateness, no closed-bar re-send (SPEC M2, §2.7 B2).

Tick ethPx(std::int64_t ms, double v) { return {"ETH", ms, {{"px", v}}}; }

// The ticket's repro, verbatim: before the fix live emitted 100, the fill 103.
TEST(IntervalAsOf, ALateCrossSymbolWriteReTakesTheOpenBar) {
  const std::vector<Tick> live = {
      ethPx(100, 100.0),
      px(105),             // bar 0's last event: sampled as of 105 ms, reads 100
      ethPx(103, 103.0),   // arrives after that sample, at or before 105 ms
      px(61'000)};         // closes bar 0
  const auto l = run("ETH", "px", live);
  const auto f = run("ETH", "px", inEventTimeOrder(live));
  const std::vector<Pulse> want = {{105, 103.0}};
  EXPECT_EQ(f.pulses, want) << "fill";
  EXPECT_EQ(l.pulses, want) << "live: the late write was not re-sampled into the open bar";
  EXPECT_EQ(l.unknownReads, 0u);
}

// The write's own bucket may be OLDER than the open bar (bar 0, already
// closed and sent): the open bar 1 still reads it, as a fill does. Bar 0
// keeps the value it was sent with — here the same in live and fill.
TEST(IntervalAsOf, ALateWriteIntoAClosedBucketReTakesTheOpenBar) {
  const std::vector<Tick> live = {
      ethPx(100, 100.0),
      px(105),             // bar 0 reads 100
      px(60'500),          // closes bar 0 (100); bar 1 reads 100 as of 60.5 s
      ethPx(30'000, 130.0),// late, in bar 0's bucket, before bar 1's last event
      px(125'000)};        // closes bar 1
  const auto l = run("ETH", "px", live);
  const auto f = run("ETH", "px", inEventTimeOrder(live));
  const std::vector<Pulse> want = {{105, 100.0}, {60'500, 130.0}};
  EXPECT_EQ(f.pulses, want) << "fill";
  EXPECT_EQ(l.pulses, want) << "live";
  EXPECT_EQ(l.unknownReads, 0u);
}

// The same through a builtin (ENC-1842): ETH's `last`, written at the
// straggler's event time.
TEST(IntervalAsOf, ALateCrossSymbolWriteReTakesTheOpenBarThroughABuiltin) {
  const std::vector<Tick> live = {ethPx(100, 100.0), px(105), ethPx(103, 103.0),
                                  px(61'000)};
  const std::vector<std::string> subs = {
      R"({"key":2,"streamKey":"ETH","field":"px"})",
      R"({"key":3,"streamKey":"ETH","field":"last"})"};
  const auto l = run("ETH", "last", live, 0, subs);
  const auto f = run("ETH", "last", inEventTimeOrder(live), 0, subs);
  const std::vector<Pulse> want = {{105, 103.0}};
  EXPECT_EQ(f.pulses, want) << "fill";
  EXPECT_EQ(l.pulses, want) << "live";
}

// A write newer than the open bar's last event is the in-order case: it
// changes nothing now, and the next clock value reads it as usual.
TEST(IntervalAsOf, AWriteAfterTheOpenBarsLastEventIsNotReadIntoIt) {
  const std::vector<Tick> live = {ethPx(100, 100.0), px(105), ethPx(110, 110.0),
                                  px(61'000), px(125'000)};
  const auto l = run("ETH", "px", live);
  const std::vector<Pulse> want = {{105, 100.0}, {61'000, 110.0}};
  EXPECT_EQ(l.pulses, want);
}

// THE KNOWN LIMIT (manager ruling A, 2026-12-02; on Nick's design agenda).
// A write that arrives after its bar has CLOSED cannot correct it: an
// Interval pulse is unkeyed (M2, ENC-1857), so a re-sent bar would have no
// key to replace under (§2.7 B2 refuses `latenessMs` here). That bar keeps
// the EARLIER value it was sent with — never a later one — and nothing is
// re-sent. Use BucketTime where revisions matter. Pinned so a change to it
// is deliberate.
TEST(IntervalAsOf, AWriteAfterItsBarClosedDoesNotReviseIt_KnownLimit) {
  const std::vector<Tick> live = {
      ethPx(100, 100.0),
      px(105),             // bar 0 reads 100
      px(61'000),          // closes bar 0, sent with 100
      ethPx(103, 103.0),   // too late for bar 0
      px(125'000)};        // closes bar 1 (as of 61 s: reads 103)
  const auto l = run("ETH", "px", live);
  const auto f = run("ETH", "px", inEventTimeOrder(live));
  EXPECT_EQ(f.pulses, (std::vector<Pulse>{{105, 103.0}, {61'000, 103.0}})) << "fill";
  EXPECT_EQ(l.pulses, (std::vector<Pulse>{{105, 100.0}, {61'000, 103.0}}))
      << "live: bar 0 keeps the earlier value, no re-send; bar 1 reads the write";
}

namespace {
struct Capture final : INode {
  std::vector<std::pair<std::string, double>> got;   // (accessor's symbol, value)
  void onValue(const StreamValue& sv) override {
    const double* d = std::get_if<double>(&sv.value);
    got.emplace_back(sv.symbol, d ? *d : -1.0);
  }
  void shutdown() noexcept override {}
};
}  // namespace

// Found by ENC-1885's review: the re-take runs on the LATE WRITER's thread,
// and with two ingress threads the clock symbol's next tick may already have
// written its computer key before its clock value reaches the Interval. The
// re-take must not read that key from the next bucket. ENC-1843 makes every
// computer write timed (an untimed one is refused while an as-of reader
// exists), so the key is read as of the bar like any other. The interleaving
// is replayed deterministically on one thread. Child: Tee{ B.x, A.comp }.
TEST(IntervalAsOf, AReTakeReadsASiblingComputerKeyAsOfTheBarNotTheNextTick) {
  const std::int64_t t0 = kT0Ms * kMsNs;
  AtomicStore store;
  auto cap = std::make_shared<Capture>();
  auto bx  = std::make_shared<AtomicAccessor>("B", "x", &store, cap);
  auto ac  = std::make_shared<AtomicAccessor>("A", "comp", &store, cap);
  auto tee = std::make_shared<Tee>(std::vector<std::shared_ptr<INode>>{bx, ac});
  auto iv  = std::make_shared<Interval>(std::chrono::milliseconds(60'000), tee, true);
  auto clockAt = [&](std::int64_t ms) {
    return StreamValue{"A", 0.0, 0, t0 + ms * kMsNs};
  };

  // Thread A, tick @105 ms: its computer writes A.comp, then the clock.
  store.setAt("B", "x", 10.0, t0 + 100 * kMsNs);
  store.setAt("A", "comp", 1.0, t0 + 105 * kMsNs);
  if (auto d = iv->bindAtClock(clockAt(105))) d();
  // Thread A, tick @61 s: the computer writes first (a value of the NEXT bar) ...
  store.setAt("A", "comp", 999.0, t0 + 61'000 * kMsNs);
  // ... thread B interleaves a late write @103 ms: the watcher re-takes bar 0 ...
  store.setAt("B", "x", 13.0, t0 + 103 * kMsNs);
  // ... and thread A's clock value closes bar 0.
  if (auto d = iv->bindAtClock(clockAt(61'000))) d();

  std::map<std::string, double> bar0;
  for (const auto& [s, v] : cap->got) bar0[s] = v;
  EXPECT_EQ(bar0["B"], 13.0) << "the late write is re-taken into the open bar";
  EXPECT_EQ(bar0["A"], 1.0) << "bar 0 (last event 105 ms) read A.comp from the 61 s tick";
  iv->shutdown();
}
