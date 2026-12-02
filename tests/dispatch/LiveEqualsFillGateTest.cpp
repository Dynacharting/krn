// ENC-1845 (chart-fill SPEC M6, slice 5; D-g history = live, D-f no look-ahead).
//
// THE END-TO-END LIVE = FILL GATE. Slices 1–4 each made one kind of field read
// as of a bar's own last event time: raw fields (ENC-1841), builtin atomics
// (ENC-1842), computer writes (ENC-1843) and atomic providers (ENC-1844). Each
// slice pinned its own kind in its own test. This gate drives them TOGETHER,
// through one real Dispatcher, so a fix to one kind that disturbs another is
// caught here.
//
// Every case feeds the same ticks twice through a real pool-less Dispatcher →
// <clock> → AtomicAccessor(<key>) → Responder, one request per key read:
//   * live: as the feed delivers them, stragglers inside the lateness bound;
//   * fill: the same ticks in event-time order (an L1 replay).
// The keys read are
//   * `px`            a raw field every trade carries (the clock's own field);
//   * `bid`           a raw field only SOME ticks carry, so newer ticks lack it;
//   * `px.mean`, `bid.mean`  builtin atomics (`atomicKeyNamespaceByField`, so
//                     the two fields keep their own slot);
//   * `reference.sum` the reference plugin's computer atomic, registered the way
//                     a host registers it (`ReferenceConnector::registerWith`);
//   * `<ns>.depth`    an atomic provider with an as-of resolve, standing in for
//                     a plugin's book: a count of the trades it has seen.
// The consumer keeps one value per bucket key, the higher watermark winning
// (DynaCharting's per-key merge, ENC-1784). Live must equal the fill for every
// key, bar for bar, bit for bit. And the fill must equal an independent oracle
// computed here from the ticks (each field as of each bar's last event), so
// the two runs cannot agree by both being wrong the same way.
//
// The negative controls are recorded in the PR (ENC-1845): with any one slice's
// mechanism reverted, a case here fails.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/FillDeclaration.hpp"
#include "krn/engine/Registries.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/reference/ReferenceComputer.hpp"
#include "krn/reference/ReferenceConnector.hpp"
#include "krn/runtime/ShutdownCoordinator.hpp"
#include "krn/util/Config.hpp"
#include "krn/util/Logger.hpp"
#include "../support/ScopedComputerRegistrations.hpp"

#include <boost/asio/io_context.hpp>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <utility>
#include <variant>
#include <vector>

using namespace krn;
using krn::synthetic::ReferenceComputer;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;
constexpr const char*  kSym   = "REF";
constexpr const char*  kQuote = "quote";               // the second feed's type

// One delivery. `type` is the event type: the reference plugin's
// `reference.tick` (a trade: it carries the clock field `px` and the plugin's
// input `sample`) or `quote` (a quote-only event: `bid`, no clock field).
struct Tick {
  std::string                                 type;
  std::int64_t                                ms;   // event time, after kT0Ms
  std::vector<std::pair<std::string, double>> fields;

  bool isTrade() const { return type == ReferenceComputer::kEventType; }
  std::optional<double> get(const std::string& f) const {
    for (const auto& [k, v] : fields) if (k == f) return v;
    return std::nullopt;
  }
};

Tick trade(std::int64_t ms, double px, double sample) {
  return {std::string(ReferenceComputer::kEventType), ms,
          {{"px", px}, {std::string(ReferenceComputer::kInputField), sample}}};
}
Tick tradeWithBid(std::int64_t ms, double px, double sample, double bid) {
  Tick t = trade(ms, px, sample);
  t.fields.push_back({"bid", bid});
  return t;
}
Tick quote(std::int64_t ms, double bid) { return {kQuote, ms, {{"bid", bid}}}; }

std::vector<Tick> inEventTimeOrder(std::vector<Tick> ticks) {
  std::stable_sort(ticks.begin(), ticks.end(),
                   [](const Tick& a, const Tick& b) { return a.ms < b.ms; });
  return ticks;
}

// Two feed connections, each delivering its own ticks in event-time order,
// the second `lagMs` behind the first: the merged arrival order is by
// `ms + lag` (the first feed first on a tie). The fill is the same ticks in
// event-time order.
std::vector<Tick> twoConnections(const std::vector<Tick>& a, const std::vector<Tick>& b,
                                 std::int64_t lagMs) {
  std::vector<std::pair<std::int64_t, Tick>> arrivals;
  for (const Tick& t : a) arrivals.push_back({t.ms, t});
  for (const Tick& t : b) arrivals.push_back({t.ms + lagMs, t});
  std::stable_sort(arrivals.begin(), arrivals.end(),
                   [](const auto& x, const auto& y) { return x.first < y.first; });
  std::vector<Tick> out;
  for (auto& [_, t] : arrivals) out.push_back(std::move(t));
  return out;
}

// ---------------------------------------------------------------------------
// The provider: a plugin's book stand-in. Its state is the trades it has seen
// (their event times); `depth` is how many. The latest-state resolve answers
// with every trade seen so far; the as-of resolve with those at or before the
// asked time — rule 1 of `AsOfProviderFn`. Updated by the feed before the
// Dispatcher sees the trade, as a plugin updates its book on ingress.
// ---------------------------------------------------------------------------
struct Book {
  std::mutex                mx;
  std::vector<std::int64_t> tradesNs;
};

std::string uniqueNs() {   // ENC-1102: the registry is process-global
  static std::atomic<int> n{0};
  return "livefillbook" + std::to_string(n.fetch_add(1));
}

class BookProvider {
public:
  BookProvider() : ns_(uniqueNs()), book_(std::make_shared<Book>()) {
    auto book = book_;
    AtomicProviderRegistry::registerNamespace(
        ns_,
        [book](const std::string&, const std::string&) {
          std::lock_guard<std::mutex> lk(book->mx);
          return static_cast<double>(book->tradesNs.size());
        },
        [book](const std::string&, const std::string&, std::int64_t asOfNs) {
          std::lock_guard<std::mutex> lk(book->mx);
          return static_cast<double>(std::count_if(
              book->tradesNs.begin(), book->tradesNs.end(),
              [asOfNs](std::int64_t t) { return t <= asOfNs; }));
        },
        engine::ComponentFillFn{});
  }
  ~BookProvider() { AtomicProviderRegistry::forgetNamespaceForTest(ns_); }
  BookProvider(const BookProvider&) = delete;
  BookProvider& operator=(const BookProvider&) = delete;

  std::string key() const { return ns_ + ".depth"; }
  void onTrade(std::int64_t eventTimeNs) {
    std::lock_guard<std::mutex> lk(book_->mx);
    book_->tradesNs.push_back(eventTimeNs);
  }

private:
  std::string           ns_;
  std::shared_ptr<Book> book_;
};

// ---------------------------------------------------------------------------
// The run.
// ---------------------------------------------------------------------------
engine::EngineRegistries buildRegs(util::Config& cfg, AtomicStore& store,
                                   Dispatcher& dispatcher,
                                   rt::ShutdownCoordinator& shutdown,
                                   boost::asio::io_context& ioc) {
  return engine::EngineRegistries{
    &cfg, nullptr, &store, &dispatcher, &shutdown, &ioc,
    &engine::EventTypeRegistry::singleton(),
    &engine::EventComputerRegistry::singleton(),
    &engine::NodeTypeRegistry::singleton(),
    &engine::IngressRegistry::singleton(),
    &engine::ConfigNamespaceRegistry::singleton(),
    &AtomicProviderRegistry::singleton(),
    &FunctionMap::instance(),
    &util::logger(),
    &engine::ProtocolIngressRegistry::singleton(),
  };
}

// `ReferenceConnector::registerWith` marks the `reference` namespace
// pipeline-only in a process-global registry; put it back as found.
class RestorePipelineOnly {
public:
  RestorePipelineOnly()
    : wasMarked_(AtomicProviderRegistry::isPipelineOnlyKey(ns() + ".x")) {}
  ~RestorePipelineOnly() {
    if (!wasMarked_) AtomicProviderRegistry::unmarkPipelineOnly(ns());
  }
private:
  static std::string ns() {
    return std::string(synthetic::ReferenceConnector::kPipelineOnlyNamespace);
  }
  bool wasMarked_;
};

// What a value read as: absent (the accessor sent nothing), or a double,
// NaN included (the reference sums during their warm-up).
struct Read {
  std::int64_t watermarkNs{0};
  std::int64_t eventTimeNs{0};
  double       value{0};
};

bool sameValue(double a, double b) {
  return (std::isnan(a) && std::isnan(b)) || a == b;
}

std::string show(double v) {
  std::ostringstream os;
  os << v;
  return os.str();
}

enum class Clock { BucketTime, Interval };

struct Reader {
  std::string                    key;     // the label results are compared under
  std::string                    field;   // the key the AtomicAccessor reads
  std::map<std::int64_t, Read>   bars;    // BucketTime: per bucket, the newest view
  std::vector<Read>              pulses;  // every value sent, in delivery order
};

struct Result {
  std::vector<Reader> readers;
  const Reader& reader(const std::string& key) const {
    for (const Reader& r : readers) if (r.key == key) return r;
    ADD_FAILURE() << "no reader " << key;
    static Reader none;
    return none;
  }
};

// The book's namespace is unique per run (ENC-1102), so it is compared under
// the label `book.depth`.
constexpr const char* kBookLabel = "book.depth";
std::vector<std::pair<std::string, std::string>> readKeys(const BookProvider& book) {
  const std::string sum(ReferenceComputer::kSumKey);
  return {{"px", "px"}, {"bid", "bid"}, {"px.mean", "px.mean"},
          {"bid.mean", "bid.mean"}, {sum, sum}, {kBookLabel, book.key()}};
}

Result runGate(Clock clock, const std::vector<Tick>& ticks, std::int64_t latenessMs = 180'000) {
  testsupport::ScopedComputerRegistrations scope;
  RestorePipelineOnly restorePipelineOnly;
  BookProvider book;

  util::Config cfg;
  cfg.atomicKeyNamespaceByField = true;   // px.mean and bid.mean keep their own slot
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store, cfg);
  boost::asio::io_context ioc;
  rt::ShutdownCoordinator shutdown;
  auto regs = buildRegs(cfg, store, disp, shutdown, ioc);
  synthetic::ReferenceConnector connector;
  connector.registerWith(regs);   // never started: the test feeds the events

  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;

  Result out;
  for (const auto& [label, field] : readKeys(book))
    out.readers.push_back(Reader{label, field, {}, {}});

  std::vector<tree::BuiltChain> chains;
  auto build = [&](const std::string& json, std::shared_ptr<nodes::Responder> r) {
    rapidjson::Document d;
    d.Parse(json.c_str());
    EXPECT_FALSE(d.HasParseError()) << json;
    chains.push_back(tree::buildForRequest(d, deps, std::move(r)));
  };

  const std::string clockNode =
      clock == Clock::BucketTime
          ? R"("type":"BucketTime","ms":60000,"latenessMs":)" + std::to_string(latenessMs)
          : std::string(R"("type":"Interval","ms":60000)");
  for (std::size_t i = 0; i < out.readers.size(); ++i) {
    Reader* rd = &out.readers[i];
    const int key = static_cast<int>(i) + 1;
    auto responder = std::make_shared<nodes::Responder>(
        [rd](const server::RequestKey&, const StreamValue& sv) {
          const double* d = std::get_if<double>(&sv.value);
          ASSERT_NE(d, nullptr) << rd->key << ": a non-double value";
          const Read r{sv.watermarkNs, sv.eventTimeNs, *d};
          rd->pulses.push_back(r);
          auto it = rd->bars.find(sv.bucketStartMs);
          if (it == rd->bars.end() || sv.watermarkNs > it->second.watermarkNs)
            rd->bars[sv.bucketStartMs] = r;
        },
        server::RequestKey{key});
    build(R"({"key":)" + std::to_string(key) + R"(,"streamKey":")" + kSym +
              R"(","field":"px","node":{)" + clockNode +
              R"(,"child":{"type":"AtomicAccessor","streamKey":")" + kSym +
              R"(","field":")" + rd->field + R"("}}})",
          responder);
  }
  // A builtin is computed only while something subscribes to it (ENC-792),
  // over a field some Listener subscribes to: the clocks subscribe to `px`; a
  // chart showing the raw bid series subscribes to `bid`, and charts showing
  // the builtins' own series to `px.mean` and `bid.mean`.
  auto sink = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{99});
  for (const char* f : {"bid", "px.mean", "bid.mean"})
    build(std::string(R"({"key":99,"streamKey":")") + kSym + R"(","field":")" + f + R"("})",
          sink);

  for (const Tick& t : ticks) {
    const std::int64_t ns = (kT0Ms + t.ms) * kMsNs;
    if (t.isTrade()) book.onTrade(ns);
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    for (const auto& [name, v] : t.fields) {
      rapidjson::Value k(name.c_str(), payload->GetAllocator());
      payload->AddMember(k, rapidjson::Value(v), payload->GetAllocator());
    }
    Event ev;
    ev.type        = t.type;
    ev.symbol      = kSym;
    ev.payload     = payload;
    ev.eventTimeNs = ns;
    disp.onTick(ev);
  }
  for (auto& c : chains) {
    for (auto& n : c.keepAlive) if (n) n->shutdown();
    if (c.head) c.head->shutdown();
  }
  connector.stop();
  return out;
}

// ---------------------------------------------------------------------------
// The oracle: each key as of event time T, computed from the ticks directly
// (event-time order; no equal times in these data). Absent = nothing sent.
// ---------------------------------------------------------------------------
std::optional<double> oracle(const std::string& key, const std::vector<Tick>& ticks,
                             std::int64_t asOfMs) {
  const std::vector<Tick> ordered = inEventTimeOrder(ticks);
  auto valuesOf = [&](const std::string& field) {
    std::vector<double> v;
    for (const Tick& t : ordered)
      if (t.ms <= asOfMs)
        if (auto x = t.get(field)) v.push_back(*x);
    return v;
  };
  auto mean = [](const std::vector<double>& v) -> std::optional<double> {
    if (v.empty()) return std::nullopt;
    double s = 0;
    for (double x : v) s += x;
    return s / static_cast<double>(v.size());
  };
  if (key == "px" || key == "bid") {
    const auto v = valuesOf(key);
    if (v.empty()) return std::nullopt;
    return v.back();
  }
  if (key == "px.mean") return mean(valuesOf("px"));
  if (key == "bid.mean") return mean(valuesOf("bid"));
  if (key == ReferenceComputer::kSumKey) {
    // ReferenceComputer's declared shape: for the n-th sample (from 0), absent
    // at n == 0, NaN through the warm-up, then the running sum.
    const auto v = valuesOf(std::string(ReferenceComputer::kInputField));
    if (v.empty()) return std::nullopt;
    const std::size_t n = v.size() - 1;
    if (n == 0) return std::nullopt;
    if (n <= ReferenceComputer::kWarmupTicks) return std::nan("");
    double s = 0;
    for (double x : v) s += x;
    return s;
  }
  // The book: trades at or before T.
  std::size_t n = 0;
  for (const Tick& t : ordered) if (t.isTrade() && t.ms <= asOfMs) ++n;
  return static_cast<double>(n);
}

// The closed bars the fill has: per bucket that had a trade and that a later
// trade passed, its last trade's event time.
std::map<std::int64_t, std::int64_t> closedBarLastMs(const std::vector<Tick>& ticks) {
  std::map<std::int64_t, std::int64_t> last;
  std::int64_t newest = 0;
  for (const Tick& t : ticks) {
    if (!t.isTrade()) continue;
    const std::int64_t b = t.ms / kMinMs * kMinMs;
    last[b] = std::max(last.count(b) ? last[b] : 0, t.ms);
    newest = std::max(newest, t.ms);
  }
  last.erase(newest / kMinMs * kMinMs);   // the open bar never fires
  return last;
}

// The fill is the oracle, bar for bar and key for key.
void expectFillIsTheOracle(const Result& fill, const std::vector<Tick>& ticks, Clock clock) {
  const auto bars = closedBarLastMs(ticks);
  ASSERT_GE(bars.size(), 3u);
  for (const Reader& r : fill.readers) {
    std::size_t expectedSends = 0;
    for (const auto& [bucketMs, lastMs] : bars) {
      const auto want = oracle(r.key, ticks, lastMs);
      if (!want) continue;
      ++expectedSends;
      if (clock == Clock::BucketTime) {
        auto it = r.bars.find(kT0Ms + bucketMs);
        ASSERT_NE(it, r.bars.end()) << r.key << ": fill has no bar +" << bucketMs << "ms";
        EXPECT_EQ(it->second.eventTimeNs, (kT0Ms + lastMs) * kMsNs) << r.key;
        if (r.key.find(".mean") != std::string::npos && !std::isnan(*want))
          EXPECT_DOUBLE_EQ(it->second.value, *want) << r.key << " bar +" << bucketMs << "ms";
        else
          EXPECT_TRUE(sameValue(it->second.value, *want))
              << r.key << " bar +" << bucketMs << "ms: fill " << show(it->second.value)
              << ", oracle " << show(*want);
      }
    }
    if (clock == Clock::BucketTime) {
      EXPECT_EQ(r.bars.size(), expectedSends) << r.key;
      EXPECT_EQ(r.pulses.size(), expectedSends)
          << r.key << ": an in-order fill sends each bar once";
    } else {
      ASSERT_EQ(r.pulses.size(), expectedSends) << r.key;
      std::size_t i = 0;
      for (const auto& [bucketMs, lastMs] : bars) {
        const auto want = oracle(r.key, ticks, lastMs);
        if (!want) continue;
        const Read& p = r.pulses[i++];
        EXPECT_EQ(p.eventTimeNs, (kT0Ms + lastMs) * kMsNs) << r.key;
        if (r.key.find(".mean") != std::string::npos && !std::isnan(*want))
          EXPECT_DOUBLE_EQ(p.value, *want) << r.key << " bar +" << bucketMs << "ms";
        else
          EXPECT_TRUE(sameValue(p.value, *want))
              << r.key << " bar +" << bucketMs << "ms: fill " << show(p.value)
              << ", oracle " << show(*want);
      }
    }
  }
}

// BucketTime: the merged live bars equal the fill's, exactly (bit for bit:
// both are the engine's own arithmetic over the same values in the same order).
void expectMergedLiveEqualsFill(const Result& live, const Result& fill) {
  for (const Reader& f : fill.readers) {
    const Reader& l = live.reader(f.key);
    EXPECT_EQ(l.bars.size(), f.bars.size()) << f.key;
    for (const auto& [bucket, want] : f.bars) {
      auto it = l.bars.find(bucket);
      ASSERT_NE(it, l.bars.end()) << f.key << ": live has no bar +" << (bucket - kT0Ms) << "ms";
      EXPECT_EQ(it->second.eventTimeNs, want.eventTimeNs) << f.key;
      EXPECT_TRUE(sameValue(it->second.value, want.value))
          << "live and fill disagree on " << f.key << ", bar +" << (bucket - kT0Ms)
          << "ms: live " << show(it->second.value) << ", fill " << show(want.value);
    }
  }
}

// Interval: unkeyed, sent once per bar and never re-sent, so the live pulses
// in order are the fill's.
void expectPulsesLiveEqualsFill(const Result& live, const Result& fill) {
  for (const Reader& f : fill.readers) {
    const Reader& l = live.reader(f.key);
    ASSERT_EQ(l.pulses.size(), f.pulses.size()) << f.key;
    for (std::size_t i = 0; i < f.pulses.size(); ++i) {
      EXPECT_EQ(l.pulses[i].eventTimeNs, f.pulses[i].eventTimeNs) << f.key << " pulse " << i;
      EXPECT_TRUE(sameValue(l.pulses[i].value, f.pulses[i].value))
          << "live and fill disagree on " << f.key << ", pulse " << i << ": live "
          << show(l.pulses[i].value) << ", fill " << show(f.pulses[i].value);
    }
  }
}

// The live run re-sent bars (the stragglers really were stragglers): without
// that the gate would compare two in-order runs.
std::size_t resends(const Result& live) {
  std::size_t n = 0;
  for (const Reader& r : live.readers) n += r.pulses.size() - r.bars.size();
  return n;
}

// ---------------------------------------------------------------------------
// The data. One trade feed; every trade carries px and the plugin's sample
// (each > 1 and distinct, so every running sum is distinct); only some carry
// `bid`, so newer ticks lack it.
// ---------------------------------------------------------------------------
std::vector<Tick> oneFeedWithStragglers() {
  return {
    tradeWithBid(0, 10, 2, 9.5),
    trade(20'000, 11, 3),
    tradeWithBid(40'000, 12, 4, 11.5),   // minute 0's last event
    trade(60'000, 13, 5),
    trade(80'000, 14, 6),
    // Minute 0 has closed. Not its newest event, but it changes the running
    // values (mean, sum, book depth) as of every later bar, and its `bid` is
    // older than minute 0's own: no bar may read it as the latest bid.
    tradeWithBid(30'000, 100, 50, 99),
    trade(125'000, 15, 7),
    // Minute 1 has closed: the newest event of minute 1 (its bar re-fires as
    // of 85s), carrying no bid.
    trade(85'000, 200, 70),
    // Minute 1 again, not its newest event.
    trade(70'000, 300, 80),
    trade(190'000, 16, 8),
    tradeWithBid(250'000, 17, 9, 17.5),
    trade(262'000, 18, 10),
    // A straggler inside the OPEN bar (minute 4), older than its last event.
    // Its bid (255s) is newer than minute 4's other bid (250s), so as of 262s
    // the bid is this one's.
    tradeWithBid(255'000, 400, 90, 401),
    trade(300'000, 19, 11),
    // Nearly three minutes late (the cutoff is 300s - 180s = 120s): the newest
    // event of minute 2, so its own bar re-fires, and so does every later
    // kept bar whose running values it changes (minutes 3 and 4).
    tradeWithBid(130'000, 500, 95, 501),
    trade(365'000, 20, 12),
  };
}

} // namespace

// THE GATE. BucketTime over one trade feed with stragglers inside the
// lateness: a straggler in a closed bar that is not its newest event, one that
// is (re-firing its own bar), one nearly three minutes late (re-firing every
// later bar it changes), and one inside the open bar. Every key's merged live
// bars equal the fill's, and the fill is the oracle.
TEST(LiveEqualsFillGate, BucketTimeOneFeed) {
  const auto ticks = oneFeedWithStragglers();
  const Result live = runGate(Clock::BucketTime, ticks);
  const Result fill = runGate(Clock::BucketTime, inEventTimeOrder(ticks));
  expectFillIsTheOracle(fill, ticks, Clock::BucketTime);
  expectMergedLiveEqualsFill(live, fill);
  // Every key re-sent at least one bar: no key's equality is two in-order runs.
  for (const Reader& r : live.readers)
    EXPECT_GT(r.pulses.size(), r.bars.size())
        << r.key << ": the live run re-sent no bar for this key";
}

// Two feed connections: the trades (the clock) and a quote-only feed carrying
// `bid`, which never reaches the clock, delivered 50s behind the trades — every
// quote arrives after one or more later trades, inside the lateness. A quote
// that lands in a closed bar re-samples it through the store's watcher
// (ENC-1869) and is delivered with the clock's next value; the last trade
// comes after the last quote so nothing waits.
TEST(LiveEqualsFillGate, BucketTimeTwoFeedConnections) {
  const std::vector<Tick> trades = {
    trade(0, 10, 2), trade(20'000, 11, 3), trade(40'000, 12, 4),
    trade(60'000, 13, 5), trade(85'000, 14, 6),
    trade(125'000, 15, 7), trade(190'000, 16, 8),
    trade(250'000, 17, 9), trade(262'000, 18, 10),
    trade(300'000, 19, 11), trade(420'000, 20, 12),
  };
  const std::vector<Tick> quotes = {
    quote(5'000, 9.5), quote(35'000, 10.5), quote(65'000, 12.5),
    quote(95'000, 13.5), quote(130'000, 14.5), quote(200'000, 15.5),
    quote(255'000, 16.5),
  };
  const auto live = twoConnections(trades, quotes, /*lagMs=*/50'000);
  ASSERT_TRUE(live.back().isTrade()) << "the last delivery must be a clock value";
  std::vector<Tick> all = trades;
  all.insert(all.end(), quotes.begin(), quotes.end());
  const Result l = runGate(Clock::BucketTime, live);
  const Result f = runGate(Clock::BucketTime, inEventTimeOrder(all));
  expectFillIsTheOracle(f, all, Clock::BucketTime);
  expectMergedLiveEqualsFill(l, f);
  EXPECT_GT(l.reader("bid").pulses.size(), l.reader("bid").bars.size())
      << "no quote re-sent a bar: the lag did nothing";
}

// Both feeds late at once: the quote feed lags AND the trade feed has its own
// stragglers, so a bar is re-fired by a clock straggler and by a quote.
TEST(LiveEqualsFillGate, BucketTimeTwoFeedConnectionsWithTradeStragglers) {
  std::vector<Tick> trades = oneFeedWithStragglers();
  const std::vector<Tick> quotes = {
    quote(5'000, 9.75), quote(65'000, 12.75), quote(95'000, 13.75),
    quote(195'000, 15.75), quote(280'000, 16.75),
  };
  // The trade feed's own order is kept (its stragglers stay stragglers); the
  // quotes are spliced in 40s behind their event time.
  std::vector<Tick> live;
  std::size_t q = 0;
  std::int64_t newestTrade = 0;
  for (const Tick& t : trades) {
    newestTrade = std::max(newestTrade, t.ms);
    live.push_back(t);
    while (q < quotes.size() && quotes[q].ms + 40'000 <= newestTrade) live.push_back(quotes[q++]);
  }
  ASSERT_EQ(q, quotes.size());
  // A last trade after the last quote, so every re-sampled bar is delivered.
  trades.push_back(trade(480'000, 21, 13));
  live.push_back(trades.back());
  ASSERT_TRUE(live.back().isTrade());
  std::vector<Tick> all = trades;
  all.insert(all.end(), quotes.begin(), quotes.end());
  const Result l = runGate(Clock::BucketTime, live);
  const Result f = runGate(Clock::BucketTime, inEventTimeOrder(all));
  expectFillIsTheOracle(f, all, Clock::BucketTime);
  expectMergedLiveEqualsFill(l, f);
  EXPECT_GT(resends(l), 0u);
}

// Interval stamps no bucket, so a closed bar is never re-sent (the known limit
// on `BucketSampler::onSampledWrite`: use BucketTime where revisions matter).
// Inside the OPEN bar the same rule holds: stragglers older than the bar's last
// event, on both feeds, and the bar is sampled as of its own last event. Every
// pulse, in order, is the fill's.
TEST(LiveEqualsFillGate, IntervalStragglersInsideTheOpenBar) {
  const std::vector<Tick> live = {
    tradeWithBid(0, 10, 2, 9.5),
    tradeWithBid(40'000, 12, 4, 11.5),
    tradeWithBid(20'000, 11, 3, 99),     // older than 40s's bid: never the bar's
    quote(10'000, 7.5),                  // second feed, behind, same open bar
    trade(60'000, 13, 5),
    trade(85'000, 14, 6),
    tradeWithBid(70'000, 300, 80, 301),  // minute 1's straggler, carrying bid
    quote(80'000, 302.5),                // and a quote after it, before 85s
    trade(125'000, 15, 7),
    quote(130'000, 14.5),
    trade(150'000, 16, 8),
    quote(140'000, 15.5),                // behind the clock, inside the open bar
    trade(190'000, 17, 9),
    trade(250'000, 18, 10),
    trade(245'000, 500, 95),             // minute 4: behind the 250s trade
    trade(300'000, 19, 11),
  };
  const Result l = runGate(Clock::Interval, live);
  const Result f = runGate(Clock::Interval, inEventTimeOrder(live));
  expectFillIsTheOracle(f, live, Clock::Interval);
  expectPulsesLiveEqualsFill(l, f);
}
