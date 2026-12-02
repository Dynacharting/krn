// ENC-1844 (chart-fill SPEC M6 slice 4; D-g history = live; D-f no look-ahead;
// D-e plugin parity is the plugin owner's job).
//
// ATOMIC PROVIDERS ARE ASKED AS OF THE BAR'S OWN LAST EVENT TIME. An
// `AtomicAccessor` falls back to `AtomicProviderRegistry` when the store has
// no value (krn-common's `ob.*` book keys). Before this a provider was asked
// with no time and answered from its live state, so a bar re-fired for a
// straggler read the provider as it is NOW — a later bar's state.
//
// A provider that registers an `AsOfProviderFn` is now asked as of the
// clock's event time whenever the accessor reads the store as of a time; one
// that does not is read exactly as before. The test providers here record
// every time they are asked for and answer with that time, so a delivered
// bar's value says which time its provider was asked as of.
//
// Every namespace is derived per invocation (ENC-1102): the registry is a
// process-global singleton and `--gtest_repeat` re-runs these bodies in one
// process.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Interval.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/nodes/Tee.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iterator>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;

std::string uniqueNs() {
  static std::atomic<int> n{0};
  return "asofprov" + std::to_string(n.fetch_add(1));
}

// What a provider was asked. `asOfMs` is relative to kT0Ms.
struct Calls {
  std::mutex                mx;
  std::vector<std::int64_t> asOfMs;
  int                       plain{0};
};

// Registers `ns` with a plain resolve answering `plainValue` and, when
// `withAsOf`, an as-of resolve answering the asked time (ms after kT0Ms).
// Removed again by the destructor.
class TestProvider {
public:
  TestProvider(std::string ns, bool withAsOf, double plainValue = 7.0)
      : ns_(std::move(ns)), calls_(std::make_shared<Calls>()) {
    auto calls = calls_;
    AtomicProviderRegistry::ProviderFn plain =
        [calls, plainValue](const std::string&, const std::string&) {
          std::lock_guard<std::mutex> lk(calls->mx);
          ++calls->plain;
          return plainValue;
        };
    if (withAsOf) {
      AtomicProviderRegistry::registerNamespace(
          ns_, std::move(plain),
          [calls](const std::string&, const std::string&, std::int64_t t) {
            std::lock_guard<std::mutex> lk(calls->mx);
            const std::int64_t ms = t / kMsNs - kT0Ms;
            calls->asOfMs.push_back(ms);
            return static_cast<double>(ms);
          },
          engine::ComponentFillFn{});
    } else {
      AtomicProviderRegistry::registerNamespace(ns_, std::move(plain));
    }
  }
  ~TestProvider() { AtomicProviderRegistry::forgetNamespaceForTest(ns_); }

  std::vector<std::int64_t> asOfMs() const {
    std::lock_guard<std::mutex> lk(calls_->mx);
    return calls_->asOfMs;
  }
  int plainCalls() const {
    std::lock_guard<std::mutex> lk(calls_->mx);
    return calls_->plain;
  }

private:
  std::string            ns_;
  std::shared_ptr<Calls> calls_;
};

struct Sent {
  std::int64_t bucketStartMs;   // relative to kT0Ms
  std::int64_t watermarkNs;
  double       value;
};

// Feed `tickMs` (ms after kT0Ms, each carrying `px`) through a real pool-less
// Dispatcher into the tree `json`, and return every value the Responder sent.
std::vector<Sent> run(const std::string& json, const std::vector<std::int64_t>& tickMs) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  std::vector<Sent> sent;
  auto responder = std::make_shared<nodes::Responder>(
      [&sent](const server::RequestKey&, const StreamValue& sv) {
        const double* d = std::get_if<double>(&sv.value);
        sent.push_back(Sent{sv.bucketStartMs ? sv.bucketStartMs - kT0Ms : -1,
                            sv.watermarkNs, d ? *d : -1.0});
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, responder);
  for (std::int64_t ms : tickMs) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", 100.0 + static_cast<double>(ms) / 1000.0,
                       payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return sent;
}

// Per bucket, the view with the higher watermark (DynaCharting's merge).
std::map<std::int64_t, double> merged(const std::vector<Sent>& sent) {
  std::map<std::int64_t, Sent> m;
  for (const auto& s : sent) {
    auto it = m.find(s.bucketStartMs);
    if (it == m.end() || s.watermarkNs > it->second.watermarkNs) m[s.bucketStartMs] = s;
  }
  std::map<std::int64_t, double> out;
  for (const auto& [k, s] : m) out[k] = s.value;
  return out;
}

// Clocked by `px`; each one-minute bar samples the provider key `<ns>.depth`.
std::string barsOf(const std::string& ns, const char* clock = "BucketTime") {
  return std::string(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":")") + clock + R"(","ms":60000,
            "child":{"type":"AtomicAccessor","streamKey":"BTC","field":")" +
         ns + R"(.depth"}}})";
}

// Minute 0: 0s, 30s. Minute 1: 60s, 62s. Then minute 0's LAST event (55s)
// arrives late, inside the default one-period lateness, and re-fires it.
// 120s closes minute 1.
const std::vector<std::int64_t> kLive = {0, 30'000, 60'000, 62'000, 55'000, 120'000};

std::vector<std::int64_t> inEventTimeOrder(std::vector<std::int64_t> v) {
  std::stable_sort(v.begin(), v.end());
  return v;
}

} // namespace

// THE ACCEPTANCE. Every bar the tree sends read its provider as of its own
// last event time: minute 0 first as of 30s, then — re-fired for the 55s
// straggler — as of 55s (never 62s, minute 1's state at the time the
// straggler arrived); minute 1 as of 62s. And the provider was never asked
// for a time that is not a tick's own event time.
TEST(AsOfProvider, EachBarIsAskedAsOfItsOwnLastEventIncludingAReFiredLateBar) {
  const std::string ns = uniqueNs();
  TestProvider prov(ns, /*withAsOf=*/true);
  const auto sent = run(barsOf(ns), kLive);

  // Minute 0's re-fire is the proof the straggler path asked as of 55s.
  std::vector<double> minute0;
  for (const auto& s : sent) if (s.bucketStartMs == 0) minute0.push_back(s.value);
  ASSERT_EQ(minute0.size(), 2u) << "minute 0 closes once and re-fires once";
  EXPECT_EQ(minute0[0], 30'000.0) << "minute 0 read as of its last event (30s)";
  EXPECT_EQ(minute0[1], 55'000.0)
      << "the re-fired minute 0 read the provider as of the straggler (55s), "
         "its new last event — not now (62s, minute 1)";

  const auto m = merged(sent);
  ASSERT_EQ(m.size(), 2u);
  EXPECT_EQ(m.at(0), 55'000.0);
  EXPECT_EQ(m.at(kMinMs), 62'000.0);

  const auto asked = prov.asOfMs();
  ASSERT_FALSE(asked.empty());
  for (std::int64_t t : asked)
    EXPECT_NE(std::find(kLive.begin(), kLive.end(), t), kLive.end())
        << "asked as of " << t << "ms, which is no tick's event time";
  EXPECT_NE(std::find(asked.begin(), asked.end(), 55'000), asked.end());
  EXPECT_EQ(prov.plainCalls(), 0) << "an as-of read never fell back to the plain resolve";
}

// Live equals the fill, key for key: the same ticks in event-time order (an
// L1 fill) ask the provider the same bars' times.
TEST(AsOfProvider, LiveEqualsTheFillThroughAnAsOfProvider) {
  const std::string ns = uniqueNs();
  TestProvider prov(ns, /*withAsOf=*/true);
  const auto live = merged(run(barsOf(ns), kLive));
  const auto fill = merged(run(barsOf(ns), inEventTimeOrder(kLive)));
  EXPECT_EQ(live, fill);
}

// The control for the acceptance: the same provider answering from its live
// state (the plain resolve answers the last tick's time, as a live book
// would) makes the re-fired minute 0 read a later bar's state — the defect.
// This is what a provider without the as-of overload still does.
TEST(AsOfProvider, APlainProviderStillReadsItsLiveStateOnAReFire) {
  const std::string ns = uniqueNs();
  auto lastTickMs = std::make_shared<std::atomic<std::int64_t>>(0);
  AtomicProviderRegistry::registerNamespace(
      ns, [lastTickMs](const std::string&, const std::string&) {
        return static_cast<double>(lastTickMs->load());
      });
  // A sink in front of the provider: a Listener on px would race the
  // accessor, so drive "now" from the tick list instead.
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  std::vector<Sent> sent;
  auto responder = std::make_shared<nodes::Responder>(
      [&sent](const server::RequestKey&, const StreamValue& sv) {
        const double* dv = std::get_if<double>(&sv.value);
        sent.push_back(Sent{sv.bucketStartMs - kT0Ms, sv.watermarkNs, dv ? *dv : -1.0});
      },
      server::RequestKey{1});
  rapidjson::Document d;
  const std::string json = barsOf(ns);
  d.Parse(json.c_str());
  auto chain = tree::buildForRequest(d, deps, responder);
  std::int64_t maxSeen = 0;
  for (std::int64_t ms : kLive) {
    maxSeen = std::max(maxSeen, ms);
    lastTickMs->store(maxSeen);            // the provider's "live state"
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", 1.0, payload->GetAllocator());
    Event ev;
    ev.symbol = "BTC";
    ev.payload = payload;
    ev.eventTimeNs = (kT0Ms + ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  AtomicProviderRegistry::forgetNamespaceForTest(ns);

  std::vector<double> minute0;
  for (const auto& s : sent) if (s.bucketStartMs == 0) minute0.push_back(s.value);
  ASSERT_EQ(minute0.size(), 2u);
  EXPECT_EQ(minute0[1], 62'000.0)
      << "a provider with no as-of resolve answers from its live state, as before";
}

// A provider without the as-of overload behaves exactly as before: under a
// bucketing clock it is called through its plain resolve, every time, and its
// answers are what the tree sends.
TEST(AsOfProvider, AProviderWithoutAsOfIsReadThroughItsPlainResolve) {
  const std::string ns = uniqueNs();
  TestProvider prov(ns, /*withAsOf=*/false, /*plainValue=*/7.0);
  const auto sent = run(barsOf(ns), kLive);
  ASSERT_FALSE(sent.empty());
  for (const auto& s : sent) EXPECT_EQ(s.value, 7.0);
  EXPECT_GT(prov.plainCalls(), 0);
  EXPECT_TRUE(prov.asOfMs().empty());
  EXPECT_FALSE(AtomicProviderRegistry::hasAsOf(ns));
}

// A tree with no bucketing clock reads the store latest-arrival, and so the
// provider through its plain resolve — even one that has an as-of resolve.
// The accessor asks a time only when it reads the store as of one.
TEST(AsOfProvider, AnAccessorWithNoBucketingClockUsesThePlainResolve) {
  const std::string ns = uniqueNs();
  TestProvider prov(ns, /*withAsOf=*/true, /*plainValue=*/7.0);
  const std::string json = R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"AtomicAccessor","streamKey":"BTC","field":")" + ns + R"(.depth"}})";
  const auto sent = run(json, kLive);
  ASSERT_EQ(sent.size(), kLive.size());
  for (const auto& s : sent) EXPECT_EQ(s.value, 7.0);
  EXPECT_TRUE(prov.asOfMs().empty());
}

// ---------------------------------------------------------------------------
// THE TWO-FEED RE-TAKE (ENC-1885's note on this ticket). Both timers watch the
// store keys their child reads (BucketTime ENC-1869, Interval ENC-1885), and a
// late write re-takes the open bar ON THE LATE WRITER'S THREAD. With two feed
// connections the clock symbol's next tick may already have moved a provider
// (its book) before its clock value reaches the timer. A provider key read
// beside the watched key (a Tee child) must then be read as of the bar, not
// from that next tick. The interleaving is replayed on one thread, as in
// IntervalAsOfTest's AReTakeReadsASiblingComputerKeyAsOfTheBarNotTheNextTick.

namespace {

struct Capture final : INode {
  std::vector<std::pair<std::string, double>> got;   // (accessor's symbol, value)
  void onValue(const StreamValue& sv) override {
    const double* d = std::get_if<double>(&sv.value);
    got.emplace_back(sv.symbol, d ? *d : -1.0);
  }
  void shutdown() noexcept override {}
};

// A book-like provider: its state changes at event times, and it keeps that
// history. The plain resolve answers the newest state (what a live book
// holds); the as-of resolve answers the state at or before the asked time.
struct BookLike {
  std::mutex                             mx;
  std::map<std::int64_t, double>         byTimeNs;
  void at(std::int64_t ns, double v) { std::lock_guard<std::mutex> lk(mx); byTimeNs[ns] = v; }
  double latest() {
    std::lock_guard<std::mutex> lk(mx);
    return byTimeNs.empty() ? -1.0 : byTimeNs.rbegin()->second;
  }
  double asOf(std::int64_t ns) {
    std::lock_guard<std::mutex> lk(mx);
    auto it = byTimeNs.upper_bound(ns);
    if (it == byTimeNs.begin()) throw std::out_of_range("before the first state");
    return std::prev(it)->second;
  }
};

// Returns bar 0's value for each symbol, as the timer handed it on at close.
template <class Timer>
std::map<std::string, double> reTakeBar0(bool withAsOf) {
  const std::int64_t t0 = kT0Ms * kMsNs;
  const std::string  ns = uniqueNs();
  auto book = std::make_shared<BookLike>();
  AtomicProviderRegistry::ProviderFn plain =
      [book](const std::string&, const std::string&) { return book->latest(); };
  if (withAsOf) {
    AtomicProviderRegistry::registerNamespace(
        ns, std::move(plain),
        [book](const std::string&, const std::string&, std::int64_t t) { return book->asOf(t); },
        engine::ComponentFillFn{});
  } else {
    AtomicProviderRegistry::registerNamespace(ns, std::move(plain));
  }

  AtomicStore store;
  auto cap   = std::make_shared<Capture>();
  auto bx    = std::make_shared<AtomicAccessor>("B", "x", &store, cap);
  auto depth = std::make_shared<AtomicAccessor>("A", ns + ".depth", &store, cap);
  auto tee   = std::make_shared<Tee>(std::vector<std::shared_ptr<INode>>{bx, depth});
  auto timer = std::make_shared<Timer>(std::chrono::milliseconds(60'000), tee, true);
  auto clockAt = [&](std::int64_t ms) { return StreamValue{"A", 0.0, 0, t0 + ms * kMsNs}; };

  // Thread A, tick @105 ms: the book moves to 1, then the clock.
  store.setAt("B", "x", 10.0, t0 + 100 * kMsNs);
  book->at(t0 + 105 * kMsNs, 1.0);
  if (auto d = timer->bindAtClock(clockAt(105))) d();
  // Thread A, tick @61 s: the book moves first (the NEXT bar's state) ...
  book->at(t0 + 61'000 * kMsNs, 999.0);
  // ... thread B interleaves a late write @103 ms: the watcher re-takes bar 0 ...
  store.setAt("B", "x", 13.0, t0 + 103 * kMsNs);
  // ... and thread A's clock value closes bar 0.
  if (auto d = timer->bindAtClock(clockAt(61'000))) d();

  std::map<std::string, double> bar0;
  for (const auto& [s, v] : cap->got) bar0[s] = v;   // the last view handed on
  timer->shutdown();
  AtomicProviderRegistry::forgetNamespaceForTest(ns);
  return bar0;
}

} // namespace

TEST(AsOfProvider, AnIntervalReTakeReadsTheProviderAsOfTheBarNotTheNextTick) {
  const auto bar0 = reTakeBar0<Interval>(/*withAsOf=*/true);
  EXPECT_EQ(bar0.at("B"), 13.0) << "the late write is re-taken into the open bar";
  EXPECT_EQ(bar0.at("A"), 1.0) << "bar 0 (last event 105 ms) read the book from the 61 s tick";
}

TEST(AsOfProvider, ABucketTimeReTakeReadsTheProviderAsOfTheBarNotTheNextTick) {
  const auto bar0 = reTakeBar0<BucketTime>(/*withAsOf=*/true);
  EXPECT_EQ(bar0.at("B"), 13.0) << "the late write is re-taken into the open bar";
  EXPECT_EQ(bar0.at("A"), 1.0) << "bar 0 (last event 105 ms) read the book from the 61 s tick";
}

// The controls: the same interleaving through a provider with no as-of
// resolve reads the next tick's book under both timers — the window this
// ticket closes for a provider that implements it, and the documented
// behaviour of one that does not.
TEST(AsOfProvider, APlainProviderOnAReTakeStillReadsTheNextTick_BothTimers) {
  EXPECT_EQ(reTakeBar0<Interval>(/*withAsOf=*/false).at("A"), 999.0);
  EXPECT_EQ(reTakeBar0<BucketTime>(/*withAsOf=*/false).at("A"), 999.0);
}

// The registry contract on its own.
TEST(AsOfProvider, RegistryResolvesAsOfOnlyWithATimeAndAnAsOfResolve) {
  const std::string ns = uniqueNs();
  const std::string key = ns + ".depth";
  {
    TestProvider prov(ns, /*withAsOf=*/true, /*plainValue=*/7.0);
    EXPECT_TRUE(AtomicProviderRegistry::hasAsOf(ns));
    EXPECT_EQ(AtomicProviderRegistry::tryResolve("BTC", key), 7.0);
    EXPECT_EQ(AtomicProviderRegistry::tryResolveAsOf("BTC", key, 0), 7.0)
        << "an untimed read is the plain resolve";
    EXPECT_EQ(AtomicProviderRegistry::tryResolveAsOf("BTC", key, (kT0Ms + 5'000) * kMsNs),
              5'000.0);
    EXPECT_EQ(prov.asOfMs(), (std::vector<std::int64_t>{5'000}));
  }
  {
    TestProvider prov(ns, /*withAsOf=*/false, /*plainValue=*/3.0);
    EXPECT_EQ(AtomicProviderRegistry::tryResolveAsOf("BTC", key, (kT0Ms + 5'000) * kMsNs),
              3.0)
        << "a provider without the as-of overload answers as before";
  }
  // Replacing a namespace replaces both resolves: no as-of resolve survives.
  AtomicProviderRegistry::registerNamespace(
      ns, [](const std::string&, const std::string&) { return 1.0; },
      [](const std::string&, const std::string&, std::int64_t) { return 2.0; },
      engine::ComponentFillFn{});
  EXPECT_TRUE(AtomicProviderRegistry::hasAsOf(ns));
  AtomicProviderRegistry::registerNamespace(
      ns, [](const std::string&, const std::string&) { return 4.0; });
  EXPECT_FALSE(AtomicProviderRegistry::hasAsOf(ns));
  EXPECT_EQ(AtomicProviderRegistry::tryResolveAsOf("BTC", key, kT0Ms * kMsNs), 4.0);
  // A throwing as-of resolve (a time older than it keeps) is a miss, never
  // the plain resolve's newer answer.
  AtomicProviderRegistry::registerNamespace(
      ns, [](const std::string&, const std::string&) { return 4.0; },
      [](const std::string&, const std::string&, std::int64_t) -> double {
        throw std::out_of_range("older than kept");
      },
      engine::ComponentFillFn{});
  EXPECT_FALSE(AtomicProviderRegistry::tryResolveAsOf("BTC", key, kT0Ms * kMsNs).has_value());
  // `{}` as the third argument still means "no fill declaration", unambiguously.
  AtomicProviderRegistry::registerNamespace(
      ns, [](const std::string&, const std::string&) { return 5.0; }, {});
  EXPECT_FALSE(AtomicProviderRegistry::hasAsOf(ns));
  EXPECT_EQ(AtomicProviderRegistry::tryResolve("BTC", key), 5.0);
  AtomicProviderRegistry::forgetNamespaceForTest(ns);
  EXPECT_FALSE(AtomicProviderRegistry::tryResolveAsOf("BTC", key, kT0Ms * kMsNs).has_value());
}
