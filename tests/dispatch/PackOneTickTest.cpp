// ENC-1996 — ONE INPUT TICK IS ONE UPDATE, also across separate Listeners.
//
// Nick's ruling (2026-12-06): "one complete copy per bar per tick" covers a
// Pack whose fields come from TWO SEPARATE LISTENERS that one tick updates
// together — the bid/ask quote. ENC-1939 / ENC-1988 grouped only a fan-out of
// ONE value (a Let's Tee) into a `DeliveryBatch`. Each Listener of a quote
// posted its own strand task, no batch spanned them, and `Pack{ask, bid}` sent
// a torn `{new ask, old bid}` before the whole record on every quote after the
// first: a quote that never existed.
//
// Every run goes through a real Dispatcher and the real `buildForRequest`, in
// each executor shape a request DAG can have: a pooled strand (one worker and
// four), the inline strand (`inlineDagDrive`) and no pool at all (fill).
#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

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

namespace {

enum class Exec { Pool1, Pool4, Inline, PoolLess };

const char* name(Exec e) {
  switch (e) {
    case Exec::Pool1:    return "pooled strand, 1 worker";
    case Exec::Pool4:    return "pooled strand, 4 workers";
    case Exec::Inline:   return "inline strand (inlineDagDrive)";
    case Exec::PoolLess: return "no pool";
  }
  return "?";
}

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    seen_.push_back(sv);
  }
  void shutdown() noexcept override {}
  std::vector<StreamValue> seen() const {
    std::lock_guard<std::mutex> lk(mx_);
    return seen_;
  }
private:
  mutable std::mutex       mx_;
  std::vector<StreamValue> seen_;
};

// "ask=1.02,bid=1" for a Record, the number for a double.
std::string show(const ArgType& v) {
  std::ostringstream os;
  if (auto d = std::get_if<double>(&v)) { os << *d; return os.str(); }
  if (auto r = std::get_if<Record>(&v)) {
    for (std::size_t k = 0; k < r->fields.size(); ++k) {
      if (k) os << ",";
      os << r->fields[k].name << "=" << show(r->fields[k].value.value);
    }
    return os.str();
  }
  return "?";
}

using Fields = std::vector<std::pair<std::string, double>>;

// Build `json` in executor shape `exec`, send `ticks` (each one Event on AAPL,
// event time i+1 ms), and return every value the terminal saw, rendered.
std::vector<std::string> run(Exec exec, const std::string& json,
                             const std::vector<Fields>& ticks) {
  std::shared_ptr<rt::ThreadPool> pool;
  auto prevPool = gThreadPool;
  if (exec == Exec::Pool1 || exec == Exec::Pool4) {
    pool        = std::make_shared<rt::ThreadPool>(exec == Exec::Pool1 ? 1 : 4);
    gThreadPool = pool;
  }
  util::Config cfg;
  cfg.inlineDagDrive = (exec == Exec::Inline);
  AtomicStore store;
  Dispatcher  disp(pool.get(), &store, cfg);
  tree::Deps  deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  deps.pool       = pool.get();
  auto sink = std::make_shared<Sink>();
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, sink);

  std::int64_t t = 0;
  for (const auto& fields : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    auto& al = payload->GetAllocator();
    for (const auto& [k, v] : fields) {
      rapidjson::Value key(k.c_str(), al);
      rapidjson::Value val(v);
      payload->AddMember(key, val, al);
    }
    Event ev;
    ev.symbol      = "AAPL";
    ev.payload     = payload;
    ev.eventTimeNs = ++t * 1'000'000;
    disp.onTick(ev);
  }
  if (pool) pool->drain();
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  if (pool) {
    pool->drain();
    pool->shutdown();
    gThreadPool = prevPool;
  }
  std::vector<std::string> out;
  for (const auto& sv : sink->seen()) out.push_back(show(sv.value));
  return out;
}

const char* kQuote = R"({
  "key":1,"streamKey":"AAPL","field":"lastPrice",
  "pipeline":[{"type":"Pack","fields":{
      "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
      "bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}}]
})";

const Exec kAll[] = {Exec::Pool1, Exec::Pool4, Exec::Inline, Exec::PoolLess};

// THE RULING. N quotes, each carrying both sides: exactly N records, record i
// being quote i whole. Before ENC-1996 every quote after the first sent
// {new ask, old bid} first (ask sorts before bid in the Dispatcher's field
// map), so the count was 2N-1.
TEST(PackOneTick, AQuoteThroughTwoListenersSendsOneWholeRecordPerTick) {
  std::vector<Fields> ticks;
  std::vector<std::string> want;
  for (int i = 0; i < 50; ++i) {
    const double bid = 1000 + i, ask = 1000.5 + i;
    ticks.push_back({{"bid", bid}, {"ask", ask}});
    std::ostringstream os;
    os << "ask=" << ask << ",bid=" << bid;
    want.push_back(os.str());
  }
  for (Exec e : kAll) {
    SCOPED_TRACE(name(e));
    EXPECT_EQ(run(e, kQuote, ticks), want)
        << "one tick carrying bid and ask must send ONE record, both sides new";
  }
}

// A tick that moves one side only still sends exactly one record, with the
// other side as it stands (combineLatest, unchanged).
TEST(PackOneTick, ATickMovingOneSideSendsOneRecord) {
  const std::vector<Fields> ticks = {
    {{"bid", 10}, {"ask", 11}},
    {{"bid", 12}},
    {{"ask", 13}},
    {{"bid", 14}, {"ask", 15}},
  };
  const std::vector<std::string> want = {
    "ask=11,bid=10", "ask=11,bid=12", "ask=13,bid=12", "ask=15,bid=14",
  };
  for (Exec e : kAll) {
    SCOPED_TRACE(name(e));
    EXPECT_EQ(run(e, kQuote, ticks), want);
  }
}

// One Listener, one field per tick: one record per tick, as before.
TEST(PackOneTick, ASingleListenerPackSendsOneRecordPerTick) {
  const char* json = R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "pipeline":[{"type":"Pack","fields":{
        "px":{"type":"Listener","streamKey":"AAPL","field":"lastPrice"}}}]
  })";
  const std::vector<Fields> ticks = {{{"lastPrice", 1}}, {{"lastPrice", 2}}, {{"lastPrice", 3}}};
  const std::vector<std::string> want = {"px=1", "px=2", "px=3"};
  for (Exec e : kAll) {
    SCOPED_TRACE(name(e));
    EXPECT_EQ(run(e, json, ticks), want);
  }
}

// A plain (non-joining) request still sends one value per tick, in tick order.
TEST(PackOneTick, AListenerWithoutAJoinIsUnchanged) {
  const char* json = R"({"key":1,"streamKey":"AAPL","field":"lastPrice"})";
  const std::vector<Fields> ticks = {{{"lastPrice", 1}, {"bid", 9}},
                                     {{"lastPrice", 2}}, {{"lastPrice", 3}}};
  const std::vector<std::string> want = {"1", "2", "3"};
  for (Exec e : kAll) {
    SCOPED_TRACE(name(e));
    EXPECT_EQ(run(e, json, ticks), want);
  }
}

// The quote joined with a Listener on a third field of the same tick, through
// a Let's Tee as well: still one record per tick, every field new.
TEST(PackOneTick, ThreeListenersAndATeeStillSendOneRecordPerTick) {
  const char* json = R"({
    "key":1,"streamKey":"AAPL","field":"lastPrice",
    "node":{"type":"Let",
      "bindings":{"b":{"type":"Listener","streamKey":"AAPL","field":"bid"}},
      "body":{"type":"Pack","fields":{
        "ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},
        "bid":{"type":"Ref","name":"b"},
        "bid2":{"type":"Ref","name":"b"},
        "last":{"type":"Listener","streamKey":"AAPL","field":"lastPrice"}}}}
  })";
  const std::vector<Fields> ticks = {
    {{"bid", 1}, {"ask", 2}, {"lastPrice", 3}},
    {{"bid", 4}, {"ask", 5}, {"lastPrice", 6}},
    {{"bid", 7}, {"ask", 8}, {"lastPrice", 9}},
  };
  const std::vector<std::string> want = {
    "ask=2,bid=1,bid2=1,last=3",
    "ask=5,bid=4,bid2=4,last=6",
    "ask=8,bid=7,bid2=7,last=9",
  };
  for (Exec e : kAll) {
    SCOPED_TRACE(name(e));
    EXPECT_EQ(run(e, json, ticks), want);
  }
}

} // namespace
