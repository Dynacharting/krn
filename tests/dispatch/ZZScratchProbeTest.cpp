#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Listener.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/rt/Strand.hpp"
#include "krn/util/Config.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <atomic>
#include <chrono>
#include <iostream>
#include <mutex>
#include <sstream>
#include <thread>
using namespace krn;
namespace {
enum class Exec { Pool1, Pool4, Inline, PoolLess };
const char* name(Exec e) { switch (e) { case Exec::Pool1: return "pool1"; case Exec::Pool4: return "pool4"; case Exec::Inline: return "inline"; default: return "poolless"; } }
class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override { std::lock_guard<std::mutex> lk(mx_); seen_.push_back(sv); }
  void shutdown() noexcept override {}
  std::vector<StreamValue> seen() const { std::lock_guard<std::mutex> lk(mx_); return seen_; }
  mutable std::mutex mx_; std::vector<StreamValue> seen_;
};
class Thrower final : public INode {
public:
  std::atomic<int> n{0};
  void onValue(const StreamValue&) override { ++n; throw std::runtime_error("boom"); }
  void shutdown() noexcept override {}
};
std::string show(const ArgType& v) {
  std::ostringstream os;
  if (auto d = std::get_if<double>(&v)) { os << *d; return os.str(); }
  if (auto r = std::get_if<Record>(&v)) {
    for (std::size_t k = 0; k < r->fields.size(); ++k) { if (k) os << ","; os << r->fields[k].name << "=" << show(r->fields[k].value.value); }
    return os.str();
  }
  return "?";
}
Event mk(const std::string& type, std::vector<std::pair<std::string,double>> f, std::int64_t t) {
  auto p = std::make_shared<rapidjson::Document>(); p->SetObject(); auto& al = p->GetAllocator();
  for (auto& [k, v] : f) { rapidjson::Value key(k.c_str(), al); p->AddMember(key, rapidjson::Value(v), al); }
  Event ev; ev.symbol = "AAPL"; ev.type = type; ev.payload = p; ev.eventTimeNs = t; return ev;
}
// A computer on "outer" that re-enters the dispatcher with an "inner" tick.
struct ReEnter final : engine::IEventComputer {
  std::string_view eventType() const override { return "outer"; }
  void compute(const std::string&, const engine::FieldSource&, engine::ComputeContext& ctx) override {
    ctx.dispatcher->onTick(mk("inner", {{"px", 100}}, ctx.eventTimeNs));
  }
};
// A computer on "tick" that pushes px=7 for the same tick.
struct Pusher final : engine::IEventComputer {
  std::string_view eventType() const override { return "tick"; }
  void compute(const std::string& s, const engine::FieldSource&, engine::ComputeContext& ctx) override {
    ctx.dispatcher->notifyListeners(s, "px", 7.0);
  }
};

struct Rig {
  std::shared_ptr<rt::ThreadPool> pool; std::shared_ptr<rt::ThreadPool> prev;
  AtomicStore store; std::unique_ptr<Dispatcher> disp; std::shared_ptr<Sink> sink = std::make_shared<Sink>();
  tree::BuiltChain chain;
  Rig(Exec e, const char* json, std::function<void(Dispatcher&)> pre = {}) {
    prev = gThreadPool;
    if (e == Exec::Pool1 || e == Exec::Pool4) { pool = std::make_shared<rt::ThreadPool>(e == Exec::Pool1 ? 1 : 4); gThreadPool = pool; }
    util::Config cfg; cfg.inlineDagDrive = (e == Exec::Inline);
    disp = std::make_unique<Dispatcher>(pool.get(), &store, cfg);
    if (pre) pre(*disp);
    tree::Deps deps; deps.store = &store; deps.dispatcher = disp.get(); deps.pool = pool.get();
    rapidjson::Document d; d.Parse(json);
    chain = tree::buildForRequest(d, deps, sink);
  }
  std::vector<std::string> finish() {
    if (pool) pool->drain();
    for (auto& n : chain.keepAlive) if (n) n->shutdown();
    if (chain.head) chain.head->shutdown();
    if (pool) { pool->drain(); pool->shutdown(); gThreadPool = prev; }
    std::vector<std::string> out; for (auto& sv : sink->seen()) out.push_back(show(sv.value)); return out;
  }
};
const char* kPx = R"({"key":1,"streamKey":"AAPL","field":"px","pipeline":[{"type":"Pack","fields":{"px":{"type":"Listener","streamKey":"AAPL","field":"px"}}}]})";
const char* kPxPlain = R"({"key":1,"streamKey":"AAPL","field":"px"})";
const char* kQuote = R"({"key":1,"streamKey":"AAPL","field":"lastPrice","pipeline":[{"type":"Pack","fields":{"ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},"bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}}]})";
const Exec kAll[] = {Exec::Pool1, Exec::Pool4, Exec::Inline, Exec::PoolLess};
std::string join(const std::vector<std::string>& v) { std::string s; for (auto& x : v) s += "[" + x + "]"; return s; }

TEST(ZZProbe, NestedIngestSingleListenerPack) {
  for (Exec e : kAll) {
    Rig r(e, kPx, [](Dispatcher& d) { d.addComputer(std::make_unique<ReEnter>()); });
    r.disp->onTick(mk("outer", {{"px", 1}}, 1'000'000));
    r.disp->onTick(mk("outer", {{"px", 2}}, 2'000'000));
    std::cout << "NESTED pack " << name(e) << ": " << join(r.finish()) << "\n";
  }
  for (Exec e : kAll) {
    Rig r(e, kPxPlain, [](Dispatcher& d) { d.addComputer(std::make_unique<ReEnter>()); });
    r.disp->onTick(mk("outer", {{"px", 1}}, 1'000'000));
    r.disp->onTick(mk("outer", {{"px", 2}}, 2'000'000));
    std::cout << "NESTED plain " << name(e) << ": " << join(r.finish()) << "\n";
  }
}
TEST(ZZProbe, PushAndRawSameFieldSingleListenerPack) {
  for (Exec e : kAll) {
    Rig r(e, kPx, [](Dispatcher& d) { d.addComputer(std::make_unique<Pusher>()); });
    r.disp->onTick(mk("tick", {{"px", 1}}, 1'000'000));
    r.disp->onTick(mk("tick", {{"px", 2}}, 2'000'000));
    std::cout << "PUSH+RAW pack " << name(e) << ": " << join(r.finish()) << "\n";
  }
}
TEST(ZZProbe, ThrowingDeliveryDropsSiblingDelivery) {
  for (int inl = 0; inl < 2; ++inl) {
    auto pool = inl ? nullptr : std::make_shared<rt::ThreadPool>(1);
    AtomicStore store; Dispatcher disp(pool.get(), &store, util::Config{});
    auto strand = inl ? rt::Strand::makeInline() : std::make_shared<rt::Strand>(pool.get());
    auto thr = std::make_shared<Thrower>(); auto sink = std::make_shared<Sink>();
    auto la = nodes::Listener::Create("AAPL", "ask", thr, pool.get(), &disp, strand).value();
    auto lb = nodes::Listener::Create("AAPL", "bid", sink, pool.get(), &disp, strand).value();
    for (int i = 0; i < 3; ++i) disp.onTick(mk("tick", {{"ask", 1.0 + i}, {"bid", 0.5 + i}}, (i + 1) * 1'000'000));
    if (pool) pool->drain();
    std::cout << "THROW " << (inl ? "inline" : "pool1") << ": thrower calls=" << thr->n << " sink got=" << sink->seen().size() << " (expected 3)\n";
    EXPECT_EQ(sink->seen().size(), 3u);
    la->shutdown(); lb->shutdown();
    if (pool) { pool->drain(); pool->shutdown(); }
  }
}
TEST(ZZProbe, TwoIngressThreadsNoTornQuote) {
  for (Exec e : {Exec::Pool1, Exec::Pool4}) {
    Rig r(e, kQuote);
    auto worker = [&](int base) { for (int i = 0; i < 2000; ++i) { double b = base + i; r.disp->onTick(mk("tick", {{"bid", b}, {"ask", b + 0.5}}, 1)); } };
    std::thread t1(worker, 0), t2(worker, 100000); t1.join(); t2.join();
    auto out = r.finish(); int torn = 0;
    for (auto& s : out) { double a, b; if (sscanf(s.c_str(), "ask=%lf,bid=%lf", &a, &b) == 2 && a != b + 0.5) ++torn; }
    std::cout << "TWOTHREAD " << name(e) << ": records=" << out.size() << " torn=" << torn << "\n";
  }
}
TEST(ZZProbe, Perf) {
  for (Exec e : kAll) {
    Rig r(e, kQuote);
    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < 200000; ++i) r.disp->onTick(mk("tick", {{"bid", double(i)}, {"ask", i + 0.5}}, (i + 1) * 1000LL));
    if (r.pool) r.pool->drain();
    auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    auto n = r.finish().size();
    std::cout << "PERF " << name(e) << ": " << ms << " ms, records=" << n << "\n";
  }
}
} // namespace
