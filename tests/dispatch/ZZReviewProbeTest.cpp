#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <variant>
#include <vector>
using namespace krn;
namespace {
constexpr std::int64_t kMsNs=1'000'000, kT0Ms=1'789'862'400'000LL, kMinMs=60'000, kStepMs=15'000, kSpanMs=10*kMinMs;
double pxAt(std::int64_t t){return 100.0+double(t/kStepMs);}
double qtyAt(std::int64_t t){return 5000.0+double(t/kStepMs);}
struct Out{double v; std::int64_t b; std::int64_t e; std::string sym;};
class Sink final: public INode{
public:
  std::atomic<bool> stopped{false}; std::atomic<int> shutdowns{0};
  void onValue(const StreamValue& sv) override { if(stopped) return; std::lock_guard<std::mutex> lk(mx);
    const double* d=std::get_if<double>(&sv.value); out.push_back({d?*d:-1,sv.bucketStartMs,sv.eventTimeNs,sv.symbol}); }
  void shutdown() noexcept override { stopped=true; ++shutdowns; }
  std::mutex mx; std::vector<Out> out;
};
struct R{std::vector<Out> out; std::string err; int shutdownsAtBuild=0;};
R run(const char* json){
  R r; AtomicStore store; Dispatcher disp(nullptr,&store); tree::Deps deps; deps.store=&store; deps.dispatcher=&disp;
  rapidjson::Document d; d.Parse(json); EXPECT_FALSE(d.HasParseError());
  auto sink=std::make_shared<Sink>(); tree::BuiltChain chain;
  try{ chain=tree::buildForRequest(d,deps,sink);}catch(const std::exception& ex){r.err=ex.what(); return r;}
  r.shutdownsAtBuild=sink->shutdowns.load();
  for(std::int64_t t=0;t<=kSpanMs;t+=kStepMs){
    auto p=std::make_shared<rapidjson::Document>(); p->SetObject();
    p->AddMember("px",pxAt(t),p->GetAllocator()); p->AddMember("qty",qtyAt(t),p->GetAllocator());
    Event ev; ev.symbol="BTC"; ev.payload=p; ev.eventTimeNs=(kT0Ms+t)*kMsNs; disp.onTick(ev);}
  for(auto& n:chain.keepAlive) if(n) n->shutdown(); if(chain.head) chain.head->shutdown();
  std::lock_guard<std::mutex> lk(sink->mx); r.out=sink->out; return r;
}
void dump(const R& r){ for(auto& o:r.out) printf("  v=%g bucket=%lld evt=%lld\n",o.v,(long long)((o.b?o.b-kT0Ms:0)),(long long)(o.e/kMsNs-kT0Ms)); }
}
// D1: the probe shuts down the REAL downstream (Let with a doubly-referenced binding).
TEST(ZZReview, ProbeShutsDownRealDownstream){
  R r=run(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"GroupSplit","child":{"type":"Let","bindings":{"a":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      "body":{"type":"Tee","outputs":[{"type":"Ref","name":"a"},{"type":"Ref","name":"a"}]}}}})");
  ASSERT_TRUE(r.err.empty())<<r.err;
  EXPECT_EQ(r.shutdownsAtBuild,0)<<"downstream shut down during BUILD";
  EXPECT_FALSE(r.out.empty())<<"request emits nothing";
  printf("outs=%zu shutdownsAtBuild=%d\n",r.out.size(),r.shutdownsAtBuild);
}
// D2: false positive — Listener-led Chain inside a GroupSplit whose child is only materialized.
TEST(ZZReview, FPGroupSplitMaterializedListenerChain){
  R r=run(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"GroupSplit","child":{"type":"Chain","stages":[
      {"type":"Listener","streamKey":"BTC","field":"px"},{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}}})");
  EXPECT_TRUE(r.err.empty())<<r.err; printf("outs=%zu\n",r.out.size()); 
}
// D2b: false positive — canonical Listener->AtomicAccessor as a self-clocked fan-in input under a timer.
TEST(ZZReview, FPFanInSelfClockedInput){
  R r=run(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"px"},{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}})");
  EXPECT_TRUE(r.err.empty())<<r.err; printf("outs=%zu\n",r.out.size());
}
// D3: false negatives — a reader fed by another reader under / after a timer.
TEST(ZZReview, FNChainAccessorAccessor){
  R r=run(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Chain","stages":[
      {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}})");
  EXPECT_FALSE(r.err.empty())<<"built"; dump(r);
}
TEST(ZZReview, FNReaderAfterTimer){
  R r=run(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Chain","stages":[{"type":"BucketTime","ms":60000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})");
  EXPECT_FALSE(r.err.empty())<<"built"; dump(r);
}
TEST(ZZReview, FNFanInThenReader){
  R r=run(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Chain","stages":[
      {"type":"Aggregate","arity":1,"inputs":[{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]},
      {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}})");
  printf("err=%s\n",r.err.c_str()); dump(r);
}

TEST(ZZReview, FPPackSelfClockedField){
  R r=run(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{
      "c":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
      "q":{"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"px"},{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}}}})");
  EXPECT_TRUE(r.err.empty())<<r.err; printf("outs=%zu\n",r.out.size());
}
TEST(ZZReview, FPLetSelfClockedBinding){
  R r=run(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"Let","bindings":{
      "q":{"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"px"},{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}},
      "body":{"type":"Ref","name":"q"}}}})");
  EXPECT_TRUE(r.err.empty())<<r.err; printf("outs=%zu\n",r.out.size());
}
TEST(ZZReview, SplitNestedTimerNowRefused){
  R r=run(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"child":{"type":"GroupSplit","child":{"type":"BucketTime","ms":300000,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}}})");
  printf("err=%s outs=%zu\n",r.err.substr(0,120).c_str(),r.out.size()); dump(r);
}
