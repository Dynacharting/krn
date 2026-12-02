// ENC-1605 — a record of an event type other than "tick" reaches the computer
// registered for that type, with no engine change.
//
// Design: specs/2026-10-15-gma-engine-purity/SPEC.md D1, D4.
//
// `onRecord` used to route every record to the hard-wired "tick" type, which
// is the market plugin's event name: a connector with its own record type had
// no way to reach its own computer. The three-argument `onRecord` carries the
// type exactly as `Event::type` does on the JSON path.
//
// Each routing test is self-controlling: a computer for the OTHER type is live
// on the same Dispatcher (shown to run on its own type's record) and must not
// see this type's records, so "my computer ran" cannot be satisfied by a path
// that simply runs every computer.
//
// THIS FILE WRITES THE PROCESS-GLOBAL EventComputerRegistry, so every type
// name it registers comes from `uniqueType()` (ENC-1102): `--gtest_repeat`
// re-runs these bodies in the same process.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "../support/ScopedComputerRegistrations.hpp"
#include "krn/engine/FieldSource.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/engine/SymbolTable.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

using namespace krn;

namespace {

constexpr char kTicker[] = "CHAIN";

std::string uniqueType(const char* tag) {
  static std::atomic<int> counter{0};
  return std::string("enc1605.") + tag + "." + std::to_string(counter.fetch_add(1));
}

// One record's fields, with no record type behind them — the engine sees only
// a FieldSource, which is the point.
class OneField final : public engine::FieldSource {
public:
  explicit OneField(double v) : v_(v) {}
  bool isObject() const noexcept override { return true; }
  std::size_t fieldCountHint() const noexcept override { return 1; }
  bool has(const std::string& name) const override { return name == "hashrate"; }
  bool tryGetNumber(const std::string& name, double& out) const override {
    if (name != "hashrate") return false;
    out = v_;
    return true;
  }
  bool tryGetUint64(const std::string&, std::uint64_t&) const override { return false; }
  void forEachNumber(engine::NumericFieldSink& sink) const override {
    sink.field("hashrate", v_);
  }
private:
  double v_;
};

struct Seen {
  std::mutex               mx;
  std::vector<std::string> symbols;
  std::vector<double>      values;
  std::size_t size() {
    std::lock_guard<std::mutex> lk(mx);
    return symbols.size();
  }
};

// Records what it was handed, under the type it was built for.
class Probe final : public engine::IEventComputer {
public:
  Probe(std::string type, Seen* seen) : type_(std::move(type)), seen_(seen) {}
  std::string_view eventType() const override { return type_; }
  void compute(const std::string& symbol, const engine::FieldSource& fields,
               engine::ComputeContext&) override {
    double v = 0;
    const bool ok = fields.tryGetNumber("hashrate", v);
    std::lock_guard<std::mutex> lk(seen_->mx);
    seen_->symbols.push_back(symbol);
    seen_->values.push_back(ok ? v : -1.0);
  }
private:
  std::string type_;
  Seen*       seen_;
};

struct Rig {
  Rig() : pool(1), disp(&pool, &store, cfg()) {
    symbols.intern("ZZ-PAD");   // kTicker is not id 1 by luck
    id = symbols.intern(kTicker);
    disp.setSymbolTable(&symbols);
  }
  static util::Config cfg() {
    util::Config c;
    c.threadPoolSize = 1;
    return c;
  }
  rt::ThreadPool    pool;
  AtomicStore       store;
  data::SymbolTable symbols;
  data::SymbolId    id = 0;
  Dispatcher        disp;
};

}  // namespace

// The acceptance criterion, through the path a connector actually uses: a
// factory registered on the process-global EventComputerRegistry under the
// connector's own type name. Nothing in the engine names that type.
TEST(RecordEventTypeTest, ATypedRecordReachesTheRegistryComputerForItsType) {
  testsupport::ScopedComputerRegistrations scope;   // ENC-1843
  const std::string mine  = uniqueType("onchain");
  const std::string other = uniqueType("other");
  Seen seenMine, seenOther;
  engine::EventComputerRegistry::registerFactory(mine, [&seenMine, mine] {
    return std::make_unique<Probe>(mine, &seenMine);
  });
  engine::EventComputerRegistry::registerFactory(other, [&seenOther, other] {
    return std::make_unique<Probe>(other, &seenOther);
  });

  Rig rig;
  // Instantiate the OTHER type's computer first: the Dispatcher builds a
  // type's computers lazily, on that type's first event, so without this the
  // `other` Probe would not exist and "it saw nothing" could not fail.
  rig.disp.onRecord(rig.id, other, OneField(1.0));
  rig.pool.drain();
  ASSERT_EQ(seenOther.size(), 1u) << "control: the other type's computer never ran";

  rig.disp.onRecord(rig.id, mine, OneField(512.5));
  rig.disp.onRecord(rig.id, mine, OneField(513.0));
  rig.pool.drain();

  ASSERT_EQ(seenMine.size(), 2u) << "the record never reached its type's computer";
  EXPECT_EQ(seenMine.symbols[0], kTicker);
  EXPECT_EQ(seenMine.values[0], 512.5);
  EXPECT_EQ(seenMine.values[1], 513.0);
  EXPECT_EQ(seenOther.size(), 1u) << "a record reached a computer of another type";
}

// The same through `addComputer`, plus the control that pins what the
// two-argument form does: it still routes to "tick" (the `Event::type`
// default), so an untyped record does NOT reach a computer of another type.
TEST(RecordEventTypeTest, UntypedRecordStillRoutesToTheEventTypeDefault) {
  const std::string mine = uniqueType("added");
  Seen seenMine, seenTick;

  Rig rig;
  rig.disp.addComputer(std::make_unique<Probe>(mine, &seenMine));
  rig.disp.addComputer(
      std::make_unique<Probe>(Dispatcher::recordEventType(), &seenTick));

  rig.disp.onRecord(rig.id, OneField(1.0));           // untyped -> "tick"
  rig.disp.onRecord(rig.id, mine, OneField(2.0));     // typed
  rig.pool.drain();

  ASSERT_EQ(seenTick.size(), 1u);
  EXPECT_EQ(seenTick.values[0], 1.0);
  ASSERT_EQ(seenMine.size(), 1u);
  EXPECT_EQ(seenMine.values[0], 2.0);

  // The untyped default and `Event::type`'s default must be one value.
  EXPECT_EQ(Dispatcher::recordEventType(), Event{}.type);
}

// A typed record is refused exactly like an untyped one when its symbol does
// not resolve: the refusal sits on the typed path, not only the delegator.
TEST(RecordEventTypeTest, ATypedRecordWithAnUnresolvableSymbolIsRefused) {
  const std::string mine = uniqueType("refused");
  Seen seenMine;

  Rig rig;
  rig.disp.addComputer(std::make_unique<Probe>(mine, &seenMine));
  rig.disp.onRecord(99'999, mine, OneField(3.0));
  rig.disp.onRecord(data::kInvalidSymbolId, mine, OneField(3.0));
  rig.pool.drain();
  EXPECT_EQ(seenMine.size(), 0u);

  // Positive control: the same rig does deliver a resolvable typed record.
  rig.disp.onRecord(rig.id, mine, OneField(4.0));
  rig.pool.drain();
  EXPECT_EQ(seenMine.size(), 1u);
}
