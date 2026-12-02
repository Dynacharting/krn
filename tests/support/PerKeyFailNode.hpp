#pragma once
// ENC-1867 — a test-only node type whose build fails for a per-key
// `GroupSplit` child but not for the split's build-time probe.
//
// The per-key path in `GroupSplit` (a child that throws when its key's first
// value arrives) is what the unwind tests need to drive. Since ENC-1863 a child
// that cannot build refuses the split at build, and since ENC-1867 so does the
// one builtin shape that used to build in the probe and fail per key (a pull
// read under store-write elision). No builtin shape reaches it any more, so
// these tests build it from a node they own.
//
// `"type":"TestPerKeyFail"` builds an inert node (it emits nothing) unless the
// build is against `PerKeyFail::store` — the request's real store; the probe
// builds on a sandbox store of its own — and, when `PerKeyFail::key` is set,
// for that key. Then it throws. Registered once per process; the builder reads
// the globals at build time, so `--gtest_repeat` finds it as it left it.

#include "krn/AtomicStore.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"

#include <atomic>
#include <memory>
#include <stdexcept>
#include <string>

namespace krn::testsupport {

struct PerKeyFail {
  static inline std::atomic<const AtomicStore*> store{nullptr};
  static inline std::string key;   // empty: every key

  // Arms the node for one test and disarms it on scope exit.
  struct Arm {
    Arm(const AtomicStore* s, std::string k) {
      ensureRegistered();
      key = std::move(k);
      store.store(s);
    }
    ~Arm() { store.store(nullptr); key.clear(); }
    Arm(const Arm&) = delete;
    Arm& operator=(const Arm&) = delete;
  };

  static void ensureRegistered() {
    static const bool once = [] {
      engine::NodeTypeRegistry::registerNodeType("TestPerKeyFail",
        [](const rapidjson::Value&, const std::string& streamKey,
           const tree::Deps& deps, std::shared_ptr<INode>) -> std::shared_ptr<INode> {
          if (deps.store && deps.store == store.load() &&
              (key.empty() || key == streamKey))
            throw std::runtime_error("TestPerKeyFail: per-key build fails for " + streamKey);
          return std::make_shared<Inert>();
        });
      return true;
    }();
    (void)once;
  }

private:
  class Inert final : public INode {
  public:
    void onValue(const StreamValue&) override {}
    void shutdown() noexcept override {}
  };
};

} // namespace krn::testsupport
