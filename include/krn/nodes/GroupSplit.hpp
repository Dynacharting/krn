#pragma once
#include <functional>
#include <memory>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include "krn/nodes/INode.hpp"

namespace krn {

// Fans an incoming StreamValue out to a per-key child node, constructed on first use.
//
// ENC-1822: `deliverToChild == false` is for a child whose head would hand an
// arriving value to a `Listener` (the Dispatcher drives a Listener; a value
// pushed into one is forwarded as if it were the Listener's own data). An
// incoming value then only names the key and materializes that key's child.
// Inside a join that value is the join's clock, and it must never land on a
// member's port (SPEC specs/2026-09-20-krn-join-correctness §5 Q1). The
// builder decides it from the child's JSON (`valueReachesAListener`).
class GroupSplit final : public INode {
public:
  using Factory = std::function<std::shared_ptr<INode>(const std::string& streamKey)>;

  explicit GroupSplit(Factory makeChild, bool deliverToChild = true);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

private:
  static constexpr std::size_t MAX_CHILDREN = 10000;
  mutable std::shared_mutex mx_;
  Factory makeChild_;
  const bool deliverToChild_;
  std::unordered_map<std::string, std::shared_ptr<INode>> children_;
  // ENC-1833: set by shutdown(); guarded by mx_. Once set, no child is built.
  bool stopping_{false};
};

} // namespace krn
