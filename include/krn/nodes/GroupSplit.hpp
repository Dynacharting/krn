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
// ENC-1822: `deliverToChild == false` is for a child that carries its OWN
// clock (a `Listener` the Dispatcher drives). An incoming value then only
// names the key and materializes that key's child; it is not handed to the
// child, because the child's head would forward it on as if it were the
// child's own data — inside a join that puts the join's clock on a member's
// port (SPEC specs/2026-09-20-krn-join-correctness §5 Q1). The builder decides
// it from the child's JSON, with the same rule a join uses for its inputs.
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
};

} // namespace krn
