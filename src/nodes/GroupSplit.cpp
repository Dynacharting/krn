#include "krn/nodes/GroupSplit.hpp"
#include "krn/util/Logger.hpp"

namespace krn {

GroupSplit::GroupSplit(Factory makeChild, bool deliverToChild)
  : makeChild_(std::move(makeChild)), deliverToChild_(deliverToChild) {}

void GroupSplit::onValue(const StreamValue& sv) {
  if (!makeChild_) return;

  // Fast path: shared_lock for the common case (symbol already exists)
  std::shared_ptr<INode> child;
  {
    std::shared_lock lk(mx_);
    auto it = children_.find(sv.symbol);
    if (it != children_.end()) {
      child = it->second;
    }
  }

  // Slow path: upgrade to unique_lock for first-time symbol insertion
  if (!child) {
    std::unique_lock lk(mx_);
    // ENC-1833: a value queued before teardown can arrive after shutdown()
    // cleared children_. Building a child then would subscribe a Listener
    // nothing will ever shut down. The flag is read under the same exclusive
    // lock that builds children and that shutdown() sets it under, so no child
    // is built once shutdown() holds mx_. A child built just before that is in
    // children_ and is shut down by that same shutdown().
    if (stopping_) return;
    // Double-check under exclusive lock
    auto [it, inserted] = children_.emplace(sv.symbol, nullptr);
    if (inserted) {
      if (children_.size() > MAX_CHILDREN) {
        children_.erase(it);
        krn::util::logger().log(krn::util::LogLevel::Warn,
          "GroupSplit: max children reached",
          {{"symbol", sv.symbol}});
        return;
      }
      try {
        it->second = makeChild_(sv.symbol);
      } catch (...) {
        // If makeChild_ throws, remove the nullptr entry so the symbol
        // can be retried on the next call rather than being permanently null.
        children_.erase(it);
        throw;
      }
      if (!it->second) {
        children_.erase(it);
        return;
      }
    }
    child = it->second;
  }

  // ENC-1822: a self-clocked child was only to be materialized for this key.
  if (child && deliverToChild_) child->onValue(sv);
}

void GroupSplit::shutdown() noexcept {
  std::unique_lock lk(mx_);
  stopping_ = true;
  for (auto& [_, node] : children_) {
    if (node) node->shutdown();
  }
  children_.clear();
}

} // namespace krn
