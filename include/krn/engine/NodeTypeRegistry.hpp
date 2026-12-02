#pragma once
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <rapidjson/document.h>
#include "krn/KeyFlow.hpp"
#include "krn/OutputKey.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/FillDeclaration.hpp"
#include "krn/nodes/INode.hpp"

namespace krn::engine {

// ENC-1764: a node type's fill declaration (`krn/engine/FillDeclaration.hpp`).
// A function of the node's own JSON spec, because a node's depth usually is
// (a window's period), and of the engine config.
using NodeFillFn = std::function<FillDeclaration(const rapidjson::Value& spec,
                                                 const util::Config&     cfg)>;

// Factory signature for pipeline nodes discovered in JSON specs.
// Connectors may register custom node types; engine registers its built-ins.
using NodeBuilderFn = std::function<std::shared_ptr<INode>(
    const rapidjson::Value& spec,
    const std::string&      defaultStreamKey,
    const tree::Deps&       deps,
    std::shared_ptr<INode>  downstream)>;

// ENC-1763: a node type's output-key declaration (krn/OutputKey.hpp), a
// function of the node's own JSON spec. It may throw on a spec it cannot
// read; the build refuses the request with that message.
using NodeOutputKeysFn =
    std::function<std::vector<OutputKey>(const rapidjson::Value& spec)>;

// ENC-1763: how keys pass through a COMBINATOR — a node type with sub-nodes
// (krn/KeyFlow.hpp). Given the node's spec, the keys arriving at its input
// and its path, it returns the keys leaving it, flowing and merging its
// sub-nodes through `ctx`.
using NodeKeyFlowFn = std::function<KeyFlowState(
    const rapidjson::Value& spec, const KeyFlowState& in, KeyFlowContext& ctx,
    const std::string& path)>;

class NodeTypeRegistry {
public:
  // Tag instance — see EventTypeRegistry::singleton() for rationale.
  static NodeTypeRegistry& singleton() {
    static NodeTypeRegistry s;
    return s;
  }

  static bool registerNodeType(std::string name, NodeBuilderFn fn) {
    std::lock_guard lk(mx());
    auto [it, ok] = map().emplace(std::move(name), std::move(fn));
    return ok;
  }

  static const NodeBuilderFn* find(std::string_view name) {
    std::lock_guard lk(mx());
    auto it = map().find(std::string(name));
    return it == map().end() ? nullptr : &it->second;
  }

  // ENC-1763 — chart-fill SPEC D-k. A node type that BUCKETS declares the
  // output keys a node of that type puts on its outputs, as a function of the
  // node's own JSON spec (a window's period is its key's grid). Register it
  // beside `registerNodeType`; either may come first. FIRST-WINS, like
  // `registerNodeType`: a plugin can no more replace a type's declared keys
  // than its builder, so the keys reported always belong to the builder that
  // runs. Returns false when `name` already had a declaration (or `fn` is
  // empty). A type with no declaration declares no keys.
  // `tree::resolveOutputKeys` reads these while walking a request, so a new
  // type needs this one call and no other change (SPEC P0).
  static bool declareOutputKeys(std::string name, NodeOutputKeysFn fn) {
    if (!fn) return false;
    std::lock_guard lk(mx());
    return keyDecls().emplace(std::move(name), std::move(fn)).second;
  }

  // A copy of the declaration, or an empty function when there is none.
  static NodeOutputKeysFn outputKeysDeclaration(std::string_view name) {
    std::lock_guard lk(mx());
    auto it = keyDecls().find(std::string(name));
    return it == keyDecls().end() ? NodeOutputKeysFn{} : it->second;
  }

  // ENC-1763 — a combinator declares how keys flow through it (see
  // krn/KeyFlow.hpp for the rule). First-wins, like the builder. A type with
  // a key flow is asked for it instead of its plain declaration; a type with
  // neither passes keys through.
  static bool declareKeyFlow(std::string name, NodeKeyFlowFn fn) {
    if (!fn) return false;
    std::lock_guard lk(mx());
    return keyFlows().emplace(std::move(name), std::move(fn)).second;
  }

  static NodeKeyFlowFn keyFlow(std::string_view name) {
    std::lock_guard lk(mx());
    auto it = keyFlows().find(std::string(name));
    return it == keyFlows().end() ? NodeKeyFlowFn{} : it->second;
  }

  static bool contains(std::string_view name) {
    std::lock_guard lk(mx());
    return map().count(std::string(name)) > 0;
  }

  static std::vector<std::string> names() {
    std::lock_guard lk(mx());
    std::vector<std::string> out;
    out.reserve(map().size());
    for (auto& kv : map()) out.push_back(kv.first);
    return out;
  }

  static void clear() {
    std::lock_guard lk(mx());
    map().clear();
<<<<<<< HEAD
    fills().clear();
  }

  // ENC-1764 — declare whether `name` is replayable and its history depth.
  // Independent of registerNodeType (either may come first). FIRST WINS, as
  // registerNodeType does, so the declaration that stands is the one written
  // beside the builder that stands; returns false when `name` was already
  // declared. A registered type with no declaration makes every tree
  // containing it unfillable.
  static bool declareFill(std::string name, NodeFillFn fn) {
    if (!fn) return false;
    std::lock_guard lk(mx());
    return fills().emplace(std::move(name), std::move(fn)).second;
  }
  static bool declareFill(std::string name, FillDeclaration decl) {
    return declareFill(std::move(name),
                [d = std::move(decl)](const rapidjson::Value&, const util::Config&) {
                  return d;
                });
  }

  // A copy of the declaration, or an empty function when there is none.
  static NodeFillFn fillDeclaration(std::string_view name) {
    std::lock_guard lk(mx());
    auto it = fills().find(std::string(name));
    return it == fills().end() ? NodeFillFn{} : it->second;
  }

private:
  static std::unordered_map<std::string, NodeFillFn>& fills() {
    static std::unordered_map<std::string, NodeFillFn> m;
=======
    keyDecls().clear();
    keyFlows().clear();
  }

private:
  static std::unordered_map<std::string, NodeKeyFlowFn>& keyFlows() {
    static std::unordered_map<std::string, NodeKeyFlowFn> m;
    return m;
  }
  static std::unordered_map<std::string, NodeOutputKeysFn>& keyDecls() {
    static std::unordered_map<std::string, NodeOutputKeysFn> m;
>>>>>>> origin/master
    return m;
  }
  static std::unordered_map<std::string, NodeBuilderFn>& map() {
    static std::unordered_map<std::string, NodeBuilderFn> m;
    return m;
  }
  static std::mutex& mx() {
    static std::mutex m;
    return m;
  }
};

} // namespace krn::engine
