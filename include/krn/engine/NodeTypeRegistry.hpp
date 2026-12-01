#pragma once
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <rapidjson/document.h>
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
