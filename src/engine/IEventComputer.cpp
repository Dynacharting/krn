#include "krn/engine/IEventComputer.hpp"

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/engine/JsonFieldSource.hpp"

namespace krn::engine {

void ComputeContext::setAt(const std::string& streamKey, const std::string& field,
                           ArgType value) const {
  if (!store) return;
  store->setBatchAt(streamKey, {{field, std::move(value)}}, eventTimeNs,
                    deferredWatchers);
  // ENC-1839: the key is now a computer's, as warm as the computer writing it.
  if (dispatcher) dispatcher->noteComputerWrite(streamKey, field, eventTimeNs);
}

void ComputeContext::setVersions(
    const std::string& streamKey, const std::string& field,
    const std::vector<std::pair<std::int64_t, std::optional<ArgType>>>& versions) const {
  if (!store || versions.empty()) return;
  if (dispatcher) dispatcher->noteComputerWrite(streamKey, field, eventTimeNs);   // ENC-1839
  if (eventTimeNs == 0) {
    // Untimed, like an untimed raw field: the last value, in force at every
    // time. A last entry with no value writes nothing (nothing to remove
    // without a time to remove it at).
    if (versions.back().second)
      store->setBatchAt(streamKey, {{field, *versions.back().second}}, 0,
                        deferredWatchers);
    return;
  }
  store->setDerivedAt(streamKey, field, versions, eventTimeNs, deferredWatchers);
}

AsOfRetention ComputeContext::retention(const std::string& streamKey,
                                        const std::string& field) const {
  return store ? store->retention(streamKey, field) : AsOfRetention{};
}

// ENC-1900. See the header.
bool ComputeContext::isRead(const std::string& streamKey, const std::string& field) const {
  return (store && store->isKeyRead(streamKey, field)) ||
         (dispatcher && dispatcher->hasListener(streamKey, field));
}

// A sum of monotonic counters: it moves whenever any of them does.
std::uint64_t ComputeContext::readInterestGeneration() const noexcept {
  return (store ? store->readInterestGeneration() : 0) +
         (dispatcher ? dispatcher->listenerGeneration() : 0);
}

// The JSON DOM adapter. Lives in a .cpp so `IEventComputer.hpp` — which every
// connector includes — stays free of rapidjson.
void IEventComputer::computeEvent(const Event& e, ComputeContext& ctx) {
  // A null payload is an EMPTY field set, not a skipped call — see the
  // null-accepting JsonFieldSource ctor for why that distinction matters.
  const JsonFieldSource fields(e.payload.get());
  compute(e.symbol, fields, ctx);
}

} // namespace krn::engine
