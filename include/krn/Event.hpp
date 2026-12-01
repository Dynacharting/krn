#pragma once

#include <cstdint>
#include <string>
#include <memory>               // for shared_ptr
#include <rapidjson/document.h>

namespace krn {
// Canonical ingress event — connector-agnostic.
//   symbol    : stream key (e.g. "AAPL"). The engine stores this verbatim and
//               never interprets it; connectors choose the key convention.
//   payload   : full JSON DOM, shared-ptr-owned so slow subscribers don't copy.
//   type      : event-type name used by Dispatcher to route to matching
//               IEventComputer implementations. Trails the legacy fields so
//               existing `Event{sym, payload}` positional constructions keep
//               working and implicitly pick up the default "tick" type.
//   eventTimeNs : the event's own timestamp, epoch nanoseconds (ENC-1760,
//               chart-fill SPEC D-f). Set by the connector that knows where its
//               feed carries time; the engine never looks inside `payload` for
//               one. Stamped onto every value this event produces
//               (`StreamValue::eventTimeNs`). 0 = the source supplied none.
struct Event {
  std::string                          symbol;
  std::shared_ptr<rapidjson::Document> payload;
  std::string                          type { "tick" };
  std::int64_t                         eventTimeNs { 0 };
};
} // namespace krn
