#include "krn/nodes/Field.hpp"
#include <variant>

namespace krn {

Field::Field(std::string name, std::shared_ptr<INode> downstream)
  : name_(std::move(name)), downstream_(std::move(downstream)) {}

void Field::onValue(const StreamValue& sv) {
  if (stopping_.load(std::memory_order_acquire)) return;

  std::shared_ptr<INode> ds;
  {
    std::lock_guard<std::mutex> lk(mx_);
    ds = downstream_;
  }
  if (!ds) return;

  const Record* rec = std::get_if<Record>(&sv.value);
  if (!rec) return;                          // not a record -> drop
  const ArgType* f = recordFind(*rec, name_);
  if (!f) return;                            // field absent -> drop

  // ENC-1280: carry the bar identity through unchanged — a projection does
  // not change which bucket the value belongs to (SPEC D9), nor any other key
  // it is for (ENC-1834).
  ds->onValue(StreamValue{sv.symbol, *f, sv.bucketStartMs, sv.eventTimeNs, 0, sv.keys,
                          sv.warm});   // ENC-1839: carries the bit
}

void Field::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
  std::lock_guard<std::mutex> lk(mx_);
  downstream_.reset();
}

} // namespace krn
