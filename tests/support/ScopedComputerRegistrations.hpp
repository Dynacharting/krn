#pragma once
// ENC-1843. `EventComputerRegistry` is process-global and has no per-entry
// removal, so a computer a test registers stays registered for every later
// test in the binary. Since ENC-1843 that is not harmless: a registered
// computer that does not declare `FillDeclaration::asOfWrites` makes every
// Dispatcher refuse an as-of lookback, i.e. every later `BucketTime` over a
// pull child fails to build, depending on test order. A test that registers a
// computer holds one of these: the registry keeps what it had (the test sees
// every computer it would have seen) and loses the test's own registrations
// when the scope ends.

#include "krn/engine/EventComputerRegistry.hpp"

#include <utility>

namespace krn::testsupport {

class ScopedComputerRegistrations {
public:
  ScopedComputerRegistrations()
    : saved_(engine::EventComputerRegistry::exchangeForTest({})) {
    engine::EventComputerRegistry::exchangeForTest(saved_);   // a copy back in
  }
  ~ScopedComputerRegistrations() {
    engine::EventComputerRegistry::exchangeForTest(std::move(saved_));
  }
  ScopedComputerRegistrations(const ScopedComputerRegistrations&) = delete;
  ScopedComputerRegistrations& operator=(const ScopedComputerRegistrations&) = delete;

private:
  engine::EventComputerRegistry::Table saved_;
};

} // namespace krn::testsupport
