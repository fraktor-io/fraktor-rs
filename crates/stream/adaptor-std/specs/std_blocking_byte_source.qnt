// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// BlockingByteSourcePort reads synchronously under an exclusive borrow. No callback
// can re-enter the source or remain in flight. Close releases the reader before
// returning, even if the caller never drops the source.
module std_blocking_byte_source {
  type Observation = { calls: int, drops: int, buffer: str, result: str }
  var s: Observation

  action init = s' = { calls: 0, drops: 0, buffer: "...", result: "new" }

  // The reader interrupts once, supplies a short chunk, denies a read,
  // then supplies the last byte before reaching EOF.
  action read = s' =
    if (s.drops == 1) { ...s, buffer: "...", result: "Closed: Stream closed" }
    else if (s.calls == 0) { ...s, calls: 2, buffer: "ab.", result: "2" }
    else if (s.calls == 2) { ...s, calls: 3, buffer: "...", result: "PermissionDenied: denied" }
    else if (s.calls == 3) { ...s, calls: 4, buffer: "c..", result: "1" }
    else { ...s, calls: s.calls + 1, buffer: "...", result: "0" }

  action close = s' = { ...s, drops: 1, buffer: "...", result: "closed" }
  action step = any { read, close }
  val invariant = all {
    s.calls != 1,
    s.drops == 1 implies (s.result == "closed" or s.result == "Closed: Stream closed"),
    s.result == "2" implies s.buffer == "ab.",
    s.result == "1" implies s.buffer == "c..",
    s.calls > 4 and s.drops == 0 implies s.result == "0",
  }

  run readTest = init.then(read).then(read).then(read).then(read).then(read)
    .then(close).then(close).then(read).expect(invariant)
  run earlyCloseTest = init.then(close).then(read).then(close).expect(s.calls == 0 and s.drops == 1)
}
