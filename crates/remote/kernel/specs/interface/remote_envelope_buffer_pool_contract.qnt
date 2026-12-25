// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Apache Pekko v2.0.0:
//   - EnvelopeBufferPool.scala:36-51 (`acquire` polls a buffer and clears it, or allocates one; never waits)
//   - EnvelopeBufferPool.scala:53-56 (`release` offers the buffer; a refused one is freed, and one that is not
//     the pool's own direct allocation is never reused; every buffer of this model is the pool's own)
//   - Codecs.scala:128,177 (the encoder acquires a buffer per message and releases it when encoding fails)
//   - ArteryTcpTransport.scala:226-235 (the TCP sink releases the buffer once its bytes are taken)
//   - DirectMemorySpec.scala:73,80 (sending more messages than a pool has buffers reuses them)
module remote_envelope_buffer_pool {
  // Buffers in the pool, buffers that callers hold by content, and buffers allocated and freed so far.
  type Pool = { idle: int, empty: int, filled: int, allocated: int, freed: int, sent: int, dropped: int }

  pure val MAXIMUM_BUFFERS = 2
  pure val MAXIMUM_HELD = 3

  var s: Pool
  // The rule that the replayed walks of a negative control break; "none" otherwise.
  var mutant: str

  action initWith(broken: str): bool = all {
    mutant' = broken,
    s' = { idle: 0, empty: 0, filled: 0, allocated: 0, freed: 0, sent: 0, dropped: 0 },
  }
  action init = initWith("none")
  action initKeepsContents = initWith("keepsContents")
  action initIgnoresTheMaximum = initWith("ignoresTheMaximum")
  action initPoolsTheAbandoned = initWith("poolsTheAbandoned")
  action initLosesTheBufferOfAFailure = initWith("losesTheBufferOfAFailure")

  pure def take(p: Pool): Pool =
    if (p.idle > 0) { ...p, idle: p.idle - 1 } else { ...p, allocated: p.allocated + 1 }

  pure def give(p: Pool, keepAll: bool): Pool =
    if (p.idle < MAXIMUM_BUFFERS or keepAll) { ...p, idle: p.idle + 1 } else { ...p, freed: p.freed + 1 }

  val held = s.empty + s.filled

  action acquire = all {
    mutant' = mutant,
    held < MAXIMUM_HELD,
    val taken = take(s)
    s' = if (mutant == "keepsContents" and s.idle > 0) { ...taken, filled: s.filled + 1 }
      else { ...taken, empty: s.empty + 1 },
  }

  // Writing more than a buffer has room for fails in Pekko and leaves the buffer as good as any other.
  action fill(overflows: bool): bool = all {
    mutant' = mutant,
    s.empty > 0,
    s' = { ...s, empty: s.empty - 1, filled: s.filled + 1 },
  }

  action releaseEmpty = all {
    mutant' = mutant,
    s.empty > 0,
    val given = give(s, mutant == "ignoresTheMaximum")
    s' = { ...given, empty: s.empty - 1 },
  }

  action releaseFilled = all {
    mutant' = mutant,
    s.filled > 0,
    val given = give(s, mutant == "ignoresTheMaximum")
    s' = { ...given, filled: s.filled - 1 },
  }

  // A caller that ends without releasing. The pool does not count the buffers it lends, so it allocates
  // another one when it needs one.
  action abandon = all {
    mutant' = mutant,
    s.filled > 0,
    s' = if (mutant == "poolsTheAbandoned") { ...s, filled: s.filled - 1, idle: s.idle + 1 }
      else { ...s, filled: s.filled - 1, freed: s.freed + 1 },
  }

  // A connection that shares the pool sends one message, or fails to serialize it.
  action send(fails: bool): bool = all {
    mutant' = mutant,
    val returned = give(take(s), mutant == "ignoresTheMaximum")
    s' = if (not(fails)) { ...returned, sent: s.sent + 1 }
      else if (mutant == "losesTheBufferOfAFailure")
        { ...returned, idle: returned.idle - 1, freed: returned.freed + 1, dropped: s.dropped + 1 }
      else { ...returned, dropped: s.dropped + 1 },
  }

  action step = {
    nondet fails = Set(false, true).oneOf()
    any { acquire, fill(fails), releaseEmpty, releaseFilled, abandon, send(fails) }
  }

  val keepsAtMostTheMaximum = 0 <= s.idle and s.idle <= MAXIMUM_BUFFERS
  val losesNoBuffer = s.allocated == s.idle + held + s.freed
  val countsAreNatural = s.empty >= 0 and s.filled >= 0 and s.freed >= 0
  // Only a third idle buffer or an abandoned one is ever freed, so sending alone allocates at most once.
  val sendingReuses = (held == 0 and s.freed == 0 and s.sent + s.dropped > 0) implies s.idle > 0
  val invariant = keepsAtMostTheMaximum and losesNoBuffer and countsAreNatural and sendingReuses

  run reuseClearsTest =
    init.then(acquire).then(fill(false)).then(releaseFilled).then(acquire)
      .expect(s.allocated == 1 and s.empty == 1 and s.filled == 0)
      .then(releaseEmpty).expect(s.idle == 1)

  run fullPoolFreesTest =
    init.then(acquire).then(acquire).then(acquire).expect(s.allocated == 3)
      .then(releaseEmpty).then(releaseEmpty).expect(s.idle == 2 and s.freed == 0)
      .then(releaseEmpty).expect(s.idle == 2 and s.freed == 1)

  run overfilledIsReusedTest =
    init.then(acquire).then(fill(true)).then(releaseFilled).then(acquire)
      .expect(s.allocated == 1 and s.empty == 1)

  run abandonedIsReplacedTest =
    init.then(acquire).then(fill(false)).then(abandon)
      .expect(s.idle == 0 and s.freed == 1)
      .then(acquire).expect(s.allocated == 2)

  run connectionReturnsEveryBufferTest =
    init.then(send(false)).then(send(true)).then(send(false))
      .expect(s.allocated == 1 and s.idle == 1 and s.sent == 2 and s.dropped == 1)
}
