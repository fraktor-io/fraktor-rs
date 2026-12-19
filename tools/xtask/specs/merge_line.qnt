// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module merge_line {
  // One open, same-repository PR in stage 2. Each observation is a fresh
  // reconciliation. An arm is an auto-merge intent pinned to the event head.
  var complete: bool
  var contexts: int
  var threads: int
  var unresolved: int
  var eligible: bool
  var armed: bool
  var arm: bool

  type Snapshot = {
    readable: bool, firstHead: int, nextHead: int, finalHead: int,
    total: int, remaining: int, secondThreadPage: bool,
    conflict: bool, held: bool, openCount: int, prior: bool
  }

  pure val clear = {
    readable: true, firstHead: 1, nextHead: 1, finalHead: 1,
    total: 108, remaining: 8, secondThreadPage: true,
    conflict: false, held: false, openCount: 0, prior: false
  }

  // The first check page has 100 entries. The first thread page has 100
  // resolved threads. A separate model covers changes during the second read.
  pure def consistent(s: Snapshot): bool = and {
    s.readable,
    s.firstHead == 1,
    s.nextHead == s.firstHead,
    s.finalHead == s.firstHead,
    s.total == 100 + s.remaining,
    s.secondThreadPage
  }

  action capture(s: Snapshot): bool = {
    val valid = consistent(s)
    val ready = valid and not(s.conflict) and not(s.held)
    all {
      complete' = valid,
      contexts' = (if (valid) s.total else 0),
      threads' = (if (valid) 101 else 0),
      unresolved' = (if (valid) s.openCount else 0),
      eligible' = ready,
      armed' = s.prior,
      arm' = (ready and s.openCount == 0 and not(s.prior))
    }
  }

  action init = capture({ ...clear, readable: false })
  action restricted = capture({ ...clear, readable: false })
  action missingChecks = capture({ ...clear, remaining: 0 })
  action missingThreads = capture({ ...clear, secondThreadPage: false })
  action stalePage = capture({ ...clear, nextHead: 2 })
  action staleHead = capture({ ...clear, finalHead: 2 })
  action conflict = capture({ ...clear, conflict: true })
  action hold = capture({ ...clear, held: true })
  action reopened = capture({ ...clear, openCount: 1 })
  action resolved = capture(clear)
  action hundred = capture({ ...clear, total: 100, remaining: 0 })
  // The advisory check counts toward completeness but is never a required gate.
  action selfStatus = capture({ ...clear, total: 101, remaining: 1 })
  action duplicate = all {
    arm or armed,
    capture({ ...clear, total: contexts, remaining: contexts - 100, prior: true })
  }
  // A later event reloads the entire snapshot. No partial pages survive.
  action retry = all { not(complete), capture(clear) }
  action step = any {
    restricted, missingChecks, missingThreads, stalePage, staleHead,
    conflict, hold, reopened, resolved, hundred, selfStatus, duplicate, retry
  }
  val safe = and {
    arm == (complete and eligible and unresolved == 0 and not(armed)),
    complete implies (Set(100, 101, 108).contains(contexts) and threads == 101),
    not(complete) implies (contexts == 0 and threads == 0 and not(eligible))
  }

  run boundariesTest = init.then(hundred)
    .then(all { assert(arm and contexts == 100), selfStatus })
    .then(all { assert(arm and contexts == 101), missingChecks })
    .then(all { assert(not(complete) and not(arm)), missingThreads })
    .then(all { assert(not(complete) and not(arm)), reopened })
    .then(all { assert(unresolved == 1 and not(arm)), resolved })
    .then(all { assert(arm and contexts == 108), reopened })
    .then(all { assert(not(arm)), conflict })
    .then(all { assert(not(arm)), hold })
    .then(all { assert(not(arm)), stalePage })
    .then(all { assert(not(complete) and not(arm)), staleHead })
    .then(all { assert(not(complete) and not(arm)), restricted })
    .then(all { assert(not(complete) and not(arm)), retry })
    .then(all { assert(arm and contexts == 108), duplicate })
    .then(all { assert(armed and not(arm)), duplicate })
    .then(all { assert(armed and not(arm)), init })
}
