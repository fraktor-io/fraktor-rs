// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The include reader shares one budget across the documents of a load (SRS-CINC-005).
// Each call is synchronous. The budget owns no resources and calls no user code.
// Pekko: no counterpart.
module include_budget_rules {
  // fraktor-added: the open documents and the bytes read across all documents.
  type Contract = { depth: int, bytes: int }

  // fraktor-added: the reader's calls, including the size of a read.
  type Action = Begin(Contract) | Enter | Leave | Consume(int)

  // fraktor-added: a successful call or the specific limit that refused it.
  type Outcome = Accepted | DepthExceeded | DepthUnderflow | BytesExceeded

  // fraktor-added: EARS-CINC-005..007. A failed call preserves both counters.
  pure def contractHolds(old: Contract, now: Contract, limits: Contract, call: Action, result: Outcome): bool = and {
    now.depth >= 0 and now.depth <= limits.depth,
    now.bytes >= 0 and now.bytes <= limits.bytes,
    result != Accepted implies now == old,
    match call {
      | Begin(bounds) => bounds == limits and now == { depth: 0, bytes: 0 } and result == Accepted
      | Enter => if (old.depth == limits.depth) result == DepthExceeded
                 else result == Accepted and now.depth == old.depth + 1 and now.bytes == old.bytes
      | Leave => if (old.depth == 0) result == DepthUnderflow
                 else result == Accepted and now.depth == old.depth - 1 and now.bytes == old.bytes
      | Consume(n) => if (old.bytes + n > limits.bytes) result == BytesExceeded
                      else result == Accepted and now.bytes == old.bytes + n and now.depth == old.depth
    },
  }
}

module include_budget_boundary {
  import include_budget_rules.*

  // fraktor-added: two nested documents suffice to close one while another stays open.
  pure val LIMITS: Contract = { depth: 2, bytes: 5 }

  // fraktor-added: the counters on both sides of a call and the result seen by the reader.
  type State = { before: Contract, current: Contract, outcome: Outcome }

  // fraktor-added: one budget per load.
  var state: State

  // fraktor-added: the call to replay on IncludeBudget.
  var lastAction: Action

  // fraktor-added: the top-level document does not count as an include.
  pure val initial: State = {
    before: { depth: 0, bytes: 0 }, current: { depth: 0, bytes: 0 }, outcome: Accepted,
  }

  // fraktor-added: record one call, including a refusal with unchanged counters.
  action record(call: Action, counters: Contract, result: Outcome): bool = all {
    state' = { before: state.current, current: counters, outcome: result },
    lastAction' = call,
  }

  // fraktor-added: start a load with both limits.
  action init: bool = all { state' = initial, lastAction' = Begin(LIMITS) }

  // fraktor-added: EARS-CINC-005, opening a document costs one level.
  action enter: bool = {
    val c = state.current
    if (c.depth < LIMITS.depth) record(Enter, { ...c, depth: c.depth + 1 }, Accepted)
    else record(Enter, c, DepthExceeded)
  }

  // fraktor-added: EARS-CINC-007, closing a document returns only its depth.
  action leave: bool = {
    val c = state.current
    if (c.depth > 0) record(Leave, { ...c, depth: c.depth - 1 }, Accepted)
    else record(Leave, c, DepthUnderflow)
  }

  // fraktor-added: EARS-CINC-006, the remaining allowance covers the entire read or none of it.
  action consume(n: int): bool = {
    val c = state.current
    if (n <= LIMITS.bytes - c.bytes) record(Consume(n), { ...c, bytes: c.bytes + n }, Accepted)
    else record(Consume(n), c, BytesExceeded)
  }

  // fraktor-added: include empty reads, exact fits, and sums that would overflow u64.
  action step: bool = {
    nondet n = Set(0, 1, 2, 3, 5, 18446744073709551615).oneOf()
    any { enter, leave, consume(n) }
  }

  // fraktor-added: accept a third nested include.
  action mutantEnter: bool = record(Enter, { ...state.current, depth: 3 }, Accepted)

  // fraktor-added: refund the bytes when a document closes.
  action mutantLeave: bool = record(Leave, { depth: 1, bytes: 0 }, Accepted)

  // fraktor-added: use up the remaining allowance even though the read failed.
  action mutantConsume: bool = record(Consume(3), { ...state.current, bytes: 5 }, BytesExceeded)

  // fraktor-added: reach the same two open documents and three bytes before each fault.
  action mutantStep: bool =
    if (state.current == { depth: 2, bytes: 3 }) any { mutantEnter, mutantLeave, mutantConsume }
    else if (state.current.bytes != 0) init
    else if (state.current.depth < LIMITS.depth) enter
    else consume(3)

  // fraktor-added: each response and both observed counters meet the budget contract.
  val invariant: bool = contractHolds(state.before, state.current, LIMITS, lastAction, state.outcome)

  // fraktor-added: SCN-CINC-004, a failed open or close leaves the next call usable.
  run depthLimitTest = init
    .then(leave).expect(state.outcome == DepthUnderflow and invariant)
    .then(enter).then(enter)
    .then(enter).expect(state.outcome == DepthExceeded and state.current.depth == 2 and invariant)
    .then(leave).expect(state.current.depth == 1 and invariant)
    .then(enter).expect(state.current.depth == 2 and state.outcome == Accepted and invariant)

  // fraktor-added: SCN-CINC-005, reads accumulate across documents even after a rejected read.
  run cumulativeBytesTest = init
    .then(enter).then(consume(3)).then(leave).expect(state.current.bytes == 3 and invariant)
    .then(enter).then(consume(3)).expect(state.outcome == BytesExceeded and invariant)
    .then(consume(2)).expect(state.current.bytes == 5 and invariant)
    .then(consume(0)).expect(state.outcome == Accepted and invariant)
    .then(consume(18446744073709551615)).expect(state.outcome == BytesExceeded and invariant)

  // fraktor-added: each incorrect response breaks the contract at the offending call.
  run mutantsBreakContractTest = init.then(enter).then(enter).then(consume(3))
    .then(mutantEnter).expect(not(invariant))
    .then(init).then(enter).then(enter).then(consume(3))
    .then(mutantLeave).expect(not(invariant))
    .then(init).then(enter).then(enter).then(consume(3))
    .then(mutantConsume).expect(not(invariant))
}
