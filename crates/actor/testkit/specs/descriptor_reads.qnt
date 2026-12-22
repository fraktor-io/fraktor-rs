// spec-kind: boundary
// Injecting read failures has no upstream Pekko test counterpart.
// FileDescriptorReads supplies the two fallible inputs to gauges_from.
// Scripted failures belong to this Rust reader boundary. The public set
// has no reader parameter. Its OS-backed results are in file_descriptor.qnt.
// -1 and -2 identify open and limit failures. -3 represents a successful NaN.
// Limits of one or two make twice the finite ratio an exact integer.
module descriptor_reads {
  type Operation = Init | Sample({ opened: int, limit: int })
  type Snapshot = { opened: int, limit: int, twiceRatio: int }
  var operation: Operation
  var state: Snapshot

  action init = all {
    operation' = Init,
    state' = { opened: 0, limit: 0, twiceRatio: -3 },
  }

  action sample(opened: int, limit: int): bool = {
    val ratio = if (opened < 0) -1
      else if (limit < 0) -2
      else if (limit == 0) -3
      else (2 * opened) / limit
    all {
      operation' = Sample({ opened: opened, limit: limit }),
      state' = { opened: opened, limit: limit, twiceRatio: ratio },
    }
  }

  action step = {
    nondet opened = Set(-1, 0, 1, 3).oneOf()
    nondet limit = Set(-2, 0, 1, 2).oneOf()
    any { sample(opened, limit) }
  }

  val invariant = all {
    match operation {
      | Init => state.opened == 0 and state.limit == 0
      | Sample(input) => state.opened == input.opened and state.limit == input.limit
    },
    (state.twiceRatio == -1) == (state.opened < 0),
    (state.twiceRatio == -2) == (state.opened >= 0 and state.limit < 0),
    (state.twiceRatio == -3) == (state.opened >= 0 and state.limit == 0),
    (state.opened >= 0 and state.limit > 0) implies (state.twiceRatio * state.limit == 2 * state.opened),
  }

  run readsTest = init.then(sample(3, 2)).expect(state.twiceRatio == 3)
    .then(sample(1, 0)).expect(state.twiceRatio == -3)
    .then(sample(-1, -2)).expect(state.twiceRatio == -1)
    .then(sample(0, -2)).expect(state.twiceRatio == -2)
}
