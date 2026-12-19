// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The generation slot of one Wasm instance (tools/wasm-browser-prototype/src/instance_slot.rs, #765).
//
// The host names a generation in every call. A system can be stopped and a
// newer one created in the same instance while the host still holds pumps
// and timers of the old one. Timer tokens restart in every generation, so a
// call that names any generation but the active one must change nothing and
// is counted as stale. Generations only grow.
module wasm_instance_slot {
  // The generations a run may name; bounds the state space.
  pure val Generations = 1.to(3)
  // A mutant switch: a timer callback of another generation is rejected.
  val rejectsStale = true
  // A mutant switch: only a newer generation may be created.
  val newerOnly = true

  var phase: str
  var active: int
  var newest: int
  var stale: int
  var refused: int
  var terminated: int
  var lastAction: str
  // The generation the last call named, for the replay (0: none yet).
  var named: int

  action init = all {
    phase' = "empty",
    active' = 0,
    newest' = 0,
    stale' = 0,
    refused' = 0,
    terminated' = 0,
    lastAction' = "init",
    named' = 0,
  }

  def accepts(g: int): bool = phase != "empty" and g == active

  action create(g: int): bool = {
    val creates = phase == "empty" and (g > newest or not(newerOnly))
    all {
      phase' = if (creates) "running" else phase,
      active' = if (creates) g else active,
      newest' = if (creates and g > newest) g else newest,
      refused' = if (creates) refused else refused + 1,
      stale' = stale, terminated' = terminated,
      lastAction' = "create",
      named' = g,
    }
  }

  action requestStop(g: int): bool = all {
    phase' = if (accepts(g)) "stopping" else phase,
    stale' = if (accepts(g)) stale else stale + 1,
    active' = active, newest' = newest, refused' = refused, terminated' = terminated,
    lastAction' = "requestStop",
    named' = g,
  }

  // A pump of a stopping generation stands for the pumps that drain it to
  // termination; a pump of a running one leaves it running.
  action pump(g: int): bool = {
    val finishes = accepts(g) and phase == "stopping"
    all {
      phase' = if (finishes) "empty" else phase,
      active' = if (finishes) 0 else active,
      terminated' = if (finishes) terminated + 1 else terminated,
      stale' = if (accepts(g)) stale else stale + 1,
      newest' = newest, refused' = refused,
      lastAction' = "pump",
      named' = g,
    }
  }

  action timer(g: int): bool = {
    val counted = not(accepts(g)) and (rejectsStale or phase == "empty")
    all {
      stale' = if (counted) stale + 1 else stale,
      phase' = phase, active' = active, newest' = newest, refused' = refused, terminated' = terminated,
      lastAction' = "timer",
      named' = g,
    }
  }

  action step = {
    nondet g = Generations.oneOf()
    any { create(g), requestStop(g), pump(g), timer(g) }
  }

  // Only the newest generation can be active, and an empty slot has none.
  val activeIsNewest = (phase == "empty") == (active == 0) and (phase != "empty" implies active == newest)
  // Every terminated generation was created once.
  val terminatedWereCreated = terminated <= newest
  val invariant = activeIsNewest and terminatedWereCreated

  run stopAndRecreateTest =
    init.then(create(1)).then(pump(1)).then(requestStop(1)).then(pump(1)).then(create(2))
      .then(timer(1)).then(pump(1)).then(requestStop(1)).then(pump(2))
      .expect(phase == "running" and active == 2 and stale == 3 and terminated == 1)

  run refusesBusyAndOldCreatesTest =
    init.then(create(1)).then(create(2)).then(requestStop(1)).then(pump(1)).then(create(1)).then(create(3))
      .expect(phase == "running" and active == 3 and refused == 2 and terminated == 1)

  run staleBeforeAnyCreateTest =
    init.then(timer(1)).then(pump(1)).then(requestStop(2))
      .expect(phase == "empty" and stale == 3)
}
