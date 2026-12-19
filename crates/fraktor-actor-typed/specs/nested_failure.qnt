// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// One synchronous recovery attempt within an actor turn. The adapter holds
// Behavior<u8> at depth 1 and Behavior<u16> at depth 2. No callback, timer
// or Drop drives the transition.
module nested_failure {
  var outer: bool
  var first: bool
  var second: bool
  var result: str

  action init = all {
    outer' = false, first' = false, second' = false, result' = "none",
  }

  action save = all {
    not(outer),
    outer' = true, first' = true, second' = true, result' = "saved",
  }

  action take(depth: int, bits: int): bool = {
    val hitFirst = first and depth == 1 and bits == 8
    val hitSecond = second and depth == 2 and bits == 16
    val hit = hitFirst or hitSecond
    all {
      first' = (first and not(hit)),
      second' = (second and not(hit)),
      outer' = (outer and not(hit)),
      result' = if (hitFirst) "u8" else if (hitSecond) "u16" else "none",
    }
  }

  action step = any {
    save, take(1, 8), take(2, 16), take(3, 8), take(1, 16), take(2, 32),
  }

  val invariant = all {
    outer == first, outer == second,
    (result == "u8" or result == "u16") implies not(outer),
    (result == "saved") implies outer,
  }

  run depthTest = init
    .then(save)
    .then(take(3, 8))
    .then(take(2, 16))
    .then(take(2, 16))
    .then(take(1, 8))
    .expect(invariant and result == "none" and not(outer))

  run typeTest = init
    .then(take(1, 8))
    .then(save)
    .then(take(2, 32))
    .then(take(1, 16))
    .then(take(1, 8))
    .then(take(1, 8))
    .then(save)
    .then(take(2, 16))
    .expect(invariant and result == "u16")
}
