// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// The seed of the back-off jitter, which the first boundary of a process puts
// in its place (`crates/actor/adaptor-std/src/retry_jitter.rs`) (#2535).
//
// Pekko draws the jitter from `ThreadLocalRandom` (`RetrySupport.scala`,
// `calculateDelay`), which is seeded before any caller can draw from it. So a
// call must not return before a seed is in its place. The mark and the callers
// that look at it are Rust-specific and have no upstream counterpart.
//
// A call looks at the mark and, when there is none, begins to seed (`look`).
// It stores the seed (`place`), then sets the mark and returns (`finish`).
// Other calls may run in between.
//
// Rust-specific transitions:
//   (1) in-flight : a call that has begun to seed while another one looks at
//       the mark. It seeds as well, and nobody waits.
//   (2) Drop : the seed and the mark are never dropped.
//   (3) re-entry : the caller's function runs with no lock held.
//   A panic of the caller's function (`seedPanics`) leaves no mark.
//
// Broken modes (negative controls):
//   MarkFirst : a call sets the mark before the seed is in its place
//   NeverMark : a call that has seeded sets no mark
module std_retry_jitter_seed {
  type Mode = Fixed | MarkFirst | NeverMark

  // What each caller does: "out", "seeding", "placed", "back", or "failed".
  type State = {
    phase: List[str],
    // How many seeds were stored.
    seeds: int,
  }

  pure val CALLERS = Set(0, 1, 2)

  var mode: Mode
  var s: State
  var marked: bool
  // A call began to seed after another one had returned.
  var seededAgain: bool

  action initIn(m: Mode): bool = all {
    mode' = m,
    s' = { phase: ["out", "out", "out"], seeds: 0 },
    marked' = false,
    seededAgain' = false,
  }
  action init = initIn(Fixed)

  action look(c: int): bool = all {
    s.phase[c] == "out",
    s' = { ...s, phase: s.phase.replaceAt(c, if (marked) "back" else "seeding") },
    marked' = (marked or mode == MarkFirst),
    seededAgain' = (seededAgain or (not(marked) and CALLERS.exists(other => s.phase[other] == "back"))),
    mode' = mode,
  }

  action place(c: int): bool = all {
    s.phase[c] == "seeding",
    s' = { phase: s.phase.replaceAt(c, "placed"), seeds: s.seeds + 1 },
    marked' = marked, seededAgain' = seededAgain, mode' = mode,
  }

  action finish(c: int): bool = all {
    s.phase[c] == "placed",
    s' = { ...s, phase: s.phase.replaceAt(c, "back") },
    marked' = (marked or mode != NeverMark),
    seededAgain' = seededAgain, mode' = mode,
  }

  action seedPanics(c: int): bool = all {
    s.phase[c] == "seeding",
    s' = { ...s, phase: s.phase.replaceAt(c, "failed") },
    marked' = marked, seededAgain' = seededAgain, mode' = mode,
  }

  action step = {
    nondet c = CALLERS.oneOf()
    any { look(c), place(c), finish(c), seedPanics(c) }
  }

  val seededOnReturn = CALLERS.exists(c => s.phase[c] == "back") implies s.seeds > 0
  val keepsTheSeed = not(seededAgain)
  val invariant = seededOnReturn and keepsTheSeed

  run laterCallDoesNothingTest =
    init.then(look(0)).then(place(0)).then(finish(0)).then(look(1))
      .expect(s.phase[1] == "back" and s.seeds == 1 and invariant)

  run callsAtOnceBothSeedTest =
    init.then(look(0)).then(look(1)).then(place(1)).then(finish(1)).then(look(2))
      .expect(s.phase[2] == "back" and invariant)
      .then(place(0)).then(finish(0)).expect(s.seeds == 2 and invariant)

  run failedCallLeavesNoMarkTest =
    init.then(look(0)).then(seedPanics(0)).then(look(1)).expect(s.phase[1] == "seeding" and invariant)

  // Negative controls

  run markFirstViolatesTest =
    initIn(MarkFirst).then(look(0)).then(look(1))
      .expect(s.phase[1] == "back" and s.seeds == 0 and not(seededOnReturn) and not(invariant))

  run neverMarkViolatesTest =
    initIn(NeverMark).then(look(0)).then(place(0)).then(finish(0)).then(look(1))
      .expect(s.phase[1] == "seeding" and not(keepsTheSeed) and not(invariant))
}

module std_retry_jitter_seed_replay {
  import std_retry_jitter_seed.*

  action start = initIn(Fixed)
  action startMarkFirst = initIn(MarkFirst)
  action startNeverMark = initIn(NeverMark)
}
