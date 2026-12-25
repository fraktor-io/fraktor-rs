// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// What the kernel and the executor of the default dispatcher owe each other when a
// call leaves the end of the system behind for a thread of the pool (#2889).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:
// - `:1031`, `:1335-1363`: the termination callbacks are one `Future.andThen` chain on
//   the default dispatcher. Each runs once, and no caller of the system runs one.
// - `:1120-1148`: `terminate` only starts the end. The threads of the dispatchers
//   complete it without another call.
//
// Deliberate differences:
// - Here the call that closes the system puts the callbacks into the tables, and a
//   ticket for the default pool takes them there. Pekko completes a promise instead.
// - An executor may refuse a ticket, lose it, or run it on the thread that offers it.
//   Then a caller's drive does the work, as it does without a pool.
module settle_ticket_rules {
  pure val CALLS = Set(1, 2, 3)

  // Call number `n` leaves the piece of work `n` and offers the ticket `n`.
  // `ticket` is "None", "Offered", "Accepted" or "Started".
  type Contract = {
    left: int -> bool,
    open: int -> bool,
    ticket: int -> str,
    // A caller that looks for work finds that the pool has lost a ticket.
    told: bool,
    ranTwice: bool,
    crowded: bool,
    undriven: bool,
  }

  pure val fresh: Contract = {
    left: CALLS.mapBy(_ => false),
    open: CALLS.mapBy(_ => false),
    ticket: CALLS.mapBy(_ => "None"),
    told: false,
    ranTwice: false,
    crowded: false,
    undriven: false,
  }

  // Call `n` begins, and leaves work or only asks for a settle.
  pure def begin(c: Contract, n: int, leaves: bool): Contract =
    { ...c, open: c.open.set(n, true), left: c.left.set(n, leaves) }

  pure def close(c: Contract, n: int): Contract = { ...c, open: c.open.set(n, false) }

  pure def offer(c: Contract, n: int): Contract = {
    ...c,
    ticket: c.ticket.set(n, "Offered"),
    crowded: c.crowded or CALLS.exists(t => c.ticket.get(t) == "Accepted"),
  }

  pure def accept(c: Contract, n: int): Contract =
    if (c.ticket.get(n) == "Offered") { ...c, ticket: c.ticket.set(n, "Accepted") } else c

  pure def start(c: Contract, n: int): Contract = { ...c, ticket: c.ticket.set(n, "Started") }

  // The ticket `n` is gone. `told` says whether a caller finds that out.
  pure def drop(c: Contract, n: int, told: bool): Contract =
    { ...c, ticket: c.ticket.set(n, "None"), told: c.told or told }

  // Somebody runs all `work`.
  pure def give(c: Contract, work: Set[int]): Contract = {
    ...c,
    left: CALLS.mapBy(n => c.left.get(n) and not(work.contains(n))),
    ranTwice: c.ranTwice or work.exists(n => not(c.left.get(n))),
  }

  // A caller that drives the end returns. It has done what was left.
  pure def drive(c: Contract): Contract =
    { ...c, told: false, undriven: c.undriven or CALLS.exists(n => c.left.get(n)) }

  // Whatever a call that has returned left behind, a ticket that the pool has accepted
  // or started still does it, or a caller's drive has been told.
  pure def nothingIsForgotten(c: Contract): bool =
    CALLS.exists(n => c.left.get(n) and not(c.open.get(n))) implies or {
      c.told,
      CALLS.exists(t => Set("Accepted", "Started").contains(c.ticket.get(t))),
    }

  pure def contractHolds(c: Contract): bool = and {
    nothingIsForgotten(c),
    not(c.ranTwice),
    // While the pool holds an accepted ticket, no call hands it another one.
    not(c.crowded),
    not(c.undriven),
  }
}
