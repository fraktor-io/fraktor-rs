// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Contract rules for the wheel of the scheduler, as seen by the one who schedules
// a task and by the thread that steps the wheel
// (`crates/actor/kernel/specs/impl/scheduler_clock_read_impl.qnt`, #2276, #3020,
// #3044).
//
// Paths are below actor/src/main/scala/org/apache/pekko/ of Pekko v2.0.0 (commit
// 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// - `ranEarly`: a delay counts from a time that the scheduler read. A step reads
//   the clock before it empties the queue (`actor/LightArrayRevolverScheduler.scala:332-337`),
//   so that time may lie before the call. It is never older than the oldest time
//   that a thread still holds at the call. The task runs no earlier than its delay
//   after that (291-296). Pekko has one `timerThread` (267), so there it is the read
//   of that thread. A wheel that is moved by hand has no such thread, and several
//   callers may hold a time (`docs/pekko-differences/1513-no-wait-signal-scheduler.yaml`).
// - `ranTwice`: a task that is scheduled once runs once (344-355).
// - `sleptLong`: a thread sleeps up to the next tick, which is at most one tick
//   away (333-338).
module scheduler_clock_read_rules {
  // `notBefore`: the first tick at which each task may run.
  type Contract = {
    notBefore: int -> int,
    ran: Set[int],
    ranEarly: bool,
    ranTwice: bool,
    sleptLong: bool,
  }

  pure def fresh(tasks: Set[int]): Contract = {
    notBefore: tasks.mapBy(_ => 0),
    ran: Set(),
    ranEarly: false,
    ranTwice: false,
    sleptLong: false,
  }

  // `oldest`: the oldest time that a thread holds at the call, or that of the call.
  pure def schedules(c: Contract, task: int, delay: int, oldest: int): Contract =
    { ...c, notBefore: c.notBefore.set(task, oldest + delay) }

  // A step at the time `at` runs `tasks` and then sleeps for `sleep` ticks.
  pure def steps(c: Contract, tasks: Set[int], at: int, sleep: int): Contract = {
    ...c,
    ran: c.ran.union(tasks),
    ranEarly: c.ranEarly or tasks.exists(n => at < c.notBefore.get(n)),
    ranTwice: c.ranTwice or tasks.exists(n => n.in(c.ran)),
    sleptLong: c.sleptLong or sleep > 1,
  }

  pure def contractHolds(c: Contract): bool = not(c.ranEarly or c.ranTwice or c.sleptLong)
}
