/-
How many threads the settings of a dispatcher get, translated from
`crates/actor/adaptor-std/specs/interface/std_thread_pool_factory_contract.qnt` (#2298, #2399):

| `.qnt` | here |
|---|---|
| `capacityOf` | `capacityOf` |
| `effectiveMaxPoolSize` | `effectiveMaxPoolSize` |
| `refusesZeroMaxPool` | `RefusesZeroMaxPool` |

The contract cites Pekko v2.0.0 for them:
`actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:527-537,582-593` and
`actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:175-185`.

The contract has no limit on the number of threads. The executor on Tokio adds one for workers that
share the threads of a runtime that somebody else owns: `capped`. For threads of its own, the limit is
the largest number there is (#3601).
-/

namespace WorkerCount.Spec

/-- `capacityOf`: how many tasks a pool with this core runs at once. A core of 0 runs them on one
thread. -/
def capacityOf (core : Nat) : Nat :=
  if core = 0 then 1 else core

/-- `effectiveMaxPoolSize`: a maximum below the core counts as the core. -/
def effectiveMaxPoolSize (core maxPool : Nat) : Nat :=
  if maxPool > core then maxPool else core

/-- `refusesZeroMaxPool`: a pool that never has a thread. -/
def RefusesZeroMaxPool (core maxPool : Nat) : Prop :=
  effectiveMaxPoolSize core maxPool ≤ 0

/-- The most workers up to `limit`, but no more than asked for. -/
def capped (asked limit : Nat) : Nat :=
  min asked limit

end WorkerCount.Spec
