/-! Specification counterpart of `crates/actor/port/src/executor/core_size_source.rs` (#2399),
ported from `crates/actor/adaptor-std/specs/interface/std_thread_pool_factory_contract.qnt`.

Pekko v2.0.0 reads the keys in
`actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:410-448,582-593`
(`affinity-pool-executor` at `AbstractDispatcher.scala:423-424`). -/

namespace ThreadPoolSettings.Spec

/-- The `executor` that the settings name. -/
inductive Executor where
  | default
  | forkJoin
  | threadPool
  | affinityPool
  deriving DecidableEq, Repr

/-- The value of `fixed-pool-size`. -/
inductive Fixed where
  | off
  | threads (n : Nat)
  deriving DecidableEq, Repr

/-- Where the size of a pool comes from: `base.core`, `section.fixed`, or `section.core`. -/
inductive Source where
  | factory
  | fixed (n : Nat)
  | bounds
  deriving DecidableEq, Repr

/-- `coreOf`. The model reads no key of a section that names another executor. -/
def coreOf (executor : Option Executor) (fixed : Option Fixed) (bounds : Bool) : Source :=
  if executor = some .default ∨ executor = some .forkJoin ∨ executor = some .affinityPool then
    .factory
  else
    match fixed with
    | some (.threads n) => .fixed n
    | some .off => .bounds
    | none => if executor = some .threadPool ∨ bounds = true then .bounds else .factory

end ThreadPoolSettings.Spec
