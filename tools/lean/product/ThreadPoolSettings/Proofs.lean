import ThreadPoolSettings.Generated
import ThreadPoolSettings.Spec

/-! Refinement proof for `crates/actor/port/src/executor/core_size_source.rs` (#2399), and
which key goes first.

Source of specification (Quint):
`crates/actor/adaptor-std/specs/interface/std_thread_pool_factory_contract.qnt`
(`coreOf`, `fixedSizeCounts`, `boundsCountNext`). -/

namespace ThreadPoolSettings.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_port
open ThreadPoolSettings.Spec

def executorOf : executor.executor_kind.ExecutorKind → Executor
  | .Default => .default
  | .ForkJoin => .forkJoin
  | .ThreadPool => .threadPool
  | .AffinityPool => .affinityPool

def fixedOf : executor.fixed_pool_size.FixedPoolSize → Fixed
  | .Off => .off
  | .Threads n => .threads n.val

def view : executor.core_size_source.CoreSizeSource → Source
  | .Factory => .factory
  | .Fixed n => .fixed n.val
  | .Bounds => .bounds

/-- `CoreSizeSource::select` refines `coreOf`. -/
theorem select_spec (kind : Option executor.executor_kind.ExecutorKind)
    (size : Option executor.fixed_pool_size.FixedPoolSize) (bounds : Bool) :
    executor.core_size_source.CoreSizeSource.select kind size bounds
      ⦃ r => view r = coreOf (kind.map executorOf) (size.map fixedOf) bounds ⦄ := by
  rcases kind with _ | (_ | _ | _ | _) <;> rcases size with _ | (_ | _) <;> cases bounds <;>
    simp [executor.core_size_source.CoreSizeSource.select, coreOf, view, executorOf, fixedOf]

/-- `fixedSizeCounts`: a fixed size is the size of a thread pool, whatever the bounds are. -/
theorem a_fixed_size_goes_first (n : Nat) (bounds : Bool) (executor : Option Executor)
    (pool : executor = none ∨ executor = some .threadPool) :
    coreOf executor (some (.threads n)) bounds = .fixed n := by
  rcases pool with rfl | rfl <;> simp [coreOf]

/-- `boundsCountNext`: with `off` the bounds give the size. -/
theorem off_reads_the_bounds (bounds : Bool) (executor : Option Executor)
    (pool : executor = none ∨ executor = some .threadPool) :
    coreOf executor (some .off) bounds = .bounds := by
  rcases pool with rfl | rfl <;> simp [coreOf]

/-- `boundsCountNext`: only settings without a size, which name no thread pool either, leave
the size to the factory. -/
theorem the_factory_decides_last (fixed : Option Fixed) (bounds : Bool)
    (executor : Option Executor) (pool : executor = none ∨ executor = some .threadPool) :
    coreOf executor fixed bounds = .factory ↔
      executor = none ∧ fixed = none ∧ bounds = false := by
  rcases pool with rfl | rfl <;> rcases fixed with _ | _ | _ <;> cases bounds <;> simp [coreOf]

/-- Settings that name another executor say nothing about the size of a thread pool. -/
theorem another_executor_reads_no_size (fixed : Option Fixed) (bounds : Bool)
    (executor : Executor) (other : executor ≠ .threadPool) :
    coreOf (some executor) fixed bounds = .factory := by
  cases executor <;> simp_all [coreOf]

end ThreadPoolSettings.Proofs
