/-
Proofs about `WorkerCountDecision::decide`
(`crates/actor/domain/src/executor/worker_count_decision.rs`, #2298) against the Spec
translated from
`crates/actor/adaptor-std/specs/interface/std_thread_pool_factory_contract.qnt`:

| `.qnt` | theorem |
|---|---|
| `refusesZeroMaxPool` | `refuses_exactly_a_pool_that_never_has_a_thread` |
| `capacityOf` | `a_pool_gets_its_capacity`, `a_pool_without_a_maximum_gets_its_capacity` |

The other theorems are about what the executor on Tokio adds: the limit, its own size for settings
that ask for none, and the parallelism that goes before the sizes of a pool.

Every theorem holds for all `usize` values and for every combination of sizes that are set or not.
No hypothesis leaves out a limit, an own size, a parallelism, or a core of 0.
-/
import WorkerCount.Funs
import WorkerCount.Spec

namespace WorkerCount.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain WorkerCount.Spec

abbrev Input := executor.worker_count_input.WorkerCountInput
abbrev Decision := executor.worker_count_decision.WorkerCountDecision

/-- `decide` ends without a panic and starts `count` workers. -/
def Starts (input : Input) (count : Nat) : Prop :=
  ∃ workers : Usize,
    executor.worker_count_decision.WorkerCountDecision.decide input = ok (.Start workers) ∧
      workers.val = count

/-- `decide` ends without a panic and refuses the settings. -/
def Refuses (input : Input) : Prop :=
  executor.worker_count_decision.WorkerCountDecision.decide input = ok .Refuse

/- Informal: the last lines of `decide`, which every branch but the refusal ends with, take a size
of 0 as 1 and then the smaller of that and the limit. -/
private theorem ends_capped (asked limit : Usize) :
    ∃ workers : Usize,
      (do
        let count ← if asked = 0#usize then ok 1#usize else ok asked
        if count < limit
        then ok (executor.worker_count_decision.WorkerCountDecision.Start count)
        else ok (executor.worker_count_decision.WorkerCountDecision.Start limit)) =
          ok (.Start workers) ∧
        workers.val = capped (capacityOf asked.val) limit.val := by
  unfold capped capacityOf
  by_cases hzero : asked = 0#usize
  · have hval : asked.val = 0 := by scalar_tac
    simp only [hzero, ↓reduceIte, bind_ok]
    by_cases hlt : 1#usize < limit
    · exact ⟨1#usize, by simp only [hlt, ↓reduceIte], by scalar_tac⟩
    · exact ⟨limit, by simp only [hlt, ↓reduceIte], by scalar_tac⟩
  · have hval : asked.val ≠ 0 := by scalar_tac
    simp only [hzero, hval, ↓reduceIte, bind_ok]
    by_cases hlt : asked < limit
    · exact ⟨asked, by simp only [hlt, ↓reduceIte], by scalar_tac⟩
    · exact ⟨limit, by simp only [hlt, ↓reduceIte], by scalar_tac⟩

/- Informal: the first branch does not look at the sizes of a pool. A parallelism of 0 counts as 1,
as the core of a pool does. -/
theorem a_parallelism_goes_before_a_pool (limit own threads : Usize)
    (core maxPool : Option Usize) :
    Starts ⟨limit, own, some threads, core, maxPool⟩ (capped (max threads.val 1) limit.val) := by
  have h := ends_capped threads limit
  have hcap : capacityOf threads.val = max threads.val 1 := by
    unfold capacityOf; split <;> scalar_tac
  rw [hcap] at h
  unfold Starts executor.worker_count_decision.WorkerCountDecision.decide
  exact h

/- Informal: without a parallelism and a core, the size is the one of the executor. A maximum alone
changes nothing. -/
theorem settings_without_a_size_get_the_size_of_the_executor (limit own : Usize)
    (maxPool : Option Usize) :
    Starts ⟨limit, own, none, none, maxPool⟩ (capped (capacityOf own.val) limit.val) := by
  unfold Starts executor.worker_count_decision.WorkerCountDecision.decide
  exact ends_capped own limit

/- Informal: only a core and a maximum of 0 make the effective maximum 0, and all other values of
the two reach the last lines. -/
theorem a_pool_gets_its_capacity (limit own core maxPool : Usize)
    (hthreads : ¬ RefusesZeroMaxPool core.val maxPool.val) :
    Starts ⟨limit, own, none, some core, some maxPool⟩ (capped (capacityOf core.val) limit.val) := by
  have h := ends_capped core limit
  unfold Starts executor.worker_count_decision.WorkerCountDecision.decide
  dsimp only
  split
  · split
    · exfalso
      apply hthreads
      unfold RefusesZeroMaxPool effectiveMaxPoolSize
      split <;> scalar_tac
    · exact h
  · exact h

/- Informal: a pool of which only the core is known is never refused. -/
theorem a_pool_without_a_maximum_gets_its_capacity (limit own core : Usize) :
    Starts ⟨limit, own, none, some core, none⟩ (capped (capacityOf core.val) limit.val) := by
  unfold Starts executor.worker_count_decision.WorkerCountDecision.decide
  exact ends_capped core limit

/- Informal: the counterpart of `a_pool_gets_its_capacity`. The effective maximum is 0 only when the
core and the maximum are. -/
private theorem a_pool_without_threads_is_refused (limit own core maxPool : Usize)
    (hnone : RefusesZeroMaxPool core.val maxPool.val) :
    Refuses ⟨limit, own, none, some core, some maxPool⟩ := by
  unfold RefusesZeroMaxPool effectiveMaxPoolSize at hnone
  have hcore : core.val = 0 := by split at hnone <;> scalar_tac
  have hmax : maxPool.val = 0 := by split at hnone <;> scalar_tac
  unfold Refuses executor.worker_count_decision.WorkerCountDecision.decide
  simp [hcore, hmax]

private theorem starts_not_refuses {input : Input} {count : Nat} (h : Starts input count) :
    ¬ Refuses input := by
  obtain ⟨workers, heq, _⟩ := h
  unfold Refuses
  rw [heq]
  simp

/- Informal: the theorems above cover every combination of sizes, and all but one start workers. -/
theorem refuses_exactly_a_pool_that_never_has_a_thread (input : Input) :
    Refuses input ↔
      input.parallelism = none ∧
        ∃ core maxPool, input.core_pool_size = some core ∧ input.max_pool_size = some maxPool ∧
          RefusesZeroMaxPool core.val maxPool.val := by
  obtain ⟨limit, own, parallelism, core, maxPool⟩ := input
  constructor
  · intro hrefuses
    cases parallelism with
    | some threads =>
      exact absurd hrefuses
        (starts_not_refuses (a_parallelism_goes_before_a_pool limit own threads core maxPool))
    | none =>
      cases core with
      | none =>
        exact absurd hrefuses
          (starts_not_refuses (settings_without_a_size_get_the_size_of_the_executor limit own maxPool))
      | some core =>
        cases maxPool with
        | none =>
          exact absurd hrefuses
            (starts_not_refuses (a_pool_without_a_maximum_gets_its_capacity limit own core))
        | some maxPool =>
          refine ⟨rfl, core, maxPool, rfl, rfl, ?_⟩
          by_contra hthreads
          exact starts_not_refuses (a_pool_gets_its_capacity limit own core maxPool hthreads) hrefuses
  · rintro ⟨hparallelism, c, m, hcore, hmax, hnone⟩
    simp only at hparallelism hcore hmax
    subst hparallelism hcore hmax
    exact a_pool_without_threads_is_refused limit own c m hnone

private theorem capped_within (asked limit : Nat) (hasked : 0 < asked) :
    capped asked limit ≤ limit ∧ (capped asked limit = 0 ↔ limit = 0) := by
  unfold capped
  scalar_tac

private theorem capacity_pos (core : Nat) : 0 < capacityOf core := by
  unfold capacityOf
  split <;> scalar_tac

/- Informal: each count above is the smaller of a size above zero and the limit. So an executor
whose limit is above zero always has a worker. -/
theorem never_above_the_limit_and_never_without_a_worker (input : Input) :
    Refuses input ∨
      ∃ count, Starts input count ∧ count ≤ input.limit.val ∧
        (count = 0 ↔ input.limit.val = 0) := by
  obtain ⟨limit, own, parallelism, core, maxPool⟩ := input
  cases parallelism with
  | some threads =>
    exact .inr ⟨_, a_parallelism_goes_before_a_pool limit own threads core maxPool,
      capped_within _ _ (by scalar_tac)⟩
  | none =>
    cases core with
    | none =>
      exact .inr ⟨_, settings_without_a_size_get_the_size_of_the_executor limit own maxPool,
        capped_within _ _ (capacity_pos _)⟩
    | some core =>
      cases maxPool with
      | none =>
        exact .inr ⟨_, a_pool_without_a_maximum_gets_its_capacity limit own core,
          capped_within _ _ (capacity_pos _)⟩
      | some maxPool =>
        by_cases hnone : RefusesZeroMaxPool core.val maxPool.val
        · exact .inl (a_pool_without_threads_is_refused limit own core maxPool hnone)
        · exact .inr ⟨_, a_pool_gets_its_capacity limit own core maxPool hnone,
            capped_within _ _ (capacity_pos _)⟩

end WorkerCount.Proofs
