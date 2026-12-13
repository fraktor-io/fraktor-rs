import HeavyQueueGuard
/-
Proofs about `DispatcherLifecycle`
(`crates/fraktor-actor-kernel-domain/src/dispatch/dispatcher_lifecycle.rs`, #1513), against the
Spec translated from `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt`:

| `dispatcher_lifecycle.qnt` | theorem |
|---|---|
| `attach`, `detach`, `timerFired`, `scheduleRefused`, `ensureExecutor`, `terminateLifecycle` | `*_refines` |
| `invariant` holds in `init` | `invariant_init` |
| `invariant` is kept by every action of `step` | `invariant_step` |
| `noShutdownWithInhabitants` on the Rust steps | `rust_shutdown_only_when_idle` |
| `noCreateWithoutInhabitant`, `noStranded` on the Rust steps | `rust_creates_only_for_an_inhabitant`, `rust_inhabitant_gets_an_executor` |
| `idleExecutorIsScheduled` on the last detach | `rust_last_detach_schedules` |
| the broken modes `noRecreate`, `ignoreInhabitants`, `forgetSchedule` | `refutes_mutant_*` |
| `joinCreation` of `dispatcher_creation.qnt`, against `CreationJoin::of` for a caller on another context | `creation_join_refines` |
| the caller that is the creating context is refused (`a_factory_reentering_…`) | `creation_join_refuses_reentry` |
| a caller whose context the host does not name races | `creation_join_races_an_unnamed_caller` |
| the broken mode `refuseWithoutWaiting` of `dispatcher_creation.qnt` | `refutes_mutant_refuse_without_waiting` |

Informal outline of `invariant_step`: each action is a case of `Next`; the state is split on the
schedule, whether the executor lives, whether the scheduler is open, and the inhabitants as 0, 1
or more. `timers ≤ 1` with `timers = n + 1` gives `n = 0`. Every case then computes.
-/
import RestartHistory.Funs
import DispatcherLifecycle.Spec

namespace DispatcherLifecycle.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open DispatcherLifecycle.Spec

abbrev RustLifecycle := dispatch.dispatcher_lifecycle.DispatcherLifecycle
abbrev RustSchedule := dispatch.shutdown_schedule.ShutdownSchedule
abbrev RustStep := dispatch.lifecycle_step.LifecycleStep

@[simp] def absSchedule : RustSchedule → Schedule
  | .Unscheduled => .unscheduled
  | .Scheduled => .scheduled
  | .Rescheduled => .rescheduled

@[simp] def absStep : RustStep → Step
  | .Nothing => .nothing
  | .ScheduleShutdown => .scheduleShutdown
  | .ShutdownExecutor => .shutdownExecutor
  | .CreateExecutor => .createExecutor

@[simp] def abs (l : RustLifecycle) : Lifecycle :=
  { inhabitants := l.inhabitants.val, schedule := absSchedule l.schedule, live := l.live }

@[simp] def absOutcome (o : RustStep × RustLifecycle) : Step × Lifecycle := (absStep o.1, abs o.2)

theorem absStep_eq_iff (a : RustStep) (b : Step) :
    absStep a = b ↔ a = (match b with
      | .nothing => .Nothing | .scheduleShutdown => .ScheduleShutdown
      | .shutdownExecutor => .ShutdownExecutor | .createExecutor => .CreateExecutor) := by
  cases a <;> cases b <;> simp

theorem absSchedule_eq_iff (a : RustSchedule) (b : Schedule) :
    absSchedule a = b ↔ a = (match b with
      | .unscheduled => .Unscheduled | .scheduled => .Scheduled | .rescheduled => .Rescheduled) := by
  cases a <;> cases b <;> simp

theorem attach_refines (l : RustLifecycle) (h : l.inhabitants.val + 1 ≤ U64.max) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.attach l ⦃ l' => abs l' = attach (abs l) ⦄ := by
  unfold dispatch.dispatcher_lifecycle.DispatcherLifecycle.attach
  step*
  simp [attach, *]

theorem on_idle_refines (l : RustLifecycle) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.on_idle l ⦃ o => absOutcome o = onIdle (abs l) ⦄ := by
  unfold dispatch.dispatcher_lifecycle.DispatcherLifecycle.on_idle
  rcases l with ⟨inh, sch, live⟩
  cases sch <;> simp [onIdle]

theorem detach_refines (l : RustLifecycle) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.detach l ⦃ o => absOutcome o = detach (abs l) ⦄ := by
  unfold dispatch.dispatcher_lifecycle.DispatcherLifecycle.detach
  by_cases h0 : l.inhabitants = 0#u64
  · simp [h0, detach, stay]
  · have hv0 : l.inhabitants.val ≠ 0 := by
      intro hv; apply h0; scalar_tac
    by_cases h1 : l.inhabitants = 1#u64
    · have hv1 : l.inhabitants.val = 1 := by simp [h1]
      simp only [h1, ite_true]
      apply WP.spec_mono (on_idle_refines { l with inhabitants := 0#u64 })
      intro o ho
      rw [ho]
      simp [detach, hv1]
    · have hv1 : l.inhabitants.val ≠ 1 := by
        intro hv; apply h1; scalar_tac
      simp only [h0, h1, ite_false]
      step*
      simp [detach, stay, *]

theorem shut_if_idle_refines (l : RustLifecycle) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.shut_if_idle l ⦃ o => absOutcome o = shutIfIdle (abs l) ⦄ := by
  unfold dispatch.dispatcher_lifecycle.DispatcherLifecycle.shut_if_idle
  by_cases h0 : l.inhabitants = 0#u64
  · cases hl : l.live <;> simp [h0, hl, shutIfIdle, stay]
  · have hv : l.inhabitants.val ≠ 0 := by
      intro hv; apply h0; scalar_tac
    simp [h0, hv, shutIfIdle, stay]

theorem shutdown_timer_fired_refines (l : RustLifecycle) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.shutdown_timer_fired l
      ⦃ o => absOutcome o = timerFired (abs l) ⦄ := by
  unfold dispatch.dispatcher_lifecycle.DispatcherLifecycle.shutdown_timer_fired
  rcases l with ⟨inh, sch, live⟩
  cases sch
  · simp [timerFired, stay]
  · simp only
    apply WP.spec_mono (shut_if_idle_refines { inhabitants := inh, schedule := .Unscheduled, live := live })
    intro o ho
    rw [ho]
    simp [timerFired]
  · simp [timerFired]

theorem schedule_refused_refines (l : RustLifecycle) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.schedule_refused l
      ⦃ o => absOutcome o = scheduleRefused (abs l) ⦄ := by
  unfold dispatch.dispatcher_lifecycle.DispatcherLifecycle.schedule_refused
  apply WP.spec_mono (shut_if_idle_refines { l with schedule := .Unscheduled })
  intro o ho
  rw [ho]
  simp [scheduleRefused]

theorem ensure_executor_refines (l : RustLifecycle) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.ensure_executor l
      ⦃ o => absOutcome o = ensureExecutor (abs l) ⦄ := by
  unfold dispatch.dispatcher_lifecycle.DispatcherLifecycle.ensure_executor
  by_cases h0 : l.inhabitants = 0#u64
  · simp [h0, ensureExecutor, stay]
  · have hv : l.inhabitants.val ≠ 0 := by
      intro hv; apply h0; scalar_tac
    cases hl : l.live <;> simp [h0, hv, hl, ensureExecutor, stay]

theorem terminate_refines (l : RustLifecycle) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.terminate l
      ⦃ o => absOutcome o = terminateLifecycle (abs l) ⦄ := by
  unfold dispatch.dispatcher_lifecycle.DispatcherLifecycle.terminate
  cases hl : l.live <;> simp [hl, terminateLifecycle, stay]

theorem invariant_init : Invariant init := by
  simp [Invariant, init]

/-- `timers ≤ 1` and `timers = n + 1` leave `n = 0`. -/
theorem one_timer {t n : Nat} (hle : t ≤ 1) (h : t = n + 1) : n = 0 := by
  subst h
  exact Nat.le_zero.mp (Nat.le_of_succ_le_succ hle)

theorem invariant_step {s s' : System} (hInv : Invariant s) (hNext : Next s s') : Invariant s' := by
  obtain ⟨⟨hTm, hT1⟩, hClosed, hBS, hBC, hSt, hIdle⟩ := hInv
  rcases s with ⟨⟨inh, sch, live⟩, timers, op, bs, bc, st⟩
  simp only at hTm hT1 hClosed hBS hBC hSt hIdle
  subst hBS hBC hSt
  cases hNext with
  | arrive =>
    cases sch <;> cases live <;> cases op <;>
      simp_all [Invariant, settle, stay, attach, scheduleRefused, shutIfIdle]
  | use h =>
    rcases inh with _ | k
    · simp at h
    · cases sch <;> cases live <;> cases op <;>
        simp_all [Invariant, useExecutor, ensureExecutor, stay]
  | leave h =>
    rcases inh with _ | _ | k
    · simp at h
    · cases sch <;> cases live <;> cases op <;>
        simp_all [Invariant, settle, detach, onIdle, stay, scheduleRefused, shutIfIdle]
    · cases sch <;> cases live <;> cases op <;>
        simp_all [Invariant, settle, detach, onIdle, stay, scheduleRefused, shutIfIdle]
  | fire n h =>
    have hn := one_timer hT1 h
    subst hn
    rcases inh with _ | k <;> cases sch <;> cases live <;> cases op <;>
      simp_all [Invariant, settle, timerFired, stay, scheduleRefused, shutIfIdle]
  | dropTimer n h =>
    have hn := one_timer hT1 h
    subst hn
    rcases inh with _ | k <;> cases sch <;> cases live <;> cases op <;>
      simp_all [Invariant, settle, stay, scheduleRefused, shutIfIdle]
  | closeWithTimer n hOpen h =>
    have hn := one_timer hT1 h
    subst hn hOpen
    rcases inh with _ | k <;> cases sch <;> cases live <;>
      simp_all [Invariant, settle, timerFired, stay, scheduleRefused, shutIfIdle]
  | closeIdle hOpen h =>
    subst hOpen h
    rcases inh with _ | k <;> cases sch <;> cases live <;>
      simp_all [Invariant, settle, stay, scheduleRefused, shutIfIdle]
  | terminate hClosed' =>
    subst hClosed'
    rcases inh with _ | k <;> cases sch <;> cases live <;>
      simp_all [Invariant, settle, terminateLifecycle, stay, scheduleRefused, shutIfIdle]

/-- In the Spec, `detach`, `timerFired` and `scheduleRefused` shut the executor down only when
no inhabitant is left. -/
theorem spec_shutdown_only_when_idle (L : Lifecycle) :
    ((detach L).1 = .shutdownExecutor → (detach L).2.inhabitants = 0) ∧
    ((timerFired L).1 = .shutdownExecutor → (timerFired L).2.inhabitants = 0) ∧
    ((scheduleRefused L).1 = .shutdownExecutor → (scheduleRefused L).2.inhabitants = 0) := by
  rcases L with ⟨n, sch, live⟩
  rcases n with _ | _ | n <;> cases sch <;> cases live <;>
    simp [detach, onIdle, timerFired, scheduleRefused, shutIfIdle, stay]

/-- Carries a Spec fact about a shutdown over to the Rust outcome it abstracts. -/
theorem shutdown_carries {o : RustStep × RustLifecycle} {r : Step × Lifecycle}
    (h : absOutcome o = r) (hr : r.1 = .shutdownExecutor → r.2.inhabitants = 0) :
    o.1 = .ShutdownExecutor → o.2.inhabitants.val = 0 := by
  intro hs
  subst h
  simpa [hs] using hr (by simp [hs])

/-- `noShutdownWithInhabitants` on the Rust steps: only `terminate` shuts a busy executor down. -/
theorem rust_shutdown_only_when_idle (l : RustLifecycle) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.detach l
      ⦃ o => o.1 = .ShutdownExecutor → o.2.inhabitants.val = 0 ⦄ ∧
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.shutdown_timer_fired l
      ⦃ o => o.1 = .ShutdownExecutor → o.2.inhabitants.val = 0 ⦄ ∧
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.schedule_refused l
      ⦃ o => o.1 = .ShutdownExecutor → o.2.inhabitants.val = 0 ⦄ := by
  obtain ⟨hd, ht, hr⟩ := spec_shutdown_only_when_idle (abs l)
  refine ⟨?_, ?_, ?_⟩
  · exact WP.spec_mono (detach_refines l) fun o ho => shutdown_carries ho hd
  · exact WP.spec_mono (shutdown_timer_fired_refines l) fun o ho => shutdown_carries ho ht
  · exact WP.spec_mono (schedule_refused_refines l) fun o ho => shutdown_carries ho hr

/-- `noCreateWithoutInhabitant`: the Rust lifecycle asks for a new executor only for a caller that
holds an inhabitant. -/
theorem rust_creates_only_for_an_inhabitant (l : RustLifecycle) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.ensure_executor l
      ⦃ o => o.1 = .CreateExecutor → l.inhabitants.val > 0 ⦄ := by
  apply WP.spec_mono (ensure_executor_refines l)
  intro o ho hs
  have hStep := congrArg Prod.fst ho
  simp only [absOutcome, hs, absStep] at hStep
  unfold ensureExecutor stay at hStep
  by_cases h0 : l.inhabitants.val = 0
  · simp [h0] at hStep
  · exact Nat.pos_of_ne_zero h0

/-- `noStranded`: after `ensure_executor`, a caller that holds an inhabitant has an executor. -/
theorem rust_inhabitant_gets_an_executor (l : RustLifecycle) (hInh : l.inhabitants.val > 0) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.ensure_executor l ⦃ o => o.2.live = true ⦄ := by
  apply WP.spec_mono (ensure_executor_refines l)
  intro o ho
  have hLive := congrArg (fun p => p.2.live) ho
  simp only [absOutcome, abs] at hLive
  unfold ensureExecutor stay at hLive
  have h0 : l.inhabitants.val ≠ 0 := Nat.pos_iff_ne_zero.mp hInh
  cases hl : l.live <;> simp_all

/-- `idleExecutorIsScheduled` on the Rust step that empties the dispatcher: the last inhabitant
leaving an unscheduled dispatcher asks for a shutdown. -/
theorem rust_last_detach_schedules (l : RustLifecycle) (h1 : l.inhabitants.val = 1)
    (hUnsched : l.schedule = .Unscheduled) :
    dispatch.dispatcher_lifecycle.DispatcherLifecycle.detach l
      ⦃ o => o.1 = .ScheduleShutdown ∧ o.2.inhabitants.val = 0 ∧ o.2.schedule = .Scheduled ⦄ := by
  apply WP.spec_mono (detach_refines l)
  intro o ho
  have hd : detach (abs l) = (.scheduleShutdown, { abs l with inhabitants := 0, schedule := .scheduled }) := by
    simp [detach, onIdle, h1, hUnsched]
  rw [hd] at ho
  rcases o with ⟨st, l'⟩
  simp only [absOutcome, Prod.mk.injEq] at ho
  obtain ⟨hst, hl'⟩ := ho
  refine ⟨(absStep_eq_iff st _).mp hst, ?_, ?_⟩
  · simpa using congrArg Lifecycle.inhabitants hl'
  · exact (absSchedule_eq_iff _ _).mp (by simpa using congrArg Lifecycle.schedule hl')

/-- `noRecreate`: an executor shut down once is never made again. -/
def mutantNoRecreateEnsure (made : Nat) (l : Lifecycle) : Step × Lifecycle :=
  if l.inhabitants = 0 then stay l
  else if l.live = true then stay l
  else if made > 0 then stay l
  else (.createExecutor, { l with live := true })

/-- `ignoreInhabitants`: the timer shuts down without looking at the inhabitants. -/
def mutantIgnoreInhabitantsFired (l : Lifecycle) : Step × Lifecycle :=
  match l.schedule with
  | .scheduled =>
    if l.live = true then (.shutdownExecutor, { l with schedule := .unscheduled, live := false })
    else shutIfIdle { l with schedule := .unscheduled }
  | .rescheduled => (.scheduleShutdown, { l with schedule := .scheduled })
  | .unscheduled => stay l

/-- `forgetSchedule`: the last inhabitant leaves without scheduling a shutdown. -/
def mutantForgetScheduleDetach (l : Lifecycle) : Step × Lifecycle :=
  if l.inhabitants = 0 then stay l
  else stay { l with inhabitants := l.inhabitants - 1 }

/-- After one shutdown an arriving inhabitant is left without an executor (`noStranded`). -/
theorem refutes_mutant_no_recreate :
    (mutantNoRecreateEnsure 1 { inhabitants := 1, schedule := .unscheduled, live := false }).2.live = false ∧
    (ensureExecutor { inhabitants := 1, schedule := .unscheduled, live := false }).2.live = true := by
  decide

/-- The timer shuts a dispatcher down although an inhabitant came back
(`noShutdownWithInhabitants`). -/
theorem refutes_mutant_ignore_inhabitants :
    (mutantIgnoreInhabitantsFired { inhabitants := 1, schedule := .scheduled, live := true }).1 = .shutdownExecutor ∧
    (timerFired { inhabitants := 1, schedule := .scheduled, live := true }).1 = .nothing := by
  decide

/-- The idle executor is left with no shutdown scheduled (`idleExecutorIsScheduled`). -/
theorem refutes_mutant_forget_schedule :
    let after := (mutantForgetScheduleDetach { inhabitants := 1, schedule := .unscheduled, live := true }).2
    (after.inhabitants = 0 ∧ after.live = true ∧ after.schedule = .unscheduled) ∧
    (detach { inhabitants := 1, schedule := .unscheduled, live := true }).2.schedule = .scheduled := by
  decide

abbrev RustJoin := dispatch.creation_join.CreationJoin

@[simp] def absJoin : RustJoin → Option JoinStep
  | .Wait => some .waiting
  | .Race => some .racing
  | .Refuse => none

/-- A caller on another context than the creating one does what `joinCreation` says. -/
theorem creation_join_refines (owner : Option Std.Usize) (caller : Std.Usize) (canBlock : Bool)
    (h : owner ≠ some caller) :
    ∃ j, dispatch.creation_join.CreationJoin.of owner (some caller) canBlock = ok j ∧
      absJoin j = some (joinCreation canBlock) := by
  cases owner with
  | none => cases canBlock <;> simp [dispatch.creation_join.CreationJoin.of, joinCreation]
  | some o =>
    have hne : o ≠ caller := fun e => h (by rw [e])
    cases canBlock <;> simp [dispatch.creation_join.CreationJoin.of, joinCreation, hne]

/-- The creating context called back from the factory is refused, whether or not the host can
block: waiting would wait for itself. -/
theorem creation_join_refuses_reentry (context : Std.Usize) (canBlock : Bool) :
    dispatch.creation_join.CreationJoin.of (some context) (some context) canBlock = ok .Refuse := by
  simp [dispatch.creation_join.CreationJoin.of]

/-- A caller the host does not name is never refused and never waits. -/
theorem creation_join_races_an_unnamed_caller (owner : Option Std.Usize) (canBlock : Bool) :
    dispatch.creation_join.CreationJoin.of owner none canBlock = ok .Race := by
  simp [dispatch.creation_join.CreationJoin.of]

/-- `refuseWithoutWaiting`: on a host that cannot block, a caller on another context is refused
(`noStranded`); `CreationJoin::of` makes it race. -/
theorem refutes_mutant_refuse_without_waiting (owner : Option Std.Usize) (caller : Std.Usize)
    (h : owner ≠ some caller) :
    dispatch.creation_join.CreationJoin.of owner (some caller) false ≠ ok .Refuse := by
  cases owner with
  | none => simp [dispatch.creation_join.CreationJoin.of]
  | some o =>
    have hne : o ≠ caller := fun e => h (by rw [e])
    simp [dispatch.creation_join.CreationJoin.of, hne]

end DispatcherLifecycle.Proofs
