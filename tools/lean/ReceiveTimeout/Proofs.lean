import HeavyQueueGuard
/-
Proofs about `ReceiveTimeoutState`
(`crates/fraktor-actor-kernel-domain/src/receive_timeout/receive_timeout_state.rs`, #1704),
against the Spec translated from `crates/fraktor-actor/specs/receive_timeout.qnt`:

| `receive_timeout.qnt`           | theorem                                          |
|---------------------------------|--------------------------------------------------|
| `checked(s, t, reschedule)`     | `check_refines`, `needs_schedule_refines`        |
| `init`                          | `new_refines`, `init_satisfies_invariant`        |
| `setTimeout(s)`                 | `rust_set_timeout_refines`                       |
| `processInfluencing`            | `rust_process_influencing_refines`               |
| `processNotInfluencing`         | `rust_process_not_influencing_refines`           |
| `deadlineComes`                 | `rust_deadline_comes_refines`, `mark_fired_refines` |
| `childTerminated(change, s)`    | `rust_child_terminated_refines`, `set_receive_timeout_refines` |
| `restart`                       | `rust_restart_refines`                           |
| `stop`                          | `rust_stop_clears_entry_refines`, `rust_stop_refines`, `cancel_task_refines` |
| `scheduledOnlyWhenFinite` (I1)  | `reachable_scheduled_only_when_finite`           |
| `oneMessagePerFiring` (I4)      | `reachable_one_message_per_firing`               |
| `notInfluencingKeepsDeadline` (I2) | `reachable_not_influencing_keeps_deadline`    |
| `influencingReschedules` (I2)   | `reachable_influencing_reschedules`              |
| `setTimeoutMatchesTask` (I3)    | `reachable_set_timeout_matches_task`             |
| `stoppedHasNoDeadline`          | `reachable_stopped_has_no_deadline`              |
| `childTerminatedKeepsTask` (I5) | `reachable_child_terminated_keeps_task`          |

Layer 1 proves each Aeneas-extracted `ReceiveTimeoutState` method against `Spec.checked`
and version-advancement semantics (including `wrapping_add(1) ≠ self` for all `u32`).
Layer 2 proves the composed actor-cell transitions driven by `Executor`, scoped to paths
where any required scheduling has a positive finite timeout accepted by the scheduler with a
computable deadline (excluding the zero-timeout immediate-firing branch and the `i32::MAX`-tick
rejection / uncomputable-deadline error paths that return before `check`; for `restart`, further
scoped to restarts whose `post_restart` hook does not change the receive timeout setting,
matching `Spec.restart` in `receive_timeout.qnt`).
Layer 3 proves all 8 pure state-machine invariants hold on `initState`, are preserved by
every `Spec.Step`, and therefore hold on every `Spec.Reachable` state.
-/
import ReceiveTimeout.Funs
import ReceiveTimeout.Spec

namespace ReceiveTimeout.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open receive_timeout.receive_timeout_setting
open receive_timeout.receive_timeout_task
open receive_timeout.receive_timeout_state

/-! ## Abstraction maps from extracted Rust types to `ReceiveTimeout.Spec` -/

/-- Abstracts Rust `ReceiveTimeoutSetting` to `Spec.Setting`. -/
def absSetting : ReceiveTimeoutSetting → Spec.Setting
  | .Undefined => .undefined
  | .Infinite => .infinite
  | .Finite _ => .finite

/-- Abstracts Rust `ReceiveTimeoutTask` to `Spec.Task`. -/
def absTask : ReceiveTimeoutTask → Spec.Task
  | .Empty => .empty
  | .Scheduled _ _ => .scheduled
  | .Fired => .fired

/-! ## Basic helpers for `U32.wrapping_add` and `ReceiveTimeoutTask` equality -/

/- Informal: adding 1 modulo `2^32` always changes a `u32`, because `1 ≢ 0 (mod 2^32)`. -/
theorem wrapping_add_one_ne (v : Std.U32) :
    core.num.U32.wrapping_add v 1#u32 ≠ v := by
  intro h
  have hbv : (core.num.U32.wrapping_add v 1#u32).bv = v.bv := congrArg UScalar.bv h
  simp only [core.num.U32.wrapping_add, UScalar.wrapping_add] at hbv
  have hval := congrArg BitVec.toNat hbv
  rw [BitVec.toNat_add] at hval
  have h1 : (1#u32).bv.toNat = 1 := by decide
  have hv : v.bv.toNat < 2 ^ 32 := v.bv.isLt
  simp only [h1] at hval
  by_cases hlt : v.bv.toNat + 1 < 2 ^ 32
  · rw [Nat.mod_eq_of_lt hlt] at hval
    scalar_tac
  · have hmax : v.bv.toNat + 1 = 2 ^ 32 := by scalar_tac
    rw [hmax, Nat.mod_self] at hval
    scalar_tac

/- Informal: comparing a `ReceiveTimeoutTask` against `Empty` returns `true` iff it is `Empty`. -/
theorem task_eq_empty (t : ReceiveTimeoutTask) :
    ReceiveTimeoutTask.Insts.CoreCmpPartialEqReceiveTimeoutTask.eq t .Empty =
      ok (decide (absTask t = .empty)) := by
  cases t <;>
    simp [ReceiveTimeoutTask.Insts.CoreCmpPartialEqReceiveTimeoutTask.eq,
      ReceiveTimeoutTask.read_discriminant, absTask]

/- Informal: `t != Empty` is the boolean negation of `t == Empty`. -/
theorem task_ne_empty (t : ReceiveTimeoutTask) :
    core.cmp.PartialEq.ne.trait_default
      ReceiveTimeoutTask.Insts.CoreCmpPartialEqReceiveTimeoutTask t .Empty =
      ok (decide (absTask t ≠ .empty)) := by
  simp only [core.cmp.PartialEq.ne.trait_default, core.cmp.PartialEq.ne.default,
    task_eq_empty, bind_tc_ok]
  cases t <;> simp [absTask]

/-! ## Layer 1: Primitive `ReceiveTimeoutState` methods refine `Spec` -/

theorem new_refines (timeout : ReceiveTimeoutSetting) :
    ReceiveTimeoutState.new timeout =
      ok { timeout := timeout, task := .Empty, version := 1#u32 } := rfl

theorem setting_refines (s : ReceiveTimeoutState) :
    ReceiveTimeoutState.setting s = ok s.timeout := rfl

theorem version_refines (s : ReceiveTimeoutState) :
    ReceiveTimeoutState.impl.version s = ok s.version := rfl

/- Informal: `scheduled` returns `some` iff the task is `Scheduled`. -/
theorem scheduled_refines (s : ReceiveTimeoutState) :
    (∀ d t, s.task = .Scheduled d t → ReceiveTimeoutState.scheduled s = ok (some (d, t))) ∧
    (absTask s.task ≠ .scheduled → ReceiveTimeoutState.scheduled s = ok none) := by
  cases h : s.task with
  | Empty =>
    constructor
    · intro d t heq; cases heq
    · intro _; simp [ReceiveTimeoutState.scheduled, h]
  | Scheduled d0 t0 =>
    constructor
    · intro d t heq
      cases heq
      simp [ReceiveTimeoutState.scheduled, h]
    · intro hne
      exact absurd rfl hne
  | Fired =>
    constructor
    · intro d t heq; cases heq
    · intro _; simp [ReceiveTimeoutState.scheduled, h]

/- Informal: `set_receive_timeout` replaces `timeout`, leaves `task` untouched (I5),
and advances `version` so `version' ≠ version`. -/
theorem set_receive_timeout_refines (s : ReceiveTimeoutState) (timeout : ReceiveTimeoutSetting) :
    ∃ s', ReceiveTimeoutState.set_receive_timeout s timeout = ok s' ∧
      s'.timeout = timeout ∧
      s'.task = s.task ∧
      s'.version = core.num.U32.wrapping_add s.version 1#u32 ∧
      s'.version ≠ s.version := by
  refine ⟨{ s with timeout := timeout, version := core.num.U32.wrapping_add s.version 1#u32 },
    ?_, rfl, rfl, rfl, wrapping_add_one_ne s.version⟩
  simp [ReceiveTimeoutState.set_receive_timeout, lift]

/- Informal: `cancel_task` sets `task` to `Empty`, preserves `timeout`, and advances `version`
iff `task` was not already `Empty`. -/
theorem cancel_task_refines (s : ReceiveTimeoutState) :
    ∃ s', ReceiveTimeoutState.cancel_task s = ok s' ∧
      s'.timeout = s.timeout ∧
      s'.task = .Empty ∧
      (s.task = .Empty → s' = s) ∧
      (s.task ≠ .Empty → s'.version = core.num.U32.wrapping_add s.version 1#u32) := by
  rcases s with ⟨timeout, task, version⟩
  cases task with
  | Empty =>
    refine ⟨⟨timeout, .Empty, version⟩, ?_, rfl, rfl, fun _ => rfl, fun h => absurd rfl h⟩
    simp [ReceiveTimeoutState.cancel_task, task_ne_empty, absTask]
  | Scheduled d t =>
    refine ⟨⟨timeout, .Empty, core.num.U32.wrapping_add version 1#u32⟩,
      ?_, rfl, rfl, (fun h => by cases h), fun _ => rfl⟩
    simp [ReceiveTimeoutState.cancel_task, task_ne_empty, absTask, lift]
  | Fired =>
    refine ⟨⟨timeout, .Empty, core.num.U32.wrapping_add version 1#u32⟩,
      ?_, rfl, rfl, (fun h => by cases h), fun _ => rfl⟩
    simp [ReceiveTimeoutState.cancel_task, task_ne_empty, absTask, lift]

/- Informal: `clear_scheduled` turns `Scheduled` into `Empty` without changing `timeout` or `version`,
and leaves `Empty` and `Fired` untouched. -/
theorem clear_scheduled_refines (s : ReceiveTimeoutState) :
    ∃ s', ReceiveTimeoutState.clear_scheduled s = ok s' ∧
      s'.timeout = s.timeout ∧
      s'.version = s.version ∧
      (absTask s.task = .scheduled → s'.task = .Empty) ∧
      (absTask s.task ≠ .scheduled → s' = s) := by
  rcases s with ⟨timeout, task, version⟩
  cases task with
  | Empty =>
    refine ⟨⟨timeout, .Empty, version⟩, ?_, rfl, rfl, fun h => by simp [absTask] at h, fun _ => rfl⟩
    simp [ReceiveTimeoutState.clear_scheduled]
  | Scheduled d t =>
    refine ⟨⟨timeout, .Empty, version⟩, ?_, rfl, rfl, fun _ => rfl, fun h => absurd rfl h⟩
    simp [ReceiveTimeoutState.clear_scheduled]
  | Fired =>
    refine ⟨⟨timeout, .Fired, version⟩, ?_, rfl, rfl, fun h => by simp [absTask] at h, fun _ => rfl⟩
    simp [ReceiveTimeoutState.clear_scheduled]

/- Informal: `needs_schedule` returns `true` iff `Spec.checked` produces a new scheduling (`epoch + 1`). -/
theorem needs_schedule_refines (s : ReceiveTimeoutState) (reschedule : Bool) :
    ReceiveTimeoutState.needs_schedule s reschedule =
      ok (decide ((Spec.checked (absSetting s.timeout) (absTask s.task) reschedule).2 = 1)) := by
  rcases s with ⟨timeout, task, version⟩
  cases timeout <;> cases task <;> cases reschedule <;>
    simp [ReceiveTimeoutState.needs_schedule, task_eq_empty, absSetting, absTask, Spec.checked]

/- Informal: `check` with `some deadline` matches `Spec.checked`:
for `Finite`, it schedules and advances `version` iff `reschedule || task == Empty`,
leaving `s` unchanged otherwise; for `Undefined`/`Infinite`, it cancels to `Empty`. -/
theorem check_refines (s : ReceiveTimeoutState) (reschedule : Bool) (deadline : core.time.Duration) :
    ∃ s', ReceiveTimeoutState.check s reschedule (some deadline) = ok s' ∧
      s'.timeout = s.timeout ∧
      absTask s'.task = (Spec.checked (absSetting s.timeout) (absTask s.task) reschedule).1 ∧
      ((Spec.checked (absSetting s.timeout) (absTask s.task) reschedule).2 = 1 →
        s'.version = core.num.U32.wrapping_add s.version 1#u32 ∧ s'.version ≠ s.version) ∧
      (absSetting s.timeout = .finite →
        (Spec.checked (absSetting s.timeout) (absTask s.task) reschedule).2 = 0 →
        s' = s) := by
  rcases s with ⟨timeout, task, version⟩
  cases timeout with
  | Undefined =>
    obtain ⟨s', hcall, hto, htask, _, _⟩ := cancel_task_refines ⟨.Undefined, task, version⟩
    refine ⟨s', ?_, hto, ?_, fun h => by simp [absSetting, Spec.checked] at h,
      fun h => by simp [absSetting] at h⟩
    · simp [ReceiveTimeoutState.check, hcall]
    · simp [htask, absTask, absSetting, Spec.checked]
  | Infinite =>
    obtain ⟨s', hcall, hto, htask, _, _⟩ := cancel_task_refines ⟨.Infinite, task, version⟩
    refine ⟨s', ?_, hto, ?_, fun h => by simp [absSetting, Spec.checked] at h,
      fun h => by simp [absSetting] at h⟩
    · simp [ReceiveTimeoutState.check, hcall]
    · simp [htask, absTask, absSetting, Spec.checked]
  | Finite dur =>
    cases reschedule with
    | true =>
      refine ⟨⟨.Finite dur, .Scheduled deadline dur, core.num.U32.wrapping_add version 1#u32⟩,
        ?_, rfl, ?_, fun _ => ⟨rfl, wrapping_add_one_ne version⟩,
        fun _ h => by simp [absSetting, Spec.checked] at h⟩
      · simp [ReceiveTimeoutState.check, lift]
      · simp [absTask, absSetting, Spec.checked]
    | false =>
      cases task with
      | Empty =>
        refine ⟨⟨.Finite dur, .Scheduled deadline dur, core.num.U32.wrapping_add version 1#u32⟩,
          ?_, rfl, ?_, fun _ => ⟨rfl, wrapping_add_one_ne version⟩,
          fun _ h => by simp [absSetting, absTask, Spec.checked] at h⟩
        · simp [ReceiveTimeoutState.check, task_eq_empty, absTask, lift]
        · simp [absTask, absSetting, Spec.checked]
      | Scheduled d0 t0 =>
        refine ⟨⟨.Finite dur, .Scheduled d0 t0, version⟩, ?_, rfl, ?_,
          fun h => by simp [absSetting, absTask, Spec.checked] at h,
          fun _ _ => rfl⟩
        · simp [ReceiveTimeoutState.check, task_eq_empty, absTask]
        · simp [absTask, absSetting, Spec.checked]
      | Fired =>
        refine ⟨⟨.Finite dur, .Fired, version⟩, ?_, rfl, ?_,
          fun h => by simp [absSetting, absTask, Spec.checked] at h,
          fun _ _ => rfl⟩
        · simp [ReceiveTimeoutState.check, task_eq_empty, absTask]
        · simp [absTask, absSetting, Spec.checked]

/- Informal: `check` with `none` deadline (past clock range) never produces a `Scheduled` task
when it attempts to schedule or cancel. -/
theorem check_none_never_schedules (s : ReceiveTimeoutState) (reschedule : Bool) :
    ∃ s', ReceiveTimeoutState.check s reschedule none = ok s' ∧
      (reschedule = true ∨ s.task = .Empty ∨ absSetting s.timeout ≠ .finite →
        s'.task = .Empty) := by
  rcases s with ⟨timeout, task, version⟩
  cases timeout with
  | Undefined =>
    obtain ⟨s', hcall, _, htask, _, _⟩ := cancel_task_refines ⟨.Undefined, task, version⟩
    exact ⟨s', by simp [ReceiveTimeoutState.check, hcall], fun _ => htask⟩
  | Infinite =>
    obtain ⟨s', hcall, _, htask, _, _⟩ := cancel_task_refines ⟨.Infinite, task, version⟩
    exact ⟨s', by simp [ReceiveTimeoutState.check, hcall], fun _ => htask⟩
  | Finite dur =>
    cases reschedule with
    | true =>
      refine ⟨⟨.Finite dur, .Empty, core.num.U32.wrapping_add version 1#u32⟩,
        by simp [ReceiveTimeoutState.check, lift], fun _ => rfl⟩
    | false =>
      cases task with
      | Empty =>
        refine ⟨⟨.Finite dur, .Empty, core.num.U32.wrapping_add version 1#u32⟩,
          by simp [ReceiveTimeoutState.check, task_eq_empty, absTask, lift], fun _ => rfl⟩
      | Scheduled d0 t0 =>
        refine ⟨⟨.Finite dur, .Scheduled d0 t0, version⟩,
          by simp [ReceiveTimeoutState.check, task_eq_empty, absTask], ?_⟩
        intro h
        rcases h with h | h | h
        · cases h
        · cases h
        · exact absurd rfl h
      | Fired =>
        refine ⟨⟨.Finite dur, .Fired, version⟩,
          by simp [ReceiveTimeoutState.check, task_eq_empty, absTask], ?_⟩
        intro h
        rcases h with h | h | h
        · cases h
        · cases h
        · exact absurd rfl h

/- Informal: `check_zero_timeout` signals immediate firing and moves to `Fired` iff
`reschedule || task == Empty`; otherwise returns `false` and keeps `s` unchanged. -/
theorem check_zero_timeout_refines (s : ReceiveTimeoutState) (reschedule : Bool) :
    ∃ sendNow s', ReceiveTimeoutState.check_zero_timeout s reschedule = ok (sendNow, s') ∧
      sendNow = (reschedule || decide (absTask s.task = .empty)) ∧
      (sendNow = true → s'.task = .Fired ∧ s'.version ≠ s.version) ∧
      (sendNow = false → s' = s) := by
  rcases s with ⟨timeout, task, version⟩
  cases reschedule with
  | true =>
    refine ⟨true, ⟨timeout, .Fired, core.num.U32.wrapping_add version 1#u32⟩,
      by simp [ReceiveTimeoutState.check_zero_timeout, lift], rfl,
      fun _ => ⟨rfl, wrapping_add_one_ne version⟩, fun h => by cases h⟩
  | false =>
    cases task with
    | Empty =>
      refine ⟨true, ⟨timeout, .Fired, core.num.U32.wrapping_add version 1#u32⟩,
        by simp [ReceiveTimeoutState.check_zero_timeout, task_eq_empty, absTask, lift], rfl,
        fun _ => ⟨rfl, wrapping_add_one_ne version⟩, fun h => by cases h⟩
    | Scheduled d t =>
      refine ⟨false, ⟨timeout, .Scheduled d t, version⟩,
        by simp [ReceiveTimeoutState.check_zero_timeout, task_eq_empty, absTask], rfl,
        (fun h => by cases h), fun _ => rfl⟩
    | Fired =>
      refine ⟨false, ⟨timeout, .Fired, version⟩,
        by simp [ReceiveTimeoutState.check_zero_timeout, task_eq_empty, absTask], rfl,
        (fun h => by cases h), fun _ => rfl⟩

/- Informal: `move_deadline` updates only the deadline inside `Scheduled`, preserving
`timeout`, `version`, and `absTask`. -/
theorem move_deadline_preserves_state (s : ReceiveTimeoutState) (deadline : core.time.Duration) :
    ∃ s', ReceiveTimeoutState.move_deadline s deadline = ok s' ∧
      s'.timeout = s.timeout ∧
      s'.version = s.version ∧
      absTask s'.task = absTask s.task := by
  rcases s with ⟨timeout, task, version⟩
  cases task with
  | Empty =>
    exact ⟨⟨timeout, .Empty, version⟩, by simp [ReceiveTimeoutState.move_deadline], rfl, rfl, rfl⟩
  | Scheduled d t =>
    exact ⟨⟨timeout, .Scheduled deadline t, version⟩,
      by simp [ReceiveTimeoutState.move_deadline], rfl, rfl, rfl⟩
  | Fired =>
    exact ⟨⟨timeout, .Fired, version⟩, by simp [ReceiveTimeoutState.move_deadline], rfl, rfl, rfl⟩

/- Informal: `mark_fired` moves `task` to `Fired`, preserving `timeout` and `version`,
so `scheduled` becomes `none` and the deadline cannot fire a second time (I4). -/
theorem mark_fired_refines (s : ReceiveTimeoutState) :
    ∃ s', ReceiveTimeoutState.mark_fired s = ok s' ∧
      s'.timeout = s.timeout ∧
      s'.task = .Fired ∧
      s'.version = s.version ∧
      ReceiveTimeoutState.scheduled s' = ok none := by
  refine ⟨{ s with task := .Fired }, rfl, rfl, rfl, rfl, ?_⟩
  simp [ReceiveTimeoutState.scheduled]

/-! ## Layer 2: Composed ActorCell transitions refine `receive_timeout.qnt` actions -/

/- Informal: `setTimeout(newTimeout)` sets the timeout (advancing `version` so `changed = true`),
and then `check(true, some deadline)` schedules iff `newTimeout` is `Finite` and cancels otherwise (I3). -/
theorem rust_set_timeout_refines (s : ReceiveTimeoutState) (newTimeout : ReceiveTimeoutSetting)
    (deadline : core.time.Duration) :
    ∃ s1 s2,
      ReceiveTimeoutState.set_receive_timeout s newTimeout = ok s1 ∧
      s1.version ≠ s.version ∧
      ReceiveTimeoutState.check s1 true (some deadline) = ok s2 ∧
      absSetting s2.timeout = absSetting newTimeout ∧
      absTask s2.task = (Spec.checked (absSetting newTimeout) (absTask s.task) true).1 ∧
      (absSetting newTimeout = .finite →
        absTask s2.task = .scheduled ∧ s2.version ≠ s1.version) ∧
      (absSetting newTimeout ≠ .finite → absTask s2.task = .empty) := by
  obtain ⟨s1, hset, hto1, htask1, _, hne1⟩ := set_receive_timeout_refines s newTimeout
  obtain ⟨s2, hchk, hto2, htask2, hinc2, _⟩ := check_refines s1 true deadline
  refine ⟨s1, s2, hset, hne1, hchk, ?_, ?_, ?_, ?_⟩
  · rw [hto2, hto1]
  · rw [htask2, hto1, htask1]
  · intro hfin
    rw [hto1, hfin] at htask2 hinc2
    exact ⟨by simpa [Spec.checked] using htask2, (hinc2 (by simp [Spec.checked])).2⟩
  · intro hnotfin
    rw [hto1] at htask2
    cases h : absSetting newTimeout with
    | finite => exact absurd h hnotfin
    | undefined => simpa [h, Spec.checked] using htask2
    | infinite => simpa [h, Spec.checked] using htask2

/- Informal: `processInfluencing` cancels before handling (`cancel_task`) and then checks
with `reschedule = true` (`check true`), rescheduling with a new version when `Finite` (I2). -/
theorem rust_process_influencing_refines (s : ReceiveTimeoutState) (deadline : core.time.Duration) :
    ∃ s1 s2,
      ReceiveTimeoutState.cancel_task s = ok s1 ∧
      ReceiveTimeoutState.check s1 true (some deadline) = ok s2 ∧
      s2.timeout = s.timeout ∧
      absTask s2.task = (Spec.checked (absSetting s.timeout) .empty true).1 ∧
      (absSetting s.timeout = .finite →
        absTask s2.task = .scheduled ∧ s2.version ≠ s1.version) := by
  obtain ⟨s1, hcan, hto1, htask1, _, _⟩ := cancel_task_refines s
  obtain ⟨s2, hchk, hto2, htask2, hinc2, _⟩ := check_refines s1 true deadline
  refine ⟨s1, s2, hcan, hchk, hto2.trans hto1, ?_, ?_⟩
  · rw [htask2, hto1, htask1]; rfl
  · intro hfin
    rw [hto1, hfin] at htask2 hinc2
    exact ⟨by simpa [Spec.checked] using htask2, (hinc2 (by simp [Spec.checked])).2⟩

/- Informal: `processNotInfluencing` skips pre-cancel and calls `check false`:
when `task ≠ Empty` and `setting = Finite`, the state (task, deadline, version) is unchanged (I2). -/
theorem rust_process_not_influencing_refines (s : ReceiveTimeoutState) (deadline : core.time.Duration) :
    ∃ s',
      ReceiveTimeoutState.check s false (some deadline) = ok s' ∧
      s'.timeout = s.timeout ∧
      absTask s'.task = (Spec.checked (absSetting s.timeout) (absTask s.task) false).1 ∧
      (absTask s.task ≠ .empty → absSetting s.timeout = .finite → s' = s) := by
  obtain ⟨s', hchk, hto, htask, _, hkeep⟩ := check_refines s false deadline
  refine ⟨s', hchk, hto, htask, ?_⟩
  intro hne hfin
  apply hkeep hfin
  cases ht : absTask s.task with
  | empty => exact absurd ht hne
  | scheduled => simp [hfin, Spec.checked]
  | fired => simp [hfin, Spec.checked]

/- Informal: `deadlineComes` fires only when `scheduled` returns `some`, transitions to `Fired`,
and immediately clears `scheduled` to `none` (I4). -/
theorem rust_deadline_comes_refines (s : ReceiveTimeoutState) (d t : core.time.Duration)
    (hsched : ReceiveTimeoutState.scheduled s = ok (some (d, t))) :
    absTask s.task = .scheduled ∧
    ∃ s', ReceiveTimeoutState.mark_fired s = ok s' ∧
      s'.timeout = s.timeout ∧
      absTask s'.task = .fired ∧
      ReceiveTimeoutState.scheduled s' = ok none := by
  have htask : absTask s.task = .scheduled := by
    cases ht : s.task with
    | Empty => simp [ReceiveTimeoutState.scheduled, ht] at hsched
    | Scheduled _ _ => rfl
    | Fired => simp [ReceiveTimeoutState.scheduled, ht] at hsched
  obtain ⟨s', hmf, hto, htask', _, hnone⟩ := mark_fired_refines s
  exact ⟨htask, s', hmf, hto, by simp [htask', absTask], hnone⟩

/- Informal: `childTerminated(change, hookSetting)` updates `timeout` only when `change = true`
and never cancels, schedules, or fires `task` (I5). -/
theorem rust_child_terminated_refines (s : ReceiveTimeoutState)
    (change : Bool) (hookSetting : ReceiveTimeoutSetting) :
    ∃ s',
      (if change then ReceiveTimeoutState.set_receive_timeout s hookSetting else ok s) = ok s' ∧
      s'.timeout = (if change then hookSetting else s.timeout) ∧
      s'.task = s.task := by
  cases change with
  | false => exact ⟨s, rfl, rfl, rfl⟩
  | true =>
    obtain ⟨s', hset, hto, htask, _, _⟩ := set_receive_timeout_refines s hookSetting
    exact ⟨s', hset, hto, htask⟩

/- Informal: `restart` (scoped to restarts whose `post_restart` hook does not change the
receive timeout setting, matching `Spec.restart`) runs the failed influencing message check
(`cancel_task` then `check true`) and then `finishRecreate`'s `check true`; the setting survives
and `task` matches `Spec.restart`. -/
theorem rust_restart_refines (s : ReceiveTimeoutState) (d1 d2 : core.time.Duration) :
    ∃ s1 s2 s3,
      ReceiveTimeoutState.cancel_task s = ok s1 ∧
      ReceiveTimeoutState.check s1 true (some d1) = ok s2 ∧
      ReceiveTimeoutState.check s2 true (some d2) = ok s3 ∧
      s3.timeout = s.timeout ∧
      absTask s3.task =
        (Spec.checked (absSetting s.timeout)
          (Spec.checked (absSetting s.timeout) .empty true).1 true).1 := by
  obtain ⟨s1, hcan, hto1, htask1, _, _⟩ := cancel_task_refines s
  obtain ⟨s2, hchk1, hto2, htask2, _, _⟩ := check_refines s1 true d1
  obtain ⟨s3, hchk2, hto3, htask3, _, _⟩ := check_refines s2 true d2
  refine ⟨s1, s2, s3, hcan, hchk1, hchk2, (hto3.trans hto2).trans hto1, ?_⟩
  rw [htask3, hto2, hto1, htask2, hto1, htask1]
  rfl

/- Informal: `stop` cancels the task, leaving `Empty` and `scheduled = none` (`stoppedHasNoDeadline`). -/
theorem rust_stop_refines (s : ReceiveTimeoutState) :
    ∃ s',
      ReceiveTimeoutState.cancel_task s = ok s' ∧
      absTask s'.task = .empty ∧
      ReceiveTimeoutState.scheduled s' = ok none := by
  obtain ⟨s', hcan, _, htask, _, _⟩ := cancel_task_refines s
  refine ⟨s', hcan, by simp [htask, absTask], by simp [ReceiveTimeoutState.scheduled, htask]⟩

/-- Reads the actor's receive timeout setting from `Executor`'s optional state map entry,
defaulting to `Undefined` when absent (`Executor::receive_timeout_setting`). -/
def entrySetting : Option ReceiveTimeoutState → ReceiveTimeoutSetting
  | some s => s.timeout
  | none => .Undefined

/-- Reads the actor's receive timeout task from `Executor`'s optional state map entry,
defaulting to `Empty` when absent. -/
def entryTask : Option ReceiveTimeoutState → ReceiveTimeoutTask
  | some s => s.task
  | none => .Empty

/-- Models `Executor::clear_receive_timeout`, which removes the actor's entry from
`receive_timeouts` on stop. -/
def clearReceiveTimeoutEntry (_ : Option ReceiveTimeoutState) : Option ReceiveTimeoutState :=
  none

/- Informal: `stop` (`Executor::clear_receive_timeout`) removes the actor's `ReceiveTimeoutState`
entry, clearing any scheduled deadline (`task = Empty`) and resetting the observed setting to
`Undefined` (`Executor::receive_timeout_setting`), matching `Spec.stop`. -/
theorem rust_stop_clears_entry_refines (entry : Option ReceiveTimeoutState) (st : Spec.State) :
    let entry' := clearReceiveTimeoutEntry entry
    entry' = none ∧
    absSetting (entrySetting entry') = (Spec.stop st).setting ∧
    absTask (entryTask entry') = (Spec.stop st).task ∧
    entrySetting entry' = .Undefined ∧
    entryTask entry' = .Empty := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-! ## Layer 3: Inductive invariants of `ReceiveTimeout.Spec` (all 8 pure invariants) -/

/- Informal: `initState` has `task = empty`, `firesThisEpoch = 0`, `alive = true`, `lastAction = init`,
`armed = false` with no setting, so every invariant holds trivially. -/
theorem init_satisfies_invariant : Spec.InductiveInvariant Spec.initState := by
  refine ⟨⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩, ?_⟩
  · intro h; cases h
  · simp [Spec.OneMessagePerFiring, Spec.initState]
  · intro h; cases h
  · intro h; cases h
  · trivial
  · exact Or.inl rfl
  · trivial
  · intro _; exact ⟨rfl, rfl, rfl⟩
  · intro h; cases h

/- Informal: every `Spec.Step` preserves `Spec.InductiveInvariant`. Each transition is checked by
splitting on the record `armed`, the setting, and the task: an actor that is not armed has no
setting and no task (`UnarmedHasNoState`), so its gated check changes nothing, and an armed one
takes the cancel and check of `receive_timeout.qnt`. -/
theorem step_preserves_invariant {st st' : Spec.State}
    (hinv : Spec.InductiveInvariant st) (hstep : Spec.Step st st') :
    Spec.InductiveInvariant st' := by
  rcases st with ⟨setting, task, epoch, fires, alive, last, prevTask, prevEpoch, unchecked, armed⟩
  rcases hinv with ⟨⟨hI1, hI4, _hI2a, _hI2b, _hI3, _hStop, _hI5, hU⟩, hZero⟩
  simp only [Spec.ScheduledOnlyWhenFinite, Spec.OneMessagePerFiring, Spec.UnarmedHasNoState,
    Spec.ScheduledMeansZeroFires] at hI1 hI4 hU hZero
  cases hstep with
  | setTimeout s halive =>
    cases armed <;> cases setting <;> cases task <;> cases s <;>
      simp_all [Spec.InductiveInvariant, Spec.Invariant, Spec.ScheduledOnlyWhenFinite,
        Spec.OneMessagePerFiring, Spec.NotInfluencingKeepsDeadline, Spec.InfluencingReschedules,
        Spec.SetTimeoutMatchesTask, Spec.StoppedHasNoDeadline, Spec.ChildTerminatedKeepsTask,
        Spec.UnarmedHasNoState, Spec.ScheduledMeansZeroFires, Spec.setTimeout, Spec.setTimeoutIn,
        Spec.checked]
  | setTimeoutNotInfluencing s halive =>
    cases armed <;> cases setting <;> cases task <;> cases s <;>
      simp_all [Spec.InductiveInvariant, Spec.Invariant, Spec.ScheduledOnlyWhenFinite,
        Spec.OneMessagePerFiring, Spec.NotInfluencingKeepsDeadline, Spec.InfluencingReschedules,
        Spec.SetTimeoutMatchesTask, Spec.StoppedHasNoDeadline, Spec.ChildTerminatedKeepsTask,
        Spec.UnarmedHasNoState, Spec.ScheduledMeansZeroFires, Spec.setTimeoutNotInfluencing,
        Spec.setTimeoutIn, Spec.checked]
  | processInfluencing halive =>
    cases armed <;> cases setting <;> cases task <;>
      simp_all [Spec.InductiveInvariant, Spec.Invariant, Spec.ScheduledOnlyWhenFinite,
        Spec.OneMessagePerFiring, Spec.NotInfluencingKeepsDeadline, Spec.InfluencingReschedules,
        Spec.SetTimeoutMatchesTask, Spec.StoppedHasNoDeadline, Spec.ChildTerminatedKeepsTask,
        Spec.UnarmedHasNoState, Spec.ScheduledMeansZeroFires, Spec.processInfluencing,
        Spec.gatedCheck, Spec.checked]
  | processNotInfluencing halive =>
    cases armed <;> cases setting <;> cases task <;>
      simp_all [Spec.InductiveInvariant, Spec.Invariant, Spec.ScheduledOnlyWhenFinite,
        Spec.OneMessagePerFiring, Spec.NotInfluencingKeepsDeadline, Spec.InfluencingReschedules,
        Spec.SetTimeoutMatchesTask, Spec.StoppedHasNoDeadline, Spec.ChildTerminatedKeepsTask,
        Spec.UnarmedHasNoState, Spec.ScheduledMeansZeroFires, Spec.processNotInfluencing,
        Spec.gatedCheck, Spec.checked]
  | deadlineComes halive hsched =>
    cases armed <;> cases setting <;> cases task <;>
      simp_all [Spec.InductiveInvariant, Spec.Invariant, Spec.ScheduledOnlyWhenFinite,
        Spec.OneMessagePerFiring, Spec.NotInfluencingKeepsDeadline, Spec.InfluencingReschedules,
        Spec.SetTimeoutMatchesTask, Spec.StoppedHasNoDeadline, Spec.ChildTerminatedKeepsTask,
        Spec.UnarmedHasNoState, Spec.ScheduledMeansZeroFires, Spec.deadlineComes]
  | childTerminated change s halive =>
    refine ⟨⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩, ?_⟩
    · intro hsched
      have hprev := hI1 hsched
      simp only [Spec.childTerminated] at hsched ⊢
      cases change with
      | false =>
        rcases hprev with hfin | hunch
        · exact Or.inl hfin
        · exact Or.inr (by simp [hunch])
      | true =>
        rcases hprev with hfin | hunch
        · by_cases hsame : s = setting
          · exact Or.inl (hsame.trans hfin)
          · exact Or.inr (by simp [hsame])
        · exact Or.inr (by simp [hunch])
    · exact hI4
    · intro h; cases h
    · intro h; cases h
    · trivial
    · exact Or.inl halive
    · exact ⟨rfl, rfl⟩
    · intro ha
      simp only [Spec.childTerminated, Bool.or_eq_false_iff] at ha ⊢
      obtain ⟨ha1, hc⟩ := ha
      subst hc
      obtain ⟨h1, h2, h3⟩ := hU ha1
      simp [h1, h2, h3]
    · exact hZero
  | restart halive =>
    cases armed <;> cases setting <;> cases task <;>
      simp_all [Spec.InductiveInvariant, Spec.Invariant, Spec.ScheduledOnlyWhenFinite,
        Spec.OneMessagePerFiring, Spec.NotInfluencingKeepsDeadline, Spec.InfluencingReschedules,
        Spec.SetTimeoutMatchesTask, Spec.StoppedHasNoDeadline, Spec.ChildTerminatedKeepsTask,
        Spec.UnarmedHasNoState, Spec.ScheduledMeansZeroFires, Spec.restart, Spec.gatedCheck,
        Spec.checked]
  | stop _halive =>
    simp_all [Spec.InductiveInvariant, Spec.Invariant, Spec.ScheduledOnlyWhenFinite,
      Spec.OneMessagePerFiring, Spec.NotInfluencingKeepsDeadline, Spec.InfluencingReschedules,
      Spec.SetTimeoutMatchesTask, Spec.StoppedHasNoDeadline, Spec.ChildTerminatedKeepsTask,
      Spec.UnarmedHasNoState, Spec.ScheduledMeansZeroFires, Spec.stop]

/-- Every state reachable from `initState` satisfies all 8 pure state-machine invariants. -/
theorem reachable_invariant {st : Spec.State} (hr : Spec.Reachable st) :
    Spec.Invariant st := by
  have h : Spec.InductiveInvariant st := by
    induction hr with
    | init => exact init_satisfies_invariant
    | step _ hstep ih => exact step_preserves_invariant ih hstep
  exact h.1

theorem reachable_scheduled_only_when_finite {st : Spec.State} (hr : Spec.Reachable st) :
    Spec.ScheduledOnlyWhenFinite st :=
  (reachable_invariant hr).1

theorem reachable_one_message_per_firing {st : Spec.State} (hr : Spec.Reachable st) :
    Spec.OneMessagePerFiring st :=
  (reachable_invariant hr).2.1

theorem reachable_not_influencing_keeps_deadline {st : Spec.State} (hr : Spec.Reachable st) :
    Spec.NotInfluencingKeepsDeadline st :=
  (reachable_invariant hr).2.2.1

theorem reachable_influencing_reschedules {st : Spec.State} (hr : Spec.Reachable st) :
    Spec.InfluencingReschedules st :=
  (reachable_invariant hr).2.2.2.1

theorem reachable_set_timeout_matches_task {st : Spec.State} (hr : Spec.Reachable st) :
    Spec.SetTimeoutMatchesTask st :=
  (reachable_invariant hr).2.2.2.2.1

theorem reachable_stopped_has_no_deadline {st : Spec.State} (hr : Spec.Reachable st) :
    Spec.StoppedHasNoDeadline st :=
  (reachable_invariant hr).2.2.2.2.2.1

theorem reachable_child_terminated_keeps_task {st : Spec.State} (hr : Spec.Reachable st) :
    Spec.ChildTerminatedKeepsTask st :=
  (reachable_invariant hr).2.2.2.2.2.2.1

/-- I7: a reachable actor that is not armed has nothing for a skipped cancel and check to
change (#2322). -/
theorem reachable_unarmed_has_no_state {st : Spec.State} (hr : Spec.Reachable st) :
    Spec.UnarmedHasNoState st :=
  (reachable_invariant hr).2.2.2.2.2.2.2

/-- The skip is the check itself: for an actor without state, the gated check of a message that
left the setting alone gives what the ungated `checked` gives. -/
theorem gated_check_of_unarmed (s : Spec.Setting) (t : Spec.Task) (reschedule : Bool)
    (hs : s = .undefined) (ht : t = .empty) :
    Spec.gatedCheck false s t reschedule = Spec.checked s (if reschedule then .empty else t) reschedule := by
  subst hs; subst ht
  cases reschedule <;> simp [Spec.gatedCheck, Spec.checked]

end ReceiveTimeout.Proofs
