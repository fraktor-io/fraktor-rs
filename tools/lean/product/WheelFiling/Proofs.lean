import WheelFiling.Funs

/-! Proofs of the decisions of the scheduler on a time read before the wheel lock (#2276): those of a
step and of a call, `WheelSlot::for_task`, `WheelSlot::is_passed` and `WheelSlot::reaches`, and that
of a scheduling call alone (`SchedulerInner::file_queue`), `tasks_to_file`
(`crates/actor/kernel-domain/src/actor/`), extracted by Aeneas into `WheelFiling.Funs`, against
the rules of `crates/actor/kernel/specs/impl/scheduler_clock_read_impl.qnt`:

| `scheduler_clock_read_impl.qnt` | theorem |
|---|---|
| `aThreadPassesNoTask` | `passed_exactly_behind_the_wheel` |
| `neverEarly` (an overdue task) | `an_overdue_task_has_come_due` |
| `neverEarly` (the slot of a task) | `never_early` |
| `neverEarly` (the tasks a call may file) | `files_exactly_the_noted_tasks` |
| `filedWithinDelay` | `no_extra_turn`, `waits_at_most_the_delay_and_a_tick` |

`WheelTurn` decides which context may run the tasks of a step
(`crates/actor/kernel/specs/impl/scheduler_wheel_turn_impl.qnt`):

| `scheduler_wheel_turn_impl.qnt` | theorem |
|---|---|
| `oneContextRuns` | `a_free_turn_admits_everybody`, `a_taken_turn_admits_its_holder_alone` |
| `contractHolds` | `turning_away_lasts_until_the_turn_ends`, `turning_away_is_noted_exactly_on_a_held_turn`, `nobody_waits_for_a_free_turn` |

`idle_ticks` has no model of its own. Counting ticks at once has to leave the wheel as stepping
through them does (`WheelState::advance_bucket`), so its theorems compare it with those steps:
`idle_ticks_equal_the_steps`, `idle_ticks_reach_the_clock_or_a_task`, `idle_ticks_of_an_empty_wheel`.

`W` is the tick the wheel steps next, counted without a wrap; the code holds it as an `i32` that
wraps around, which is `Int.bmod W (2 ^ 32)`. Times are nanoseconds since the start of the wheel.

Informal argument: the due time is computed in 128 bits, so it cannot overflow, and is rounded up
to a tick (`due_tick_covers`, `due_tick_tight`). The wrapped difference of the due tick and the
wheel's tick is their true difference while that fits in an `i32`. A wheel that is `B` ticks behind
has `elapsed < (W + B) * tick`, so the difference is at most the delay and `B`. `reaches` keeps that
in an `i32` (`reaches_while_the_offset_fits`), and only a pause of 2 ^ 31 ticks could break it on the
other side. The offset is that difference, as in Pekko's `checkQueue`
(`LightArrayRevolverScheduler.scala:291-302`). It is negative exactly when the wheel has passed the
due tick, and then the due time has come, because the wheel is at most one tick ahead of the clock.
Only a scheduling call on a wheel moved by hand meets that: a step reads the clock again when the
wheel has moved (#3044). The task then waits in no bucket, and the next step runs it (#3067).
-/

namespace WheelFiling.Spec

/-- The tick a task is due at: its due time, rounded up to a tick. -/
def dueTick (elapsed tick delay : Int) : Int :=
  (elapsed + delay * tick + tick - 1).tdiv tick

/-- The count of a task after the wheel came to its bucket `n` times. Each time a count of a turn
or more loses a turn; `none` means that the wheel ran the task at an earlier time or this one. -/
def countAfter (turn : Nat) : Nat → Nat → Option Nat
  | 0, count => some count
  | n + 1, count => if turn ≤ count then countAfter turn n (count - turn) else none

end WheelFiling.Spec

namespace WheelFiling.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain WheelFiling.Spec

abbrev Slot := actor.wheel_slot.WheelSlot

/- Informal: rounding up covers the due time; toward zero is up for a negative time. -/
theorem due_tick_covers (e t d : Int) (ht : 0 < t) :
    e + d * t ≤ dueTick e t d * t := by
  unfold dueTick
  have hdiv := Int.mul_tdiv_add_tmod (e + d * t + t - 1) t
  have hlt := Int.tmod_lt_of_pos (e + d * t + t - 1) ht
  rw [Int.mul_comm t] at hdiv
  scalar_tac

/- Informal: the rounding adds less than a tick, and a due time before the start gives no tick
after it. -/
theorem due_tick_tight (e t d : Int) (ht : 0 < t) :
    dueTick e t d ≤ 0 ∨ dueTick e t d * t < e + d * t + t := by
  unfold dueTick
  have hdiv := Int.mul_tdiv_add_tmod (e + d * t + t - 1) t
  rw [Int.mul_comm t] at hdiv
  by_cases hn : 0 ≤ e + d * t + t - 1
  · right
    have hmod := Int.tmod_nonneg t hn
    scalar_tac
  · left
    have hneg := Int.tdiv_nonneg (a := -(e + d * t + t - 1)) (b := t) (by scalar_tac) (by scalar_tac)
    rw [Int.neg_tdiv] at hneg
    scalar_tac

/- Informal: a task filed at a time that the wheel is ahead of is due at most its delay after the
wheel's tick. -/
theorem due_tick_within_delay (e t d W : Int) (ht : 0 < t) (hW : 0 ≤ W) (hd : 0 ≤ d)
    (hahead : e < W * t) :
    dueTick e t d - W ≤ d := by
  rcases due_tick_tight e t d ht with h | h
  · scalar_tac
  · by_contra hc
    have h1 : (W + d + 1) * t ≤ dueTick e t d * t :=
      Int.mul_le_mul_of_nonneg_right (by scalar_tac) (by scalar_tac)
    have h2 : (W + d + 1) * t = W * t + d * t + t := by ring
    scalar_tac

/- Informal: the wrapped ticks differ by the true difference while it fits in an `i32`. -/
theorem wrapped_difference (F W : Int) (hlo : -2 ^ 31 ≤ F - W) (hhi : F - W < 2 ^ 31) :
    Int.bmod (Int.bmod F (2 ^ 32) - Int.bmod W (2 ^ 32)) (2 ^ 32) = F - W := by
  rw [Int.sub_bmod_bmod, Int.bmod_sub_bmod]
  exact Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)

private theorem i32_bmod (x : Std.I32) : Int.bmod x.val (2 ^ 32) = x.val := by
  have hlo : -2 ^ 31 ≤ x.val := by scalar_tac
  have hhi : x.val < 2 ^ 31 := by scalar_tac
  exact Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)

private theorem bucket_of_eq (tick : Std.I32) (m : Std.Usize) :
    actor.wheel_slot.WheelSlot.bucket_of tick m = ok (IScalar.hcast .Usize tick &&& m) := by
  unfold actor.wheel_slot.WheelSlot.bucket_of
  simp only [lift, bind_ok]

/- Informal: every step of the computation fits: the due time is below 2 ^ 95 in 128 bits. The
offset is the wrapped difference, and the bucket is where the wheel's own wrapping counter points
after that many steps. -/
theorem for_task_spec (e t : Std.I64) (d w : Std.I32) (m : Std.Usize) (ht : 0 < t.val) :
    actor.wheel_slot.WheelSlot.for_task e t d w m ⦃ s =>
      s.offset.val = Int.bmod (Int.bmod (dueTick e t d) (2 ^ 32) - w.val) (2 ^ 32) ∧
      actor.wheel_slot.WheelSlot.bucket_of (core.num.I32.wrapping_add w s.offset) m
        = ok s.bucket ⦄ := by
  have ht' : t.val ≤ 2 ^ 63 := by scalar_tac
  have hd : -2 ^ 31 ≤ d.val ∧ d.val ≤ 2 ^ 31 := by constructor <;> scalar_tac
  have hlo : -2 ^ 94 ≤ d.val * t.val := by nlinarith [hd.1, hd.2]
  have hhi : d.val * t.val ≤ 2 ^ 94 := by nlinarith [hd.1, hd.2]
  have ct : (IScalar.cast .I128 t).val = t.val := by simp [IScalar.cast_val_eq]
  have ce : (IScalar.cast .I128 e).val = e.val := by simp [IScalar.cast_val_eq]
  have cd : (IScalar.cast .I128 d).val = d.val := by simp [IScalar.cast_val_eq]
  unfold actor.wheel_slot.WheelSlot.for_task
  simp only [lift, bind_ok]
  step as ⟨i2, h2⟩
  step as ⟨due, hdue⟩
  step as ⟨i3, h3⟩
  step as ⟨i4, h4⟩
  step as ⟨i5, h5⟩
  have hF : i5.val = dueTick e t d := by
    rw [h5, h4, h3, hdue, h2, ct, ce, cd]; rfl
  have hahead : (core.num.I32.wrapping_sub (IScalar.cast .I32 i5) w).val =
      Int.bmod (Int.bmod (dueTick e t d) (2 ^ 32) - w.val) (2 ^ 32) := by
    simp [core.num.I32.wrapping_sub_val_eq, IScalar.cast_val_eq, hF]
  have hback : core.num.I32.wrapping_add w (core.num.I32.wrapping_sub (IScalar.cast .I32 i5) w)
      = IScalar.cast .I32 i5 := by
    apply IScalar.eq_of_val_eq
    rw [core.num.I32.wrapping_add_val_eq, core.num.I32.wrapping_sub_val_eq, Int.add_bmod_bmod,
      show w.val + ((IScalar.cast .I32 i5).val - w.val) = (IScalar.cast .I32 i5).val by ring]
    exact i32_bmod _
  simp only [bucket_of_eq, WP.spec_ok, hback, and_true, bind_ok]
  exact hahead

/- Informal: `is_passed` reads the sign of the offset, for every slot. -/
theorem is_passed_iff_the_offset_is_negative (s : Slot) :
    actor.wheel_slot.WheelSlot.is_passed s ⦃ r => r = true ↔ s.offset.val < 0 ⦄ := by
  unfold actor.wheel_slot.WheelSlot.is_passed
  simp only [WP.spec_ok, decide_eq_true_eq]
  scalar_tac

/- Informal: the longest delay and the ticks behind have to fit in an `i32` together. Their
difference in 64 bits is exact and not negative. -/
theorem reaches_while_the_offset_fits (behind : Std.U64) (d : Std.I32) :
    actor.wheel_slot.WheelSlot.reaches behind d ⦃ r =>
      r = true ↔ (behind.val : Int) + d.val < 2 ^ 31 ⦄ := by
  have cmax : (IScalar.cast .I64 core.num.I32.MAX).val = 2 ^ 31 - 1 := by decide
  have cd : (IScalar.cast .I64 d).val = d.val := by simp [IScalar.cast_val_eq]
  unfold actor.wheel_slot.WheelSlot.reaches
  simp only [lift, bind_ok]
  step as ⟨left, hleft⟩
  rw [cmax, cd] at hleft
  have hcast : (IScalar.hcast .U64 left).val = left.val.toNat := by
    rw [IScalar.hcast_val_eq, Int.emod_eq_of_lt (by scalar_tac) (by scalar_tac)]
  simp only [decide_eq_true_eq, UScalar.le_equiv, hcast]
  scalar_tac

/-- What filing knows: the true tick `W` behind the wrapped counter `w`, a time `e` that the wheel
is at most `B` ticks behind, a delay that `reaches` allows, and a pause of at most 2 ^ 31 ticks. The
step of a driver files once the wheel has caught up, with `B = 0`. -/
structure Filing (e t : Std.I64) (d w : Std.I32) (W B : Int) : Prop where
  tick_pos : 0 < t.val
  delay_pos : 0 < d.val
  tick_nonneg : 0 ≤ W
  behind_nonneg : 0 ≤ B
  counter : w.val = Int.bmod W (2 ^ 32)
  ahead : e.val < (W + B) * t.val
  reaches : B + d.val < 2 ^ 31
  pause : -2 ^ 31 ≤ dueTick e t d - W

/- Informal: under `Filing` the wrapped difference is the true one. -/
theorem for_task_offset {e t : Std.I64} {d w : Std.I32} {W B : Int} (m : Std.Usize)
    (h : Filing e t d w W B) :
    actor.wheel_slot.WheelSlot.for_task e t d w m ⦃ s =>
      s.offset.val = dueTick e t d - W ⦄ := by
  apply WP.spec_mono (for_task_spec e t d w m h.tick_pos)
  rintro s ⟨hs, -⟩
  have hle := due_tick_within_delay e t d (W + B) h.tick_pos
    (Int.add_nonneg h.tick_nonneg h.behind_nonneg) (Int.le_of_lt h.delay_pos) h.ahead
  have hreach := h.reaches
  rw [hs, h.counter, wrapped_difference _ _ h.pause (by scalar_tac)]

/- Informal: the slot counts as passed exactly when the wheel has stepped the due tick. Every other
task goes to a tick that is still to come. -/
theorem passed_exactly_behind_the_wheel {e t : Std.I64} {d w : Std.I32} {W B : Int}
    (m : Std.Usize) (h : Filing e t d w W B) :
    (do let s ← actor.wheel_slot.WheelSlot.for_task e t d w m
        actor.wheel_slot.WheelSlot.is_passed s) ⦃ r => r = true ↔ dueTick e t d < W ⦄ := by
  apply WP.spec_bind (for_task_offset m h)
  intro s hs
  apply WP.spec_mono (is_passed_iff_the_offset_is_negative s)
  intro r hr
  rw [hr, hs]
  constructor <;> intro hlt <;> scalar_tac

/- Informal: `now` is the time when the task is filed, and the wheel is at most one tick ahead of
it. A tick that the wheel has passed is then no later than `now`, and the due time is no later than
its tick. So the next step may run the task at once. -/
theorem an_overdue_task_has_come_due (e t d W now : Int) (ht : 0 < t)
    (hcaught : W * t ≤ now + t) (hpassed : dueTick e t d < W) :
    e + d * t ≤ now := by
  have hdue := due_tick_covers e t d ht
  have hle : dueTick e t d * t ≤ (W - 1) * t :=
    Int.mul_le_mul_of_nonneg_right (by scalar_tac) (Int.le_of_lt ht)
  have hsub : (W - 1) * t = W * t - t := by ring
  scalar_tac

/- Informal: a task with a due time of its own (`WheelDue`) is filed with that time in place of the
time read, and without a delay. `WheelDue::after` keeps its tick below `W + 2 ^ 31`, so the wrapped
difference is the true one, and the wheel steps the task at the tick of its due time. -/
theorem due_time_keeps_its_tick {e t : Std.I64} {d w : Std.I32} {W : Int} (m : Std.Usize)
    (ht : 0 < t.val) (hw : w.val = Int.bmod W (2 ^ 32)) (hlo : 0 ≤ dueTick e t d - W)
    (hhi : dueTick e t d - W < 2 ^ 31) :
    actor.wheel_slot.WheelSlot.for_task e t d w m ⦃ s =>
      W + s.offset.val = dueTick e t d ∧ e.val + d.val * t.val ≤ (W + s.offset.val) * t.val ⦄ := by
  apply WP.spec_mono (for_task_spec e t d w m ht)
  rintro s ⟨hs, -⟩
  rw [hw, wrapped_difference _ _ (by scalar_tac) hhi] at hs
  have htick : W + s.offset.val = dueTick e t d := by scalar_tac
  exact ⟨htick, htick ▸ due_tick_covers e t d ht⟩

/- Informal: `W + offset` is the due tick, so it is not before the time read plus the delay. -/
theorem never_early {e t : Std.I64} {d w : Std.I32} {W B : Int} (m : Std.Usize)
    (h : Filing e t d w W B) :
    actor.wheel_slot.WheelSlot.for_task e t d w m ⦃ s =>
      e.val + d.val * t.val ≤ (W + s.offset.val) * t.val ⦄ := by
  apply WP.spec_mono (for_task_offset m h)
  intro s hs
  apply Int.le_trans (due_tick_covers e t d h.tick_pos)
  apply Int.mul_le_mul_of_nonneg_right _ (Int.le_of_lt h.tick_pos)
  scalar_tac

/- Informal: either the wheel steps the task next or has passed its tick, or only the rounding is
added. It never waits for another turn of the wheel. -/
theorem no_extra_turn {e t : Std.I64} {d w : Std.I32} {W B : Int} (m : Std.Usize)
    (h : Filing e t d w W B) :
    actor.wheel_slot.WheelSlot.for_task e t d w m ⦃ s =>
      s.offset.val ≤ 0 ∨
      (W + s.offset.val) * t.val < e.val + d.val * t.val + t.val ⦄ := by
  apply WP.spec_mono (for_task_offset m h)
  intro s hs
  have hW := h.tick_nonneg
  by_cases hc : dueTick e t d - W ≤ 0
  · left; scalar_tac
  · right
    have hoff : W + s.offset.val = dueTick e t d := by scalar_tac
    rw [hoff]
    rcases due_tick_tight e t d h.tick_pos with hn | hlt
    · scalar_tac
    · exact hlt

/- Informal: `now` is the time when the task is filed, and the wheel is at most one tick ahead of
it. The step that runs the task is then due less than its delay and one tick, the rounding, after
`now`. -/
theorem waits_at_most_the_delay_and_a_tick {e t : Std.I64} {d w : Std.I32} {W B now : Int}
    (m : Std.Usize) (h : Filing e t d w W B) (hread : e.val ≤ now)
    (hcaught : W * t.val ≤ now + t.val) :
    actor.wheel_slot.WheelSlot.for_task e t d w m ⦃ s =>
      (W + s.offset.val) * t.val < now + d.val * t.val + t.val ⦄ := by
  apply WP.spec_mono (no_extra_turn m h)
  rintro s (hs | hs)
  · have := Int.mul_pos h.delay_pos h.tick_pos
    have : (W + s.offset.val) * t.val ≤ W * t.val :=
      Int.mul_le_mul_of_nonneg_right (by scalar_tac) (Int.le_of_lt h.tick_pos)
    scalar_tac
  · scalar_tac

/- Informal: the wheel's counter wraps as the bucket's tick does, so after `offset` steps the
wheel is at the task's bucket. -/
theorem bucket_is_where_the_wheel_arrives (e t : Std.I64) (d w : Std.I32) (m : Std.Usize)
    (ht : 0 < t.val) :
    actor.wheel_slot.WheelSlot.for_task e t d w m ⦃ s =>
      actor.wheel_slot.WheelSlot.bucket_of (core.num.I32.wrapping_add w s.offset) m
        = ok s.bucket ⦄ :=
  WP.spec_mono (for_task_spec e t d w m ht) fun _ h => h.2

/- Informal: nobody has the free turn, and no context was turned away from it. -/
theorem a_free_turn_admits_everybody (context : Std.Usize) :
    (do let turn ← actor.wheel_turn.WheelTurn.free
        let isFree ← actor.wheel_turn.WheelTurn.is_free turn
        let admits ← actor.wheel_turn.WheelTurn.admits turn context
        let goesOn ← actor.wheel_turn.WheelTurn.goes_on turn
        ok (isFree, admits, goesOn)) = ok (true, true, false) := by
  simp [actor.wheel_turn.WheelTurn.free, actor.wheel_turn.WheelTurn.is_free,
    actor.wheel_turn.WheelTurn.admits, actor.wheel_turn.WheelTurn.goes_on]

/- Informal: whatever the turn was before, one context alone may step once it has the turn, and it
may step again inside its own task. -/
theorem a_taken_turn_admits_its_holder_alone (turn : actor.wheel_turn.WheelTurn)
    (holder context : Std.Usize) :
    (do let taken ← actor.wheel_turn.WheelTurn.taken_by turn holder
        let isFree ← actor.wheel_turn.WheelTurn.is_free taken
        let admits ← actor.wheel_turn.WheelTurn.admits taken context
        ok (isFree, admits)) ⦃ r => r.1 = false ∧ (r.2 = true ↔ context = holder) ⦄ := by
  simp [actor.wheel_turn.WheelTurn.taken_by, actor.wheel_turn.WheelTurn.is_free,
    actor.wheel_turn.WheelTurn.admits, WP.spec_ok]
  exact eq_comm

/- Informal: the holder of a turn learns that it turned a context away, also after a step inside
its own task, and turning away does not change who has the turn. -/
theorem turning_away_lasts_until_the_turn_ends (turn : actor.wheel_turn.WheelTurn)
    (holder context : Std.Usize) (hheld : turn.holder = some holder) :
    (do let after ← actor.wheel_turn.WheelTurn.after_turning_away turn
        let admits ← actor.wheel_turn.WheelTurn.admits after context
        let nested ← actor.wheel_turn.WheelTurn.taken_by after holder
        let goesOn ← actor.wheel_turn.WheelTurn.goes_on nested
        ok (admits, goesOn)) ⦃ r => (r.1 = true ↔ context = holder) ∧ r.2 = true ⦄ := by
  simp [actor.wheel_turn.WheelTurn.after_turning_away, actor.wheel_turn.WheelTurn.admits,
    actor.wheel_turn.WheelTurn.taken_by, actor.wheel_turn.WheelTurn.goes_on, hheld, WP.spec_ok]
  exact eq_comm

/- Informal: whatever the turn was before, a context that is turned away is noted exactly when some
context has the turn. A free turn has nobody who could go on, and it stays free. -/
theorem turning_away_is_noted_exactly_on_a_held_turn (turn : actor.wheel_turn.WheelTurn) :
    (do let after ← actor.wheel_turn.WheelTurn.after_turning_away turn
        let isFree ← actor.wheel_turn.WheelTurn.is_free after
        let goesOn ← actor.wheel_turn.WheelTurn.goes_on after
        ok (after.holder, isFree, goesOn)) ⦃ r =>
      r.1 = turn.holder ∧ (r.2.1 = true ↔ turn.holder = none) ∧
        (r.2.2 = true ↔ turn.holder ≠ none) ⦄ := by
  cases h : turn.holder <;>
    simp [actor.wheel_turn.WheelTurn.after_turning_away, actor.wheel_turn.WheelTurn.is_free,
      actor.wheel_turn.WheelTurn.goes_on, h, WP.spec_ok]

/- Informal: every function that makes a turn keeps the rule that a free turn has turned nobody
away, whatever turn it starts from. -/
theorem nobody_waits_for_a_free_turn (turn : actor.wheel_turn.WheelTurn) (context : Std.Usize) :
    actor.wheel_turn.WheelTurn.free ⦃ t => t.holder = none ∧ t.turned_away = false ⦄ ∧
    actor.wheel_turn.WheelTurn.taken_by turn context ⦃ t =>
      t.holder = none → t.turned_away = false ⦄ ∧
    actor.wheel_turn.WheelTurn.after_turning_away turn ⦃ t =>
      t.holder = none → t.turned_away = false ⦄ := by
  cases h : turn.holder <;>
    simp [actor.wheel_turn.WheelTurn.free, actor.wheel_turn.WheelTurn.taken_by,
      actor.wheel_turn.WheelTurn.after_turning_away, h, WP.spec_ok]

/- Informal: masking never exceeds the mask, so the bucket is in the wheel. -/
theorem bucket_within_the_wheel (tick : Std.I32) (m : Std.Usize) :
    actor.wheel_slot.WheelSlot.bucket_of tick m ⦃ b => b.val ≤ m.val ⦄ := by
  unfold actor.wheel_slot.WheelSlot.bucket_of
  simp only [lift, bind_ok, WP.spec_ok, UScalar.val_and]
  exact Nat.and_le_right

/- Informal: `T` tasks have been scheduled in all, `N` of them when the count was noted, and the
queue holds the last `waiting`. The task at index `i` is the one numbered `T - waiting + i` from
zero, so it was counted exactly when that is below `N`. The counters wrap at 2 ^ 64, and their
wrapped difference is `T - N` while fewer than 2 ^ 64 tasks came in between. -/
theorem files_exactly_the_noted_tasks (scheduled noted : Std.U64) (waiting : Std.Usize)
    (T N : Nat) (hT : scheduled.val = T % 2 ^ 64) (hN : noted.val = N % 2 ^ 64) (hle : N ≤ T)
    (hfit : T - N < 2 ^ 64) (hwait : waiting.val ≤ T) :
    actor.tasks_to_file.tasks_to_file scheduled noted waiting ⦃ r =>
      r.val ≤ waiting.val ∧
      ∀ i < waiting.val, i < r.val ↔ T - waiting.val + i < N ⦄ := by
  have hlater : (core.num.U64.wrapping_sub scheduled noted).val = T - N := by
    simp only [core.num.U64.wrapping_sub_val_eq, UScalar.size_def, hT, hN]
    scalar_tac
  have hw : (UScalar.cast .U64 waiting).val = waiting.val := by simp
  unfold actor.tasks_to_file.tasks_to_file
  simp only [lift, bind_ok]
  by_cases hge : core.num.U64.wrapping_sub scheduled noted ≥ UScalar.cast .U64 waiting
  · simp only [hge, ↓reduceIte, WP.spec_ok]
    have : waiting.val ≤ T - N := by scalar_tac
    refine ⟨by scalar_tac, fun i hi => ?_⟩
    constructor <;> intro h <;> scalar_tac
  · simp only [hge, ↓reduceIte]
    have hlt : T - N < waiting.val := by scalar_tac
    have hc : (UScalar.cast .Usize (core.num.U64.wrapping_sub scheduled noted)).val = T - N := by
      rw [UScalar.cast_val_eq, hlater]
      exact Nat.mod_eq_of_lt (Nat.lt_trans hlt waiting.hBounds)
    step as ⟨r, hr⟩
    refine ⟨by scalar_tac, fun i hi => ?_⟩
    constructor <;> intro h <;> scalar_tac

/- Informal: a count of `n` turns or more loses a turn at each of the `n` times. -/
theorem count_after_turns (turn : Nat) :
    ∀ n count, n * turn ≤ count → countAfter turn n count = some (count - n * turn) := by
  intro n
  induction n with
  | zero => intro count _; simp [countAfter]
  | succ n ih =>
    intro count h
    rw [Nat.succ_mul] at h
    have h1 : turn ≤ count := Nat.le_trans (Nat.le_add_left turn (n * turn)) h
    have h2 : n * turn ≤ count - turn := Nat.le_sub_of_add_le h
    simp only [countAfter, h1, ↓reduceIte]
    rw [ih _ h2, Nat.sub_sub, Nat.succ_mul, Nat.add_comm turn]

/- Informal: taking the rest of a division by a turn off leaves the whole turns. -/
theorem idle_ticks_are_whole_turns (behind turn soonest : Std.U64) (ht : 0 < turn.val) :
    actor.idle_ticks.idle_ticks behind turn (some soonest) ⦃ r =>
      r.val = min soonest.val behind.val / turn.val * turn.val ⦄ := by
  have hwhole (n : Nat) : n - n % turn.val = n / turn.val * turn.val := by
    have h := Nat.div_add_mod n turn.val
    rw [Nat.mul_comm] at h
    exact Nat.sub_eq_of_eq_add h.symm
  unfold actor.idle_ticks.idle_ticks
  by_cases h : soonest < behind
  · have hmin : min soonest.val behind.val = soonest.val := by scalar_tac
    have hle := Nat.mod_le soonest.val turn.val
    simp only [h, ↓reduceIte, bind_ok, hmin]
    step as ⟨rest, hrest⟩
    step as ⟨r, hr⟩
    rw [← hwhole, ← hrest]
    scalar_tac
  · have hmin : min soonest.val behind.val = behind.val := by scalar_tac
    have hle := Nat.mod_le behind.val turn.val
    simp only [h, ↓reduceIte, bind_ok, hmin]
    step as ⟨rest, hrest⟩
    step as ⟨r, hr⟩
    rw [← hwhole, ← hrest]
    scalar_tac

/- Informal: `r` ticks are `n` whole turns, so the wheel comes to each bucket `n` times in them and
ends at the bucket it started from. No count is below `soonest`, which is at least `n` turns, so
none of those times runs a task, and each count loses `r`. -/
theorem idle_ticks_equal_the_steps (behind turn soonest : Std.U64) (ht : 0 < turn.val) :
    actor.idle_ticks.idle_ticks behind turn (some soonest) ⦃ r =>
      r.val ≤ behind.val ∧
      ∃ n, r.val = n * turn.val ∧
        ∀ count, soonest.val ≤ count → countAfter turn.val n count = some (count - r.val) ⦄ := by
  apply WP.spec_mono (idle_ticks_are_whole_turns behind turn soonest ht)
  intro r hr
  have hle : r.val ≤ min soonest.val behind.val := by
    rw [hr]; exact Nat.div_mul_le_self _ _
  refine ⟨Nat.le_trans hle (Nat.min_le_right _ _), _, hr, fun count hcount => ?_⟩
  have hturns : r.val ≤ count := Nat.le_trans hle (Nat.le_trans (Nat.min_le_left _ _) hcount)
  rw [hr] at hturns ⊢
  exact count_after_turns _ _ _ hturns

/- Informal: the rest of a division by a turn is less than a turn. So less than a turn is left to
the clock, or the task with the lowest count runs before the turn is over. -/
theorem idle_ticks_reach_the_clock_or_a_task (behind turn soonest : Std.U64) (ht : 0 < turn.val) :
    actor.idle_ticks.idle_ticks behind turn (some soonest) ⦃ r =>
      behind.val < r.val + turn.val ∨ soonest.val < r.val + turn.val ⦄ := by
  apply WP.spec_mono (idle_ticks_are_whole_turns behind turn soonest ht)
  intro r hr
  have hlt := Nat.lt_div_mul_add (a := min soonest.val behind.val) ht
  rw [← hr] at hlt
  rcases Nat.le_total soonest.val behind.val with h | h
  · right; rwa [Nat.min_eq_left h] at hlt
  · left; rwa [Nat.min_eq_right h] at hlt

/- Informal: without a task every step only counts a tick. -/
theorem idle_ticks_of_an_empty_wheel (behind turn : Std.U64) :
    actor.idle_ticks.idle_ticks behind turn none ⦃ r => r = behind ⦄ := by
  simp [actor.idle_ticks.idle_ticks, WP.spec_ok]

end WheelFiling.Proofs
