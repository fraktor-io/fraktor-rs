/-
Proofs about `fraktor-stream-domain::async_time` (#1893, stage 6B-1) against the
stage 6A Quint specifications:

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `validate_ok_implies_valid_rate` | `throttle_token_bucket.qnt` | `isValidThrottleRate` |
| `validate_rejects_non_positive_cost` | `throttle_token_bucket.qnt` | `isValidThrottleRate` |
| `automatic_burst_at_least_one` | `throttle_token_bucket.qnt` | `autoMaxBurst` |
| `enforcing_fails_on_deficit` | `throttle_token_bucket.qnt` | `pushOverBudget`, `enforcingFailsOnDeficit` |
| `shaping_delays_by_bucket_delay` | `throttle_token_bucket.qnt` | `pushOverBudget` (Shaping) |
| `emit_when_no_delay` | `throttle_token_bucket.qnt` | `pushWithinBudget` |
| `upstream_finish_waits_for_delayed_element` | `throttle_token_bucket.qnt` | `onUpstreamFinish`, `upstreamFinishWaitsForDelayedElem` |
| `scheduled_timer_active_with_fresh_generation` | `stream_timers_timeout.qnt` | `scheduleTimer`, `activeTimerHasValidGen` |
| `cancelled_timer_never_fires` | `stream_timers_timeout.qnt` | `cancelTimer` / `deliverTimerMsg`, `staleOrCancelledGenNeverFires` |
| `stale_generation_never_fires` | `stream_timers_timeout.qnt` | `deliverTimerMsg`, `staleOrCancelledGenNeverFires` |
| `once_timer_fires_and_deactivates` | `stream_timers_timeout.qnt` | `deliverTimerMsg` |
| `fixed_delay_period` | `stage_timer_cadence_contract.qnt` | `delay`, `zeroDelayRejected` |
| `fixed_rate_period` | `stage_timer_cadence_contract.qnt` | `rate`, `zeroRateRejected` |
| `once_never_reschedules` | `stage_timer_cadence_contract.qnt` | `onceDeactivatesAfterFire` |
| `fixed_delay_advances_from_now` | `stage_timer_cadence_contract.qnt` | `fixedDelayShiftsFromNow` |
| `fixed_rate_advances_from_scheduled_deadline` | `stage_timer_cadence_contract.qnt` | `fixedRatePhaseLocked` |
| `fixed_rate_repeating_and_once_non_repeating` | `stage_timer_cadence_contract.qnt` | `repeatingStaysActive`, `onceDeactivatesAfterFire` |
| `idle_not_expired_at_activity` | `stream_timers_timeout.qnt` | `timeoutExpire` (only after the deadline) |
| `backpressure_not_expired_after_pull` | `stream_timers_timeout.qnt` | `timeoutExpire` (only while waiting for demand) |
| `keep_alive_injects_only_after_deadline` | `stream_timers_timeout.qnt` | `keepAliveInject` |
| `overdue_after_the_deadline` | `restart_backoff_contract.qnt` | `forgiven` |
| `overdue_iff_now_is_later` | `restart_backoff_contract.qnt` | `forgiven` |
| `overdue_window_resets_count` | `restart_backoff_contract.qnt` | `forgiven`, `atTheLimit` |
| `unlimited_restarts_never_reached` | `restart_backoff_contract.qnt` | `atTheLimit` (a negative limit), `limitHolds` |
| `restart_count_never_exceeds_max` | `restart_backoff_contract.qnt` | `goesOn`, `limitHolds` |
| `retry_no_never_exceeds_max_retries` | `retry_flow_contract.qnt` | `planned`, `retriesHold` |
| `exponential_backoff_bounded_by_max` | `restart_backoff_contract.qnt` | `waitBefore` |
| `jitter_never_shortens_backoff` | `restart_backoff_contract.qnt` | `waitsLongEnough` |
| `restart_goes_on_iff_nothing_forbids_it` | `restart_backoff_contract.qnt` | `goesOn` with `forbidden` of `outputEnded` and `inputLeft` |
| `finishing_operator_never_restarts` | `restart_backoff_contract.qnt` | `finishing`, `noStreamAfterTheEnd` |
| `restart_limit_ends_the_operator` | `restart_backoff_contract.qnt` | `atTheLimit`, `limitHolds` |
| `only_failures_restart` | `restart_backoff_contract.qnt` | `onlyFailuresRestart` |
| `predicate_is_asked_iff_pekko_calls_it` | none, Pekko `RestartFlow.scala:186,201,278` | |
| `unasked_predicate_has_no_effect` | none, Pekko `RestartFlow.scala:186,201,278` | |
| `asked_predicate_decides` | none, Pekko `RestartFlow.scala:186,201,278` | |
| `restart_level_off_is_kept` | none, Pekko `RestartFlow.scala:221-225` | |
| `restart_level_never_below_least` | none, Pekko `RestartFlow.scala:221-225` | |
| `restart_level_is_the_configured_one` | none, Pekko `RestartFlow.scala:221-225` | |
| `restart_level_is_raised_to_least` | none, Pekko `RestartFlow.scala:221-225` | |

All `.qnt` files are under `crates/stream/kernel/specs/`.
-/
import StreamStage6.Types
import StreamStage6.Funs

namespace StreamStage6.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev ThrottleRate := async_time.throttle_rate.ThrottleRate
abbrev ThrottleMode := async_time.throttle_mode.ThrottleMode
abbrev ThrottleDecision := async_time.throttle_decision.ThrottleDecision
abbrev TimerSlot := async_time.timer_slot.TimerSlot
abbrev IdleDeadline := async_time.idle_deadline.IdleDeadline
abbrev BackpressureDeadline := async_time.backpressure_deadline.BackpressureDeadline
abbrev RestartWindow := async_time.restart_window.RestartWindow
abbrev RestartConditions := async_time.restart_conditions.RestartConditions
abbrev WrappedStreamEnd := async_time.wrapped_stream_end.WrappedStreamEnd
abbrev RetryBudget := async_time.retry_budget.RetryBudget
abbrev RestartLogLevels := async_time.restart_log_levels.RestartLogLevels
abbrev LogLevelKind := actor_interop.log_level_kind.LogLevelKind

-- ============================================================================
-- 1. Throttle (`throttle_token_bucket.qnt`)
-- ============================================================================

/- Informal: for a rate that passed the three `require` checks, the effective burst computes
without failure (`nanosBetweenTokens ≥ 1`). -/
theorem effective_burst_total (r : ThrottleRate) (hc : 0 < r.cost.val) (hp : r.cost.val ≤ r.per_nanos.val) :
    async_time.throttle_rate.ThrottleRate.effective_maximum_burst r ⦃ _ => True ⦄ := by
  unfold async_time.throttle_rate.ThrottleRate.effective_maximum_burst
  split
  · unfold async_time.throttle_rate.ThrottleRate.nanos_between_tokens
    simp only [lift, bind_ok]
    have hcast : (IScalar.cast .I64 r.cost).val = r.cost.val := by
      simp [IScalar.cast_val_eq]
    step as ⟨ nbt, hnbt ⟩
    have hnbt1 : 1 ≤ nbt.val := by
      rw [hnbt, hcast, Int.tdiv_eq_ediv_of_nonneg (by scalar_tac)]
      exact Int.le_ediv_of_mul_le (by scalar_tac) (by simpa using hp)
    step as ⟨ per100, hper100 ⟩
    split <;> simp
  · simp

/- Informal: `validate` returns `Ok` only past the three `require` checks of `Throttle.scala:46-48`. -/
theorem validate_ok_implies_valid_rate (cost : I32) (per : I64) (mb : I32) (mode : ThrottleMode) :
    async_time.throttle_rate.ThrottleRate.validate cost per mb mode ⦃ res =>
      ∀ r, res = .Ok r → 0 < r.cost.val ∧ 0 < r.per_nanos.val ∧ r.cost.val ≤ r.per_nanos.val ⦄ := by
  unfold async_time.throttle_rate.ThrottleRate.validate
  split
  · simp
  · rename_i hc
    split
    · simp
    · rename_i hp
      simp only [lift, bind_ok]
      split
      · simp
      · rename_i hlt
        have hcast : (IScalar.cast .I64 cost).val = cost.val := by
          simp [IScalar.cast_val_eq]
        have facts : 0 < cost.val ∧ 0 < per.val ∧ cost.val ≤ per.val := by
          refine ⟨by scalar_tac, by scalar_tac, ?_⟩
          have : ¬ per.val < (IScalar.cast .I64 cost).val := by scalar_tac
          omega
        cases mode
        · simp only [bind_ok]
          simp
          exact facts
        · simp only [bind_ok]
          simp only [↓reduceIte]
          apply WP.spec_bind (effective_burst_total _ facts.1 facts.2.2)
          intro i1 _
          split
          · simp
          · simp
            exact facts

/- Informal: a non-positive cost is the first rejection (`"cost must be > 0"`). -/
theorem validate_rejects_non_positive_cost (cost : I32) (per : I64) (mb : I32) (mode : ThrottleMode)
    (hc : cost.val ≤ 0) :
    async_time.throttle_rate.ThrottleRate.validate cost per mb mode = ok (.Err .CostMustBePositive) := by
  unfold async_time.throttle_rate.ThrottleRate.validate
  have hle : cost <= 0#i32 := by scalar_tac
  simp [hle]

/- Informal: the automatic burst is `max(1, 100 ms / nanosBetweenTokens)`, never below one token. -/
theorem automatic_burst_at_least_one (r : ThrottleRate)
    (hauto : r.maximum_burst = async_time.throttle_rate.ThrottleRate.AUTOMATIC_MAXIMUM_BURST)
    (hc : 0 < r.cost.val) (hp : r.cost.val ≤ r.per_nanos.val) :
    async_time.throttle_rate.ThrottleRate.effective_maximum_burst r ⦃ b => 1 ≤ b.val ⦄ := by
  unfold async_time.throttle_rate.ThrottleRate.effective_maximum_burst
    async_time.throttle_rate.ThrottleRate.nanos_between_tokens
  simp only [hauto, ↓reduceIte, lift, bind_ok]
  have hcast : (IScalar.cast .I64 r.cost).val = r.cost.val := by
    simp [IScalar.cast_val_eq]
  step as ⟨ nbt, hnbt ⟩
  have hnbt1 : 1 ≤ nbt.val := by
    rw [hnbt, hcast, Int.tdiv_eq_ediv_of_nonneg (by scalar_tac)]
    exact Int.le_ediv_of_mul_le (by scalar_tac) (by simpa using hp)
  step as ⟨ per100, hper100 ⟩
  split
  · simp
  · simp only [WP.spec_ok]
    scalar_tac

/- Informal: in enforcing mode any delay the bucket asks for fails the stage (`Throttle.scala:96`). -/
theorem enforcing_fails_on_deficit (d : I64) (hd : d ≠ 0#i64) :
    async_time.throttle_decision.ThrottleDecision.decide .Enforcing d = ok .Fail := by
  unfold async_time.throttle_decision.ThrottleDecision.decide
  simp [hd]

/- Informal: in shaping mode the element waits exactly the bucket's delay (`Throttle.scala:98-99`). -/
theorem shaping_delays_by_bucket_delay (d : I64) (hd : d ≠ 0#i64) :
    async_time.throttle_decision.ThrottleDecision.decide .Shaping d = ok (.Delay d) := by
  unfold async_time.throttle_decision.ThrottleDecision.decide
  simp [hd]

/- Informal: with no delay the element is pushed in either mode (`Throttle.scala:93`). -/
theorem emit_when_no_delay (mode : ThrottleMode) :
    async_time.throttle_decision.ThrottleDecision.decide mode 0#i64 = ok .Emit := by
  unfold async_time.throttle_decision.ThrottleDecision.decide
  simp

/- Informal: while a delayed element waits (outlet available, timer active) an upstream finish
does not complete the stage; otherwise it does (`Throttle.scala:69-72`). -/
theorem upstream_finish_waits_for_delayed_element (timer : Bool) :
    async_time.throttle_decision.ThrottleDecision.completes_on_upstream_finish true true = ok false ∧
    async_time.throttle_decision.ThrottleDecision.completes_on_upstream_finish false timer = ok true ∧
    async_time.throttle_decision.ThrottleDecision.completes_on_upstream_finish timer false = ok true := by
  unfold async_time.throttle_decision.ThrottleDecision.completes_on_upstream_finish
  cases timer <;> simp

-- ============================================================================
-- 2. Timer generations and deadlines (`stream_timers_timeout.qnt`)
-- ============================================================================

/- Informal: scheduling tags the new timer with a non-zero generation that becomes the active one. -/
theorem scheduled_timer_active_with_fresh_generation (s : TimerSlot) (rep : Bool) :
    async_time.timer_slot.TimerSlot.schedule s rep ⦃ p =>
      p.1.active = p.2 ∧ p.1.generation = p.2 ∧ p.2.val ≠ 0 ⦄ := by
  unfold async_time.timer_slot.TimerSlot.schedule
  split
  · simp only [WP.spec_ok]; simp
  · rename_i hne
    have hmaxv : (core.num.U64.MAX).val = U64.max := by
      simp [core.num.U64.MAX, U64.max_eq]; decide
    have hv : s.generation.val ≠ U64.max := by
      intro h
      apply hne
      apply UScalar.eq_of_val_eq
      rw [h, hmaxv]
    step as ⟨ next, hnext ⟩
    scalar_tac

/- Informal: once cancelled, no generation fires until the key is scheduled again. -/
theorem cancelled_timer_never_fires (s : TimerSlot) (g : U64) :
    (do let c ← async_time.timer_slot.TimerSlot.cancel s
        async_time.timer_slot.TimerSlot.deliver c g) ⦃ p => p.2 = false ⦄ := by
  unfold async_time.timer_slot.TimerSlot.cancel async_time.timer_slot.TimerSlot.deliver
    async_time.timer_slot.TimerSlot.is_current
  simp

/- Informal: a firing tagged with any generation but the active one is dropped unchanged
(`onInternalTimer` compares the id). -/
theorem stale_generation_never_fires (s : TimerSlot) (g : U64) (hg : g ≠ s.active) :
    async_time.timer_slot.TimerSlot.deliver s g = ok (s, false) := by
  unfold async_time.timer_slot.TimerSlot.deliver async_time.timer_slot.TimerSlot.is_current
  have hne : ¬ (s.active = g) := fun h => hg h.symm
  by_cases hact : s.active = 0#u64 <;> simp [hact, hne]

/- Informal: the active generation of a once-timer fires and removes the timer. -/
theorem once_timer_fires_and_deactivates (s : TimerSlot) (hrep : s.repeating = false)
    (hact : s.active ≠ 0#u64) :
    async_time.timer_slot.TimerSlot.deliver s s.active ⦃ p => p.2 = true ∧ p.1.active = 0#u64 ⦄ := by
  unfold async_time.timer_slot.TimerSlot.deliver async_time.timer_slot.TimerSlot.is_current
  simp [hact, hrep]

/- Informal: an empty timer key (`GraphStage.scala:1955`, `keyToTimers` before any schedule)
is never current for any generation, including `0` and `u64::MAX`. -/
theorem new_slot_never_current (g : U64) :
    (do let s ← async_time.timer_slot.TimerSlot.new
        async_time.timer_slot.TimerSlot.is_current s g) = ok false := by
  unfold async_time.timer_slot.TimerSlot.new async_time.timer_slot.TimerSlot.is_current
  simp

/- Informal: scheduling on a key (`GraphStage.scala:1955,1999-2006,2024-2036,2058`) makes the
returned generation the unique current generation across the full `U64` domain, including
wraparound from `u64::MAX` to `1`. -/
theorem scheduled_timer_is_uniquely_current (s : TimerSlot) (rep : Bool) (g : U64) :
    (do let p ← async_time.timer_slot.TimerSlot.schedule s rep
        let cur ← async_time.timer_slot.TimerSlot.is_current p.1 g
        ok (cur, p.2)) ⦃ r => r.1 = decide (g = r.2) ⦄ := by
  unfold async_time.timer_slot.TimerSlot.schedule async_time.timer_slot.TimerSlot.is_current
  split
  · by_cases h : g = 1#u64
    · subst h; simp
    · have h' : ¬ (1#u64 = g) := fun heq => h heq.symm
      simp [h, h']
  · rename_i hne
    have hmaxv : (core.num.U64.MAX).val = U64.max := by
      simp [core.num.U64.MAX, U64.max_eq]; decide
    have hv : s.generation.val ≠ U64.max := by
      intro h
      apply hne
      apply UScalar.eq_of_val_eq
      rw [h, hmaxv]
    step as ⟨ next, hnext ⟩
    have hnz : next.val ≠ 0 := by scalar_tac
    by_cases heq : g = next
    · subst heq; simp [hnz]
    · have heq' : ¬ (next = g) := fun h => heq h.symm
      simp [hnz, heq, heq']

/- Informal: every `schedule` call (`GraphStage.scala:1954,1999-2006`) issues a non-zero
generation strictly distinct from the slot's previous generation, including across `u64::MAX`
wraparound. -/
theorem schedule_advances_generation (s : TimerSlot) (rep : Bool) :
    async_time.timer_slot.TimerSlot.schedule s rep ⦃ p =>
      p.1.active = p.2 ∧ p.1.generation = p.2 ∧ p.2 ≠ 0#u64 ∧ p.2 ≠ s.generation ⦄ := by
  unfold async_time.timer_slot.TimerSlot.schedule
  split
  · rename_i hmax
    rw [WP.spec_ok, hmax]
    dsimp only
    exact ⟨rfl, rfl, by decide, by decide⟩
  · rename_i hne
    have hmaxv : (core.num.U64.MAX).val = U64.max := by
      simp [core.num.U64.MAX, U64.max_eq]; decide
    have hv : s.generation.val ≠ U64.max := by
      intro h
      apply hne
      apply UScalar.eq_of_val_eq
      rw [h, hmaxv]
    step as ⟨ next, hnext ⟩
    have hval : next.val = s.generation.val + 1 := by scalar_tac
    refine ⟨?_, ?_⟩
    · intro h0
      have hzero : next.val = 0 := by rw [h0]; rfl
      exact Nat.succ_ne_zero s.generation.val (hval.symm.trans hzero)
    · intro heq
      have hsame : next.val = s.generation.val := congrArg UScalar.val heq
      exact Nat.succ_ne_self s.generation.val (hval.symm.trans hsame)

/- Informal: rescheduling a timer on the same key (`GraphStage.scala:1999-2006,2024-2036,2058`)
always supersedes and revokes the previously issued generation, across the entire `U64` domain
including wraparound at `u64::MAX - 1` and `u64::MAX`. -/
theorem rescheduled_timer_revokes_previous_generation (s : TimerSlot) (rep1 rep2 : Bool) :
    (do let p1 ← async_time.timer_slot.TimerSlot.schedule s rep1
        let p2 ← async_time.timer_slot.TimerSlot.schedule p1.1 rep2
        async_time.timer_slot.TimerSlot.is_current p2.1 p1.2) ⦃ cur => cur = false ⦄ := by
  step with schedule_advances_generation as ⟨ p1, _, hp1_gen, _, _ ⟩
  step with schedule_advances_generation as ⟨ p2, hp2_act, _, _, hp2_ne ⟩
  unfold async_time.timer_slot.TimerSlot.is_current
  have hdiff : p2.1.active ≠ p1.2 := by
    rw [hp2_act, ← hp1_gen]
    exact hp2_ne
  split
  · rw [WP.spec_ok]; exact decide_eq_false hdiff
  · rw [WP.spec_ok]

/- Informal: once cancelled (`cancelTimer`, `GraphStage.scala:2091-2095`), no generation —
including `0` and the previously active generation — is current. -/
theorem cancelled_timer_never_current (s : TimerSlot) (g : U64) :
    (do let c ← async_time.timer_slot.TimerSlot.cancel s
        async_time.timer_slot.TimerSlot.is_current c g) = ok false := by
  unfold async_time.timer_slot.TimerSlot.cancel async_time.timer_slot.TimerSlot.is_current
  simp

/- Informal: a current timer generation implies the key is active (`isTimerActive`,
`GraphStage.scala:1955,1966-1975,2102`) and the generation is non-zero. -/
theorem current_generation_implies_active_nonzero (s : TimerSlot) (g : U64)
    (h : async_time.timer_slot.TimerSlot.is_current s g = ok true) :
    async_time.timer_slot.TimerSlot.is_active s = ok true ∧ g ≠ 0#u64 := by
  unfold async_time.timer_slot.TimerSlot.is_current at h
  unfold async_time.timer_slot.TimerSlot.is_active
  by_cases hact : s.active = 0#u64
  · simp [hact] at h
  · simp only [bne_iff_ne, ne_eq, hact, not_false_eq_true, ite_true, ok.injEq,
      decide_eq_true_eq] at h
    subst h
    exact ⟨by simp [hact], hact⟩

/- Informal: `onInternalTimer` (`GraphStage.scala:1966-1975`) fires `onTimer` if and only if
the delivered generation is currently active in `keyToTimers`. -/
theorem deliver_fires_iff_is_current (s : TimerSlot) (g : U64) :
    (do let cur ← async_time.timer_slot.TimerSlot.is_current s g
        let (_, fires) ← async_time.timer_slot.TimerSlot.deliver s g
        ok (fires = cur)) = ok true := by
  unfold async_time.timer_slot.TimerSlot.deliver async_time.timer_slot.TimerSlot.is_current
  by_cases hact : s.active.val = 0
  · simp [hact]
  · by_cases heq : s.active = g
    · cases heq
      cases s.repeating <;> simp [hact]
    · simp [hact, heq]

/- Informal: delivering any generation to a single-shot slot (`GraphStage.scala:1968-1969`)
leaves that generation non-current afterwards. -/
theorem once_delivery_revokes_currency (s : TimerSlot) (g : U64) (hrep : s.repeating = false) :
    (do let (next, _) ← async_time.timer_slot.TimerSlot.deliver s g
        async_time.timer_slot.TimerSlot.is_current next g) = ok false := by
  unfold async_time.timer_slot.TimerSlot.deliver async_time.timer_slot.TimerSlot.is_current
  by_cases hact : s.active.val = 0
  · simp [hact]
  · by_cases heq : s.active = g
    · cases heq; simp [hact, hrep]
    · simp [hact, heq]

/- Informal: delivering a repeating timer (`GraphStage.scala:1968-1975`) keeps the slot intact,
so currency of every generation `h` is preserved. -/
theorem repeating_delivery_preserves_currency (s : TimerSlot) (g h : U64)
    (hrep : s.repeating = true) :
    (do let (next, _) ← async_time.timer_slot.TimerSlot.deliver s g
        async_time.timer_slot.TimerSlot.is_current next h) =
    async_time.timer_slot.TimerSlot.is_current s h := by
  unfold async_time.timer_slot.TimerSlot.deliver async_time.timer_slot.TimerSlot.is_current
  by_cases hact : s.active.val = 0
  · simp [hact]
  · by_cases heq : s.active = g
    · cases heq; simp [hact, hrep]
    · simp [hact, heq]

/- Informal: right after activity the deadline lies `timeout` ahead, so the idle check does not
fail (`nextDeadline - now = timeout ≥ 0`). -/
theorem idle_not_expired_at_activity (now t : I64) (ht : 0 ≤ t.val) :
    (do let d ← async_time.idle_deadline.IdleDeadline.start now t
        async_time.idle_deadline.IdleDeadline.is_expired d now) = ok false := by
  unfold async_time.idle_deadline.IdleDeadline.start async_time.idle_deadline.IdleDeadline.is_expired
  simp [lift]
  exact ht

/- Informal: once downstream pulled, the backpressure timeout never fires (`waitingDemand = false`). -/
theorem backpressure_not_expired_after_pull (s : BackpressureDeadline) (now : I64) :
    (do let p ← async_time.backpressure_deadline.BackpressureDeadline.on_pull s
        async_time.backpressure_deadline.BackpressureDeadline.is_expired p now) = ok false := by
  unfold async_time.backpressure_deadline.BackpressureDeadline.on_pull
    async_time.backpressure_deadline.BackpressureDeadline.is_expired
  simp

/- Informal: the keep-alive element is injected only when `now - nextDeadline ≥ 0`. -/
theorem keep_alive_injects_only_after_deadline (d : IdleDeadline) (now : I64)
    (h : async_time.keep_alive_decision.KeepAliveDecision.decide d now = ok .Inject) :
    0 ≤ (core.num.I64.wrapping_sub now d.next_deadline).val := by
  unfold async_time.keep_alive_decision.KeepAliveDecision.decide
    async_time.idle_deadline.IdleDeadline.impl.next_deadline at h
  simp only [lift, bind_ok] at h
  by_cases hlt : core.num.I64.wrapping_sub now d.next_deadline < 0#i64
  · simp [hlt] at h
  · scalar_tac

-- ============================================================================
-- 3. Restart window, retry budget and backoff (`restart_backoff_contract.qnt`, `retry_flow_contract.qnt`)
-- ============================================================================

/- Informal: the window is overdue exactly when the 64-bit difference `deadline - now` is negative
(`resetDeadline.isOverdue()`, `RestartFlow.scala:307`). -/
theorem overdue_after_the_deadline (w : RestartWindow) (now : I64) :
    async_time.restart_window.RestartWindow.is_overdue w now ⦃ b =>
      b = decide (Int.bmod (w.reset_deadline.val - now.val) (2 ^ 64) < 0) ⦄ := by
  unfold async_time.restart_window.RestartWindow.is_overdue
  simp only [lift, bind_ok, WP.spec_ok]
  have h : (core.num.I64.wrapping_sub w.reset_deadline now).val =
      Int.bmod (w.reset_deadline.val - now.val) (2 ^ 64) := by
    simp [core.num.I64.wrapping_sub_val_eq]
  rw [← h, decide_eq_decide]
  constructor <;> intro <;> scalar_tac

/- Informal: for clock readings less than half the range of the clock apart, the window is overdue
exactly after its deadline, not at it (`Deadline.isOverdue`). -/
theorem overdue_iff_now_is_later (w : RestartWindow) (now : I64)
    (hlo : -(2 ^ 63) ≤ w.reset_deadline.val - now.val)
    (hhi : w.reset_deadline.val - now.val < 2 ^ 63) :
    async_time.restart_window.RestartWindow.is_overdue w now ⦃ b =>
      b = decide (w.reset_deadline.val < now.val) ⦄ := by
  have h := overdue_after_the_deadline w now
  rw [Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)] at h
  have hiff : (w.reset_deadline.val - now.val < 0) ↔ (w.reset_deadline.val < now.val) := by
    constructor <;> intro <;> scalar_tac
  simpa only [hiff] using h

/- Informal: an overdue reset deadline drops the count to zero before the limit is compared
(`maxRestartsReached`). -/
theorem overdue_window_resets_count (w : RestartWindow) (now : I64) (m : I32)
    (hover : (core.num.I64.wrapping_sub w.reset_deadline now).val < 0) :
    async_time.restart_window.RestartWindow.max_restarts_reached w now m ⦃ p =>
      p.1.restart_count = 0#i32 ∧ p.2 = decide (0#i32 = m) ⦄ := by
  unfold async_time.restart_window.RestartWindow.max_restarts_reached
    async_time.restart_window.RestartWindow.is_overdue
  have hlt : core.num.I64.wrapping_sub w.reset_deadline now < 0#i64 := by scalar_tac
  simp only [lift, bind_ok, hlt, decide_true, ↓reduceIte]
  exact (WP.spec_ok _).mpr ⟨rfl, rfl⟩

/- Informal: a negative `maxRestarts` (unlimited) is never reached by a non-negative count. -/
theorem unlimited_restarts_never_reached (w : RestartWindow) (now : I64) (m : I32)
    (hc : 0 ≤ w.restart_count.val) (hm : m.val < 0) :
    async_time.restart_window.RestartWindow.max_restarts_reached w now m ⦃ p => p.2 = false ⦄ := by
  unfold async_time.restart_window.RestartWindow.max_restarts_reached
    async_time.restart_window.RestartWindow.is_overdue
  simp only [lift, bind_ok]
  split
  · have : (0#i32) ≠ m := by intro h; subst h; simp at hm
    simp [this]
  · have : w.restart_count ≠ m := by intro h; subst h; scalar_tac
    simp [this]

/- Informal: a restart is scheduled only when the limit is not reached, so the count stays in
`[0, maxRestarts]`. -/
theorem restart_count_never_exceeds_max (w : RestartWindow) (m : I32)
    (hlo : 0 ≤ w.restart_count.val) (hhi : w.restart_count.val ≤ m.val) (hne : w.restart_count ≠ m) :
    async_time.restart_window.RestartWindow.schedule_restart w ⦃ w' =>
      0 ≤ w'.restart_count.val ∧ w'.restart_count.val ≤ m.val ⦄ := by
  unfold async_time.restart_window.RestartWindow.schedule_restart
  have hlt : w.restart_count.val < m.val := by
    have : w.restart_count.val ≠ m.val := fun h => hne (IScalar.eq_of_val_eq h)
    omega
  split
  · rename_i hmax
    exfalso
    have : w.restart_count.val = I32.max := by
      rw [hmax]; simp [core.num.I32.MAX, I32.max_eq]; decide
    scalar_tac
  · step as ⟨ c, hc ⟩
    constructor <;> scalar_tac

/- Informal: `planRetry` runs only when `retryNo ≠ maxRetries`, so `retryNo` stays in
`[0, maxRetries]`. -/
theorem retry_no_never_exceeds_max_retries (r : RetryBudget) (m : I32)
    (hlo : 0 ≤ r.retry_no.val) (hhi : r.retry_no.val ≤ m.val)
    (hnot : async_time.retry_budget.RetryBudget.is_exhausted r m = ok false) :
    async_time.retry_budget.RetryBudget.plan_retry r ⦃ r' =>
      0 ≤ r'.retry_no.val ∧ r'.retry_no.val ≤ m.val ⦄ := by
  unfold async_time.retry_budget.RetryBudget.is_exhausted at hnot
  have hne : r.retry_no ≠ m := by intro h; simp [h] at hnot
  have hlt : r.retry_no.val < m.val := by
    have : r.retry_no.val ≠ m.val := fun h => hne (IScalar.eq_of_val_eq h)
    omega
  unfold async_time.retry_budget.RetryBudget.plan_retry
  split
  · rename_i hmax
    exfalso
    have : r.retry_no.val = I32.max := by
      rw [hmax]; simp [core.num.I32.MAX, I32.max_eq]; decide
    scalar_tac
  · step as ⟨ n, hn ⟩
    constructor <;> scalar_tac

theorem exponential_loop_bounded (maxn : U64) (rc : U32) :
    ∀ (n : Nat) (base : U64) (dbl : U32), rc.val - dbl.val = n → base.val ≤ maxn.val →
      async_time.backoff_delay.BackoffDelay.exponential_loop maxn rc base dbl ⦃ r => r.val ≤ maxn.val ⦄ := by
  intro n
  induction n with
  | zero =>
    intro base dbl hn hb
    rw [async_time.backoff_delay.BackoffDelay.exponential_loop]
    have hnot : ¬ (dbl < rc) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    exact hb
  | succ k ih =>
    intro base dbl hn hb
    rw [async_time.backoff_delay.BackoffDelay.exponential_loop]
    have hlt : dbl < rc := by scalar_tac
    simp only [hlt, ↓reduceIte]
    split
    · step as ⟨ half, hhalf ⟩
      split
      · simp only [bind_ok]
        step as ⟨ dbl1, hdbl1 ⟩
        exact ih maxn dbl1 (by scalar_tac) (le_refl _)
      · rename_i hle
        step as ⟨ b1, hb1 ⟩
        step as ⟨ dbl1, hdbl1 ⟩
        exact ih b1 dbl1 (by scalar_tac) (by scalar_tac)
    · simp only [WP.spec_ok]
      exact hb

/- Informal: the exponential part of the backoff never exceeds `maxBackoff`
(`maxBackoff.min(minBackoff * 2^restartCount)`). -/
theorem exponential_backoff_bounded_by_max (minn maxn : U64) (rc : U32) :
    async_time.backoff_delay.BackoffDelay.exponential minn maxn rc ⦃ r => r.val ≤ maxn.val ⦄ := by
  unfold async_time.backoff_delay.BackoffDelay.exponential
  split
  · simp only [bind_ok]
    exact exponential_loop_bounded maxn rc _ minn 0#u32 rfl (by scalar_tac)
  · simp only [bind_ok]
    exact exponential_loop_bounded maxn rc _ maxn 0#u32 rfl (le_refl _)

/- Informal: the jitter only stretches the delay: unless the stretched delay overflows (then
`maxBackoff`, as `Try(...).getOrElse(maxBackoff)`), the result is at least the base delay. -/
theorem jitter_never_shortens_backoff (base maxn f d : U64) :
    async_time.backoff_delay.BackoffDelay.with_jitter base maxn f d ⦃ r =>
      base.val ≤ r.val ∨ r = maxn ⦄ := by
  unfold async_time.backoff_delay.BackoffDelay.with_jitter
  have hppm : async_time.backoff_delay.BackoffDelay.PPM.val = 1000000 := by
    simp [async_time.backoff_delay.BackoffDelay.PPM]
  have hmaxf : async_time.backoff_delay.BackoffDelay.MAX_FACTOR_PPM.val = 1000000000000 := by
    simp [async_time.backoff_delay.BackoffDelay.MAX_FACTOR_PPM]
  obtain ⟨draw, hdraw, hdrawle⟩ : ∃ draw : U64,
      (if d > async_time.backoff_delay.BackoffDelay.PPM then ok async_time.backoff_delay.BackoffDelay.PPM
        else ok d) = ok draw ∧ draw.val ≤ 1000000 := by
    split
    · exact ⟨_, rfl, by rw [hppm]⟩
    · exact ⟨d, rfl, by scalar_tac⟩
  obtain ⟨factor, hfactor, hfactorle⟩ : ∃ factor : U64,
      (if f > async_time.backoff_delay.BackoffDelay.MAX_FACTOR_PPM then
        ok async_time.backoff_delay.BackoffDelay.MAX_FACTOR_PPM else ok f) = ok factor ∧
        factor.val ≤ 1000000000000 := by
    split
    · exact ⟨_, rfl, by rw [hmaxf]⟩
    · exact ⟨f, rfl, by scalar_tac⟩
  simp only [hdraw, hfactor, bind_ok, lift]
  have hb128 : (UScalar.cast .U128 base).val = base.val :=
    UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)
  have hf128 : (UScalar.cast .U128 factor).val = factor.val :=
    UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)
  have hd128 : (UScalar.cast .U128 draw).val = draw.val :=
    UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)
  have hbase : base.val ≤ 2 ^ 64 - 1 := by scalar_tac
  have hbf : (UScalar.cast .U128 base).val * (UScalar.cast .U128 factor).val ≤
      (2 ^ 64 - 1) * 1000000000000 := by
    rw [hb128, hf128]; exact Nat.mul_le_mul hbase hfactorle
  step as ⟨ i2, hi2 ⟩
  have hi2d : i2.val * (UScalar.cast .U128 draw).val ≤ (2 ^ 64 - 1) * 1000000000000 * 1000000 := by
    rw [hi2, hd128]; exact Nat.mul_le_mul hbf hdrawle
  step as ⟨ scaled, hscaled ⟩
  step as ⟨ i6, hi6 ⟩
  step as ⟨ extra, hextra ⟩
  have hextra_le : extra.val ≤ scaled.val := by rw [hextra]; exact Nat.div_le_self _ _
  step as ⟨ total, htotal ⟩
  split
  · simp
  · rename_i hle
    simp only [WP.spec_ok]
    left
    have hmax : (UScalar.cast .U128 core.num.U64.MAX).val = 2 ^ 64 - 1 := by
      rw [UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)]
      simp [core.num.U64.MAX]; decide
    have htot : total.val < 2 ^ 64 := by scalar_tac
    have hc : (UScalar.cast .U64 total).val = total.val :=
      UScalar.cast_val_mod_pow_of_inBounds_eq _ _ (by simpa using htot)
    rw [hc]
    scalar_tac

-- ============================================================================
-- 4. Level of the restart log (`RestartFlow.scala:221-225`)
-- ============================================================================

/- `Logging.LogLevel.asInt` (`Logging.scala:509-521`): the levels as Pekko orders them. -/
def asInt : LogLevelKind → Int
  | .Off => -2147483648
  | .Error => 1
  | .Warning => 2
  | .Info => 3
  | .Debug => 4

/- The level that the settings name after `count` restarts (`RestartFlow.scala:223`). -/
def configured (s : RestartLogLevels) (count : I32) : LogLevelKind :=
  if s.critical_after.val ≤ count.val then s.critical else s.level

theorem asInt_eq_off (c : LogLevelKind) : asInt c = asInt .Off ↔ c = .Off := by
  cases c <;> simp [asInt]

theorem level_for_eq (s : RestartLogLevels) (count : I32) (least : LogLevelKind) :
    async_time.restart_log_levels.RestartLogLevels.level_for s count least =
      ok (if asInt (configured s count) = asInt .Off ∨ asInt least ≤ asInt (configured s count)
        then configured s count else least) := by
  have hchoice : (if count ≥ s.critical_after then ok s.critical else ok s.level) =
      ok (configured s count) := by
    unfold configured
    by_cases hv : s.critical_after.val ≤ count.val
    · have hc : count ≥ s.critical_after := by scalar_tac
      rw [ite_eq_left hc, ite_eq_left hv]
    · have hc : ¬ count ≥ s.critical_after := by scalar_tac
      rw [ite_eq_right hc, ite_eq_right hv]
  unfold async_time.restart_log_levels.RestartLogLevels.level_for
  rw [hchoice, bind_ok]
  generalize configured s count = c
  cases c <;> cases least <;>
    simp [asInt, async_time.restart_log_levels.RestartLogLevels.verbosity]

/- Informal: whoever has switched the log of the restarts off gets no log. -/
theorem restart_level_off_is_kept (s : RestartLogLevels) (count : I32) (least : LogLevelKind)
    (hoff : configured s count = .Off) :
    async_time.restart_log_levels.RestartLogLevels.level_for s count least ⦃ r => r = .Off ⦄ := by
  rw [level_for_eq, hoff]
  simp [WP.spec_ok]

/- Informal: unless the log is off, the level is at least as verbose as the caller asks for. -/
theorem restart_level_never_below_least (s : RestartLogLevels) (count : I32) (least : LogLevelKind)
    (hon : configured s count ≠ .Off) :
    async_time.restart_log_levels.RestartLogLevels.level_for s count least ⦃ r =>
      asInt least ≤ asInt r ⦄ := by
  rw [level_for_eq, WP.spec_ok]
  split
  · rename_i h
    exact h.resolve_left (fun h => hon ((asInt_eq_off _).mp h))
  · exact le_refl _

/- Informal: a configured level that is verbose enough is taken as it is. -/
theorem restart_level_is_the_configured_one (s : RestartLogLevels) (count : I32)
    (least : LogLevelKind) (h : asInt least ≤ asInt (configured s count)) :
    async_time.restart_log_levels.RestartLogLevels.level_for s count least ⦃ r =>
      r = configured s count ⦄ := by
  rw [level_for_eq, WP.spec_ok, ite_eq_left (Or.inr h)]

/- Informal: a configured level that is less verbose, and not off, gives way to `least`. -/
theorem restart_level_is_raised_to_least (s : RestartLogLevels) (count : I32)
    (least : LogLevelKind) (hon : configured s count ≠ .Off)
    (h : asInt (configured s count) < asInt least) :
    async_time.restart_log_levels.RestartLogLevels.level_for s count least ⦃ r => r = least ⦄ := by
  rw [level_for_eq, WP.spec_ok, ite_eq_right]
  exact not_or.mpr ⟨fun h => hon ((asInt_eq_off _).mp h), not_le.mpr h⟩

-- ============================================================================
-- 5. Restart or end (`RestartFlow.scala:185-207,277-283`, `restart_backoff_contract.qnt`)
-- ============================================================================

/- `forbidden` of `outputEnded` and `inputLeft`: what speaks against a restart besides the end of
the operator and the limit. `refused` is `!settings.restartOn(cause)`. A completion has no cause to
refuse (`RestartFlow.scala:186`), and a failure restarts under `onlyOnFailures` (`:201`). -/
def forbidden (onlyOnFailures refused : Prop) : WrappedStreamEnd → Prop
  | .Completed => onlyOnFailures
  | .Failed => refused
  | .Cancelled => onlyOnFailures ∨ refused

/- The conditions as the operator collects them, and its verdict for an answer of the predicate. -/
def verdict (how : WrappedStreamEnd) (finishing limit failuresOnly accepted : Bool) : Result Bool := do
  let c ← async_time.restart_conditions.RestartConditions.new how finishing limit failuresOnly
  async_time.restart_conditions.RestartConditions.restarts c accepted

def asked (how : WrappedStreamEnd) (finishing limit failuresOnly : Bool) : Result Bool := do
  let c ← async_time.restart_conditions.RestartConditions.new how finishing limit failuresOnly
  async_time.restart_conditions.RestartConditions.asks_predicate c

/- Informal: the operator restarts exactly if it is not finishing, nothing forbids the restart, and
the limit is not reached (`goesOn`). -/
theorem restart_goes_on_iff_nothing_forbids_it (how : WrappedStreamEnd)
    (finishing limit failuresOnly accepted : Bool) :
    verdict how finishing limit failuresOnly accepted ⦃ r =>
      r = true ↔ ¬ finishing = true ∧ ¬ forbidden (failuresOnly = true) (accepted = false) how ∧
        ¬ limit = true ⦄ := by
  cases how <;> cases finishing <;> cases limit <;> cases failuresOnly <;> cases accepted <;>
    simp [verdict, forbidden, async_time.restart_conditions.RestartConditions.new,
      async_time.restart_conditions.RestartConditions.restarts]

/- Informal: once the input or the output of the operator has ended, no stream is started any more,
whatever the other conditions are. So Pekko need not look at them (`||`). -/
theorem finishing_operator_never_restarts (how : WrappedStreamEnd) (limit failuresOnly accepted : Bool) :
    verdict how true limit failuresOnly accepted ⦃ r => r = false ⦄ := by
  simp [verdict, async_time.restart_conditions.RestartConditions.new,
    async_time.restart_conditions.RestartConditions.restarts]

/- Informal: at the limit of the restarts the operator ends, however the stream has ended. -/
theorem restart_limit_ends_the_operator (how : WrappedStreamEnd) (finishing failuresOnly accepted : Bool) :
    verdict how finishing true failuresOnly accepted ⦃ r => r = false ⦄ := by
  cases finishing <;> simp [verdict, async_time.restart_conditions.RestartConditions.new,
    async_time.restart_conditions.RestartConditions.restarts]

/- Informal: under `onlyOnFailures`, a restart follows a failure of the output only. -/
theorem only_failures_restart (how : WrappedStreamEnd) (finishing limit accepted : Bool) :
    verdict how finishing limit true accepted ⦃ r => r = true → how = .Failed ⦄ := by
  cases how <;> cases finishing <;> cases limit <;>
    simp [verdict, async_time.restart_conditions.RestartConditions.new,
      async_time.restart_conditions.RestartConditions.restarts]

/- Informal: the predicate is user code, and Pekko calls it as the last operand of `||`: never for a
completion (`:186`), for a failure after `finishing` and the limit (`:201`), and for a cancellation
after `onlyOnFailures` too (`:278`). -/
theorem predicate_is_asked_iff_pekko_calls_it (how : WrappedStreamEnd)
    (finishing limit failuresOnly : Bool) :
    asked how finishing limit failuresOnly ⦃ r =>
      r = true ↔ match how with
        | .Completed => False
        | .Failed => ¬ (finishing = true ∨ limit = true)
        | .Cancelled => ¬ (finishing = true ∨ limit = true ∨ failuresOnly = true) ⦄ := by
  cases how <;> cases finishing <;> cases limit <;> cases failuresOnly <;>
    simp [asked, async_time.restart_conditions.RestartConditions.new,
      async_time.restart_conditions.RestartConditions.asks_predicate,
      async_time.restart_conditions.RestartConditions.restarts]

/- Informal: if the predicate is not asked, any answer gives the same verdict. -/
theorem unasked_predicate_has_no_effect (how : WrappedStreamEnd)
    (finishing limit failuresOnly first second : Bool) (h : asked how finishing limit failuresOnly = ok false) :
    verdict how finishing limit failuresOnly first = verdict how finishing limit failuresOnly second := by
  revert h
  cases how <;> cases finishing <;> cases limit <;> cases failuresOnly <;>
    simp [asked, verdict, async_time.restart_conditions.RestartConditions.new,
      async_time.restart_conditions.RestartConditions.asks_predicate,
      async_time.restart_conditions.RestartConditions.restarts]

/- Informal: if the predicate is asked, its answer is the verdict. -/
theorem asked_predicate_decides (how : WrappedStreamEnd) (finishing limit failuresOnly accepted : Bool)
    (h : asked how finishing limit failuresOnly = ok true) :
    verdict how finishing limit failuresOnly accepted = ok accepted := by
  revert h
  cases how <;> cases finishing <;> cases limit <;> cases failuresOnly <;>
    simp [asked, verdict, async_time.restart_conditions.RestartConditions.new,
      async_time.restart_conditions.RestartConditions.asks_predicate,
      async_time.restart_conditions.RestartConditions.restarts]

open async_time.timer_cadence

/- Informal: GraphStage.scala:2024-2036 forwards the requested delay unchanged, and
LightArrayRevolverScheduler.scala:127-128,242-246 rejects a nonpositive one before scheduling
(zeroDelayRejected). -/
theorem fixed_delay_period (n : I64) :
    (TimerCadence.fixed_delay n = ok none ↔ n.val ≤ 0) ∧
    (TimerCadence.fixed_delay n = ok (some (.FixedDelay n)) ↔ 1 ≤ n.val) := by
  unfold TimerCadence.fixed_delay
  split <;> simp <;> scalar_tac

/- Informal: SchedulerSpec.scala:704-722 requires rejection of nonpositive periods.
GraphStage.scala:2058-2084 forwards the requested interval unchanged. In Pekko v2.0.0
LightArrayRevolverScheduler.scala:143-146,242-246 checks the period before scheduling.
LightArrayRevolverScheduler.scala:133-135,224-228 concern instrumentation and initial
dispatch, where an immediate start is valid even though the period must be positive. -/
theorem fixed_rate_period (n : I64) :
    (TimerCadence.fixed_rate n = ok none ↔ n.val ≤ 0) ∧
    (TimerCadence.fixed_rate n = ok (some (.FixedRate n)) ↔ 1 ≤ n.val) := by
  unfold TimerCadence.fixed_rate
  split <;> simp <;> scalar_tac

/- Informal: a single shot has no successor, even when delivered late
(GraphStage.scala:1947-1975,1999-2006, onceDeactivatesAfterFire). -/
theorem once_never_reschedules (deadline now : I64) :
    TimerCadence.next_deadline .Once deadline now = ok none := by
  rfl

/- Informal: a delay starts at delivery, independently of the original deadline
(GraphStage.scala:2024-2036, fixedDelayShiftsFromNow). The clock is signed modulo 2^64. -/
theorem fixed_delay_advances_from_now (period deadline now : I64) :
    ∃ t, TimerCadence.next_deadline (.FixedDelay period) deadline now = ok (some t) ∧
      t.val = (now.val + period.val).bmod (2 ^ 64) := by
  exact ⟨core.num.I64.wrapping_add now period,
    by simp [TimerCadence.next_deadline, lift], core.num.I64.wrapping_add_val_eq _ _⟩

/- Informal: the next scheduled instant stays on the original phase for any delivery time,
including missed periods and clock wrap (GraphStage.scala:2058-2070, Scheduler.scala:267-283,
fixedRatePhaseLocked). -/
theorem fixed_rate_advances_from_scheduled_deadline (period deadline now : I64) :
    ∃ t, TimerCadence.next_deadline (.FixedRate period) deadline now = ok (some t) ∧
      t.val = (deadline.val + period.val).bmod (2 ^ 64) := by
  exact ⟨core.num.I64.wrapping_add deadline period,
    by simp [TimerCadence.next_deadline, lift], core.num.I64.wrapping_add_val_eq _ _⟩

/- Informal: both periodic callbacks keep the timer registered, a single shot consumes
the registration (GraphStage.scala:1947-2065, repeatingStaysActive). -/
theorem fixed_rate_repeating_and_once_non_repeating (period : I64) :
    TimerCadence.is_repeating .Once = ok false ∧
    TimerCadence.is_repeating (.FixedDelay period) = ok true ∧
    TimerCadence.is_repeating (.FixedRate period) = ok true := by
  simp [TimerCadence.is_repeating]

end StreamStage6.Proofs
