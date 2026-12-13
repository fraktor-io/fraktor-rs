import HeavyQueueGuard
/-
Proofs about `RestartHistory::request_permission`
(`crates/fraktor-actor-kernel-domain/src/supervision/restart_history.rs`, #1687), against the
Spec translated from `crates/fraktor-actor/specs/restart_permission.qnt`:

| `restart_permission.qnt`                 | theorem                           |
|------------------------------------------|-----------------------------------|
| action `requestWith("none", r, w)`       | `request_permission_refines` (with `retries_in_window_okay_refines`) |
| `belowOneDenies`                         | `below_one_denies`                |
| `noLimitNoWindowPermits`                 | `no_limit_no_window_permits`      |
| `plainCountsEveryRequest`                | `plain_counts_every_request`      |
| `insideWindowCounts`                     | `inside_window_counts`            |
| `expiredWindowReopens`                   | `expired_window_reopens`          |
| `startIsAPastInstant` (its "never 0")    | the `StartNonZero` part of `request_permission_refines` |

`request_permission_refines` says that the Rust function returns the model's answer and moves
to the model's state, read through `abs`. It assumes what the model assumes: the count is below
the `u32` maximum (the model counts in unbounded integers, the code saturates), and `now` is not
the zero instant (the model's clock starts at 1, and Pekko's 0 means "no window").
The invariants are theorems about the model's step, so they hold of the Rust function through
`request_permission_refines`.
-/
import RestartHistory.Funs
import RestartHistory.Spec

namespace RestartHistory.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

/-! ## The `Duration` models in nanoseconds -/

/- Informal: the seconds carry `10^9` nanoseconds each and the nanoseconds stay below `10^9`,
so the order of `(secs, nanos)` is the order of the nanoseconds, and the subtraction with a
borrowed second is the subtraction of the nanoseconds. -/

private theorem lex_lt {xs ys xn yn : Nat} (hxn : xn < 1000000000) (h : xs < ys) :
    xs * 1000000000 + xn < ys * 1000000000 + yn := by
  have : (xs + 1) * 1000000000 ≤ ys * 1000000000 := Nat.mul_le_mul_right _ h
  rw [Nat.add_mul] at this
  scalar_tac

theorem partial_cmp_le (a b : core.time.Duration) :
    core.cmp.PartialOrd.le.trait_default core.time.Duration.Insts.CoreCmpPartialOrdDuration a b
      = ok (decide (a.toNanos ≤ b.toNanos)) := by
  have ha := a.nanos_lt
  have hb := b.nanos_lt
  simp only [core.cmp.PartialOrd.le.trait_default, core.cmp.PartialOrd.le.default,
    core.cmp.PartialOrd.le_body, core.time.Duration.Insts.CoreCmpPartialOrdDuration.partial_cmp,
    bind_tc_ok]
  congr 1
  rw [decide_eq_decide]
  unfold core.time.Duration.toNanos
  split_ifs with h1 h2 h3 h4
  · have := lex_lt (yn := b.nanos.val) ha h1
    simp only [true_or, true_iff]; scalar_tac
  · have := lex_lt (yn := a.nanos.val) hb h2
    simp only [Option.some.injEq, reduceCtorEq, or_self, false_iff, not_le]; scalar_tac
  · have hs : a.secs.val = b.secs.val := by scalar_tac
    simp only [true_or, true_iff, hs]; scalar_tac
  · have hs : a.secs.val = b.secs.val := by scalar_tac
    simp only [Option.some.injEq, reduceCtorEq, or_self, false_iff, not_le, hs]; scalar_tac
  · have hs : a.secs.val = b.secs.val := by scalar_tac
    simp only [or_true, true_iff, hs]; scalar_tac

theorem saturating_sub_toNanos (a b : core.time.Duration) :
    ∃ r, core.time.Duration.saturating_sub a b = ok r ∧ r.toNanos = a.toNanos - b.toNanos := by
  have ha := a.nanos_lt
  have hb := b.nanos_lt
  unfold core.time.Duration.saturating_sub
  split
  · split
    · refine ⟨_, rfl, ?_⟩
      simp only [core.time.Duration.toNanos, UScalar.ofNatCore_val_eq]
      rw [Nat.sub_mul]; scalar_tac
    · split
      · refine ⟨_, rfl, ?_⟩
        simp only [core.time.Duration.toNanos, UScalar.ofNatCore_val_eq]
        rw [Nat.sub_mul, Nat.sub_mul]; scalar_tac
      · refine ⟨_, rfl, ?_⟩
        simp only [core.time.Duration.ZERO, core.time.Duration.toNanos]
        scalar_tac
  · refine ⟨_, rfl, ?_⟩
    simp only [core.time.Duration.ZERO, core.time.Duration.toNanos]
    rename_i h
    have := lex_lt (yn := b.nanos.val) ha (show a.secs.val < b.secs.val by scalar_tac)
    scalar_tac

theorem saturating_add_one (x : Std.U32) (h : x.val < UScalar.max .U32) :
    (core.num.U32.saturating_add x 1#u32).val = x.val + 1 := by
  have hm : UScalar.max UScalarTy.U32 = 2 ^ 32 - 1 := by simp [U32.max_eq]
  simp only [core.num.U32.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  rw [hm] at h ⊢
  have h1 : (1#u32).val = 1 := by scalar_tac
  simp only [UScalar.val] at h1 h
  rw [h1, Nat.min_eq_right (by scalar_tac)]
  simp only [UScalarTy.numBits]
  exact Nat.mod_eq_of_lt (by scalar_tac)

/- The truncated difference of naturals is at most `c` exactly when the signed one is, which
is how Pekko's `Long` subtraction (line 77) and the saturating `Duration` one agree. Stated
on variables, so no large literal reaches `scalar_tac`. -/
private theorem int_sub_le {a b c : Nat} (h : a - b ≤ c) : (a : Int) - (b : Int) ≤ (c : Int) := by
  scalar_tac

private theorem int_sub_not_le {a b c : Nat} (h : ¬ a - b ≤ c) : ¬ ((a : Int) - (b : Int) ≤ (c : Int)) := by
  scalar_tac

/-! ## The state of `RestartHistory` read as Pekko's `ChildRestartStats` -/

/-- `None` is Pekko's `0` for "no window is open" (`FaultHandling.scala:73`). -/
def abs (h : supervision.restart_history.RestartHistory) : Spec.Stats :=
  { maxNrOfRetriesCount := h.count.val
    restartTimeWindowStartNanos := match h.window_start with
      | none => 0
      | some d => d.toNanos }

/-- A window start that fraktor keeps is never the zero instant, so it never reads as Pekko's
"no window". It holds when `now` is never zero, since the start is always a former `now`. -/
def StartNonZero (h : supervision.restart_history.RestartHistory) : Prop :=
  ∀ d, h.window_start = some d → d.toNanos ≠ 0

open supervision.restart_history supervision.retry_limit in
/- Informal: the count goes up by one (it is below the `u32` maximum), the start is the stored
one or `now`, the saturating difference of nanoseconds is at most the window exactly when Pekko's
signed difference is (a negative difference is inside both), and the two branches write the same
state. -/
theorem retries_in_window_okay_refines (count : Std.U32) (start : Option core.time.Duration)
    (m : Std.U32) (w now : core.time.Duration)
    (hc : count.val < UScalar.max .U32) (hn : now.toNanos ≠ 0)
    (hs : StartNonZero ⟨count, start⟩) :
    RestartHistory.retries_in_window_okay ⟨count, start⟩ (some m) w now ⦃ r =>
      (r.1, abs r.2) = Spec.retriesInWindowOkay (abs ⟨count, start⟩) m.val w.toNanos now.toNanos ∧
      StartNonZero r.2 ⦄ := by
  have hsat := saturating_add_one count hc
  unfold RestartHistory.retries_in_window_okay
  simp only [lift, bind_ok]
  cases start with
  | none =>
    obtain ⟨d, hd, hdv⟩ := saturating_sub_toNanos now now
    step*
    simp only [hd, bind_ok, partial_cmp_le, hdv, Nat.sub_self, Nat.zero_le, decide_true,
      ↓reduceIte, RetryLimit.permits, WP.spec_ok]
    constructor
    · simp only [abs, Spec.retriesInWindowOkay, ↓reduceIte, Int.sub_self, Int.natCast_nonneg,
        Prod.mk.injEq, UScalar.le_equiv, hsat, and_true]
      rfl
    · intro d' hd'
      simp only [Option.some.injEq] at hd'
      rw [← hd']; exact hn
  | some st =>
    have hst : st.toNanos ≠ 0 := hs st rfl
    obtain ⟨d, hd, hdv⟩ := saturating_sub_toNanos now st
    step*
    simp only [hd, bind_ok, partial_cmp_le, hdv]
    by_cases hin : now.toNanos - st.toNanos ≤ w.toNanos
    · have hin' := int_sub_le hin
      simp only [hin, decide_true, ↓reduceIte, RetryLimit.permits, bind_ok, WP.spec_ok]
      constructor
      · simp only [abs, Spec.retriesInWindowOkay, hst, ↓reduceIte, hin', Prod.mk.injEq,
          UScalar.le_equiv, hsat, and_true]
        rfl
      · intro d' hd'
        simp only [Option.some.injEq] at hd'
        rw [← hd']; exact hst
    · have hin' := int_sub_not_le hin
      simp only [hin, decide_false, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      constructor
      · simp only [abs, Spec.retriesInWindowOkay, hst, ↓reduceIte, hin', Prod.mk.injEq,
          Spec.Stats.mk.injEq, true_and]
        scalar_tac
      · intro d' hd'
        simp only [Option.some.injEq] at hd'
        rw [← hd']; exact hn

/-! ## `request_permission` is the model's `requestWith("none", ...)` -/

open supervision.restart_history supervision.retry_limit in
/- Informal: a limit of zero answers no and keeps the history; no limit and no window answer
yes and keep it; a limit without a window counts and compares; a window defaults an omitted
limit to one and goes to `retries_in_window_okay_refines`. -/
theorem request_permission_refines (h : RestartHistory) (limit : RetryLimit)
    (window : Option core.time.Duration) (now : core.time.Duration)
    (hc : h.count.val < UScalar.max .U32) (hn : now.toNanos ≠ 0) (hs : StartNonZero h) :
    RestartHistory.request_permission h limit window now ⦃ r =>
      (r.1, abs r.2) =
        Spec.requestRestartPermission (abs h) (limit.map (·.val)) (window.map (·.toNanos))
          now.toNanos ∧
      StartNonZero r.2 ⦄ := by
  obtain ⟨count, start⟩ := h
  unfold RestartHistory.request_permission
  cases limit with
  | none =>
    cases window with
    | none =>
      simp only [RetryLimit.forbids_restart, core.option.Option.Insts.CoreCmpPartialEqOption.eq,
        RetryLimit.is_unlimited, core.option.Option.is_none]
      step*
      all_goals first
        | exact ⟨rfl, hs⟩
        | (exfalso; simp_all)
    | some w =>
      simp only [RetryLimit.forbids_restart, core.option.Option.Insts.CoreCmpPartialEqOption.eq,
        RetryLimit.for_window, RetryLimit.new]
      step*
      simp only [Spec.requestRestartPermission, Option.map_none, Option.map_some]
      -- The limit the code defaults to is taken from the goal, not written here, so a code that
      -- defaults to another limit fails on `hone` instead of on unifying two literals.
      refine WP.spec_mono (retries_in_window_okay_refines count start _ w now hc hn hs) ?_
      intro r hr
      have hone : (1#u32 : Std.U32).val = 1 := by scalar_tac
      rw [hone] at hr
      exact hr
  | some m =>
    by_cases hm : m.val = 0
    · have hlt : m.val < 1 := by scalar_tac
      have hm0 : m = 0#u32 := by scalar_tac
      subst hm0
      simp only [RetryLimit.forbids_restart, core.option.Option.Insts.CoreCmpPartialEqOption.eq]
      step*
      cases window <;> exact ⟨rfl, hs⟩
    · have hm1 : ¬ m.val < 1 := by scalar_tac
      have hm0 : ¬ m = 0#u32 := by intro e; apply hm; rw [e]; scalar_tac
      cases window with
      | none =>
        have hsat := saturating_add_one count hc
        simp only [RetryLimit.forbids_restart, core.option.Option.Insts.CoreCmpPartialEqOption.eq,
          RetryLimit.is_unlimited, core.option.Option.is_none, RestartHistory.record_plain,
          RetryLimit.permits]
        step*
        all_goals first
          | (exfalso; simp_all; done)
          | (simp only [lift, bind_ok, WP.spec_ok, Spec.requestRestartPermission, Option.map, hm1,
              ↓reduceIte, abs, Prod.mk.injEq, UScalar.le_equiv, hsat]
             exact ⟨⟨decide_eq_decide.mpr Iff.rfl, trivial⟩, hs⟩)
      | some w =>
        simp only [RetryLimit.forbids_restart, core.option.Option.Insts.CoreCmpPartialEqOption.eq,
          RetryLimit.for_window, RetryLimit.new]
        step*
        simp only [Spec.requestRestartPermission, Option.map_some, hm1, ↓reduceIte]
        exact retries_in_window_okay_refines count start m w now hc hn hs

/-! ## The model's invariants hold of every request -/

/- Informal: each invariant is a case of `requestRestartPermission`; unfold it and compare. -/

theorem below_one_denies (s : Spec.Stats) (retries window : Option Nat) (now : Nat) :
    let o := Spec.requestRestartPermission s retries window now
    Spec.BelowOneDenies retries s o.1 o.2 := by
  intro o ⟨r, hr, hlt⟩
  simp only [o, hr, Spec.requestRestartPermission, hlt, ↓reduceIte, and_self]

theorem no_limit_no_window_permits (s : Spec.Stats) (retries window : Option Nat) (now : Nat) :
    let o := Spec.requestRestartPermission s retries window now
    Spec.NoLimitNoWindowPermits retries window s o.1 o.2 := by
  intro o hr hw
  simp only [o, hr, hw, Spec.requestRestartPermission, and_self]

theorem plain_counts_every_request (s : Spec.Stats) (retries window : Option Nat) (now : Nat) :
    let o := Spec.requestRestartPermission s retries window now
    Spec.PlainCountsEveryRequest retries window s o.1 o.2 := by
  intro o r hr h1 hw
  have : ¬ r < 1 := by scalar_tac
  simp only [o, hr, hw, Spec.requestRestartPermission, this, ↓reduceIte, and_self]

theorem inside_window_counts (s : Spec.Stats) (retries window : Option Nat) (now : Nat) :
    let o := Spec.requestRestartPermission s retries window now
    Spec.InsideWindowCounts retries window now s o.1 o.2 := by
  intro o w hw hr hin
  have hins : ((now : Int) - ((if s.restartTimeWindowStartNanos = 0 then now
      else s.restartTimeWindowStartNanos : Nat) : Int)) ≤ (w : Int) := by
    split
    · simp only [Int.sub_self, Int.natCast_nonneg]
    · rename_i h0
      rcases hin with h | h
      · exact absurd h h0
      · exact h
  cases retries with
  | none =>
    simp only [o, hw, Spec.requestRestartPermission, Spec.retriesInWindowOkay, hins, ↓reduceIte,
      Spec.windowLimit, Option.getD_none, and_self]
  | some r =>
    have : ¬ r < 1 := by have := hr r rfl; scalar_tac
    simp only [o, hw, Spec.requestRestartPermission, this, Spec.retriesInWindowOkay, hins,
      ↓reduceIte, Spec.windowLimit, Option.getD_some, and_self]

theorem expired_window_reopens (s : Spec.Stats) (retries window : Option Nat) (now : Nat) :
    let o := Spec.requestRestartPermission s retries window now
    Spec.ExpiredWindowReopens retries window now s o.1 o.2 := by
  intro o w hw hr h0 hout
  have hout' : ¬ ((now : Int) - ((if s.restartTimeWindowStartNanos = 0 then now
      else s.restartTimeWindowStartNanos : Nat) : Int)) ≤ (w : Int) := by
    simp only [h0, ↓reduceIte, Int.not_le]; exact hout
  cases retries with
  | none =>
    simp only [o, hw, Spec.requestRestartPermission, Spec.retriesInWindowOkay, hout',
      ↓reduceIte, and_self]
  | some r =>
    have : ¬ r < 1 := by have := hr r rfl; scalar_tac
    simp only [o, hw, Spec.requestRestartPermission, this, Spec.retriesInWindowOkay, hout',
      ↓reduceIte, and_self]

end RestartHistory.Proofs
