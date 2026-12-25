/-
Proofs about `JournalFailurePolicy` and `JournalFailureBackoff`
(`crates/persistence/domain/src/journal_failure/`, #2400), against the Spec translated from
`crates/persistence/kernel/specs/interface/persistence_write_failure_contract.qnt`:

| `persistence_write_failure.qnt` | theorem                                                    |
|---------------------------------|------------------------------------------------------------|
| `mayRestart(a)`                 | `restarts_iff_may_restart`                                 |
| `nextDelay(a)`                  | `delay_refines`                                            |
| `afterFailure(a)`               | `restart_has_next_attempt_and_delay`                       |
| `defaultStops`                  | `stop_policy_never_restarts`                               |
| `restartsWithinLimit`           | `attempts_stay_within_limit`                               |
| `delayWithinBounds`             | `delay_within_bounds`                                      |
| `delayReachesMaximum`           | `delay_is_maximum_once_doubling_passes_it`, `delay_reaches_maximum` |

`new_accepts_only_ordered_positive_delays` proves the precondition `Valid` for every backoff that
`new` returns. `with_max_restarts` changes neither delay. It is not extracted, because Aeneas has no
model of `NonZeroU32`.

Outline: `delay` compares `lo` with `hi >> k`, which holds exactly when `lo * 2^k ≤ hi`. So it
returns `min (lo * 2^k) hi`, without an overflow. The bounds, the growth, and the maximum follow
from this closed form, and an induction connects it to `nextDelay`.
-/
import JournalFailureRestart.Funs
import JournalFailureRestart.Spec

namespace JournalFailureRestart

open Aeneas Aeneas.Std Result fraktor_persistence_domain
open journal_failure.journal_failure_backoff journal_failure.journal_failure_policy
open journal_failure.pending_restart

/-- What `JournalFailureBackoff::new` ensures. -/
def Valid (b : JournalFailureBackoff) : Prop :=
  0 < b.min.toNanos ∧ b.min.toNanos ≤ b.max.toNanos

/-- The delay in nanoseconds before restart number `attempt`, in closed form. -/
def delayNanos (b : JournalFailureBackoff) (attempt : Nat) : Nat :=
  min (b.min.toNanos * 2 ^ (attempt - 1)) b.max.toNanos

/-- The policy without the machine integers. -/
def toSpec : JournalFailurePolicy → Spec.Policy
  | .Stop => .stop
  | .RestartWithBackoff b => .restart b.min.toNanos b.max.toNanos (b.max_restarts.map (·.val))

private theorem u32_saturating_sub_val (x y : U32) :
    (core.num.U32.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U32.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  rw [Nat.max_eq_right (Nat.zero_le _)]
  exact Nat.mod_eq_of_lt (by scalar_tac)

private theorem u32_saturating_add_val (x y : U32) :
    (core.num.U32.saturating_add x y).val = min U32.max (x.val + y.val) := by
  simp only [core.num.U32.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  have hmax : UScalar.max .U32 = U32.max := by scalar_tac
  rw [hmax]
  have hlt : U32.max < 2 ^ UScalarTy.numBits .U32 := by scalar_tac
  exact Nat.mod_eq_of_lt (lt_of_le_of_lt (Nat.min_le_left _ _) hlt)

private theorem toNanos_lt (d : core.time.Duration) : d.toNanos < 2 ^ 94 := by
  have h1 := d.secs.hBounds
  have h2 := d.nanos_lt
  simp only [core.time.Duration.toNanos, UScalarTy.numBits] at *
  scalar_tac

private theorem as_nanos_val (d : core.time.Duration) :
    core.time.Duration.as_nanos d ⦃ n => n.val = d.toNanos ⦄ := by
  simp [core.time.Duration.as_nanos]

private theorem from_nanos_u128_val (n : U128) (d : core.time.Duration) (h : n.val ≤ d.toNanos) :
    core.time.Duration.from_nanos_u128 n ⦃ r => r.toNanos = n.val ⦄ := by
  have hs : n.val / 1000000000 < 18446744073709551616 := by
    have h1 := d.secs.hBounds
    have h2 := d.nanos_lt
    apply Nat.div_lt_of_lt_mul
    simp only [core.time.Duration.toNanos, UScalarTy.numBits] at *
    scalar_tac
  simp [core.time.Duration.from_nanos_u128, hs, core.time.Duration.toNanos, Nat.div_add_mod']

private theorem maximum_le_shifted (b : JournalFailureBackoff) (hb : Valid b) (k : Nat)
    (hk : 94 ≤ k) : b.max.toNanos ≤ b.min.toNanos * 2 ^ k :=
  calc b.max.toNanos ≤ 2 ^ 94 := (toNanos_lt _).le
    _ ≤ 2 ^ k := Nat.pow_le_pow_right (by decide) hk
    _ ≤ b.min.toNanos * 2 ^ k := Nat.le_mul_of_pos_left _ hb.1

/-- `new` accepts exactly the delays with `0 < min ≤ max`, and keeps both. -/
theorem new_accepts_only_ordered_positive_delays (lo hi : core.time.Duration) :
    JournalFailureBackoff.new lo hi ⦃ r =>
      (r = none ↔ lo.toNanos = 0 ∨ hi.toNanos < lo.toNanos) ∧
      ∀ b, r = some b → Valid b ∧ b = ⟨lo, hi, none⟩ ⦄ := by
  have hz : (lo.secs.val = 0 ∧ lo.nanos.val = 0) ↔ lo.toNanos = 0 := by
    simp [core.time.Duration.toNanos]
  unfold JournalFailureBackoff.new
  simp only [core.time.Duration.is_zero, bind_ok, decide_eq_true_eq]
  split
  · next h => simp [hz.mp h]
  · next h =>
    have h0 := mt hz.mpr h
    simp only [core.time.Duration.as_nanos, bind_ok]
    split
    · next hgt => simp at hgt; simp [hgt]
    · next hgt =>
      simp at hgt
      simp [h0, Valid, Nat.pos_of_ne_zero h0, hgt]

/-- `delay` never panics, and doubles the minimum `attempt - 1` times, up to the maximum. -/
theorem delay_closed_form (b : JournalFailureBackoff) (hb : Valid b) (attempt : U32) :
    JournalFailureBackoff.delay b attempt ⦃ d => d.toNanos = delayNanos b attempt.val ⦄ := by
  unfold JournalFailureBackoff.delay
  simp only [lift, bind_ok]
  have hk := u32_saturating_sub_val attempt 1#u32
  generalize core.num.U32.saturating_sub attempt 1#u32 = k at hk
  have hk : k.val = attempt.val - 1 := by simpa using hk
  simp only [core.time.Duration.as_nanos, bind_ok]
  split
  · next h =>
    have h : 94 ≤ k.val := by scalar_tac
    simp only [WP.spec_ok, delayNanos, ← hk]
    exact (Nat.min_eq_right (maximum_le_shifted b hb _ h)).symm
  · next h =>
    have h : k.val < 128 := by scalar_tac
    step as ⟨limit, hlimit⟩
    simp only [Nat.shiftRight_eq_div_pow] at hlimit
    have hpow : 0 < 2 ^ k.val := Nat.pow_pos (by decide)
    split
    · next hgt =>
      have hgt : b.max.toNanos < b.min.toNanos * 2 ^ k.val := by
        apply (Nat.div_lt_iff_lt_mul hpow).mp
        rw [← hlimit]
        simpa using hgt
      simp only [WP.spec_ok, delayNanos, ← hk]
      exact (Nat.min_eq_right hgt.le).symm
    · next hle =>
      have hle : b.min.toNanos * 2 ^ k.val ≤ b.max.toNanos := by
        apply (Nat.le_div_iff_mul_le hpow).mp
        rw [← hlimit]
        simpa using hle
      step as ⟨shifted, hshifted⟩
      have hval : shifted.val = b.min.toNanos * 2 ^ k.val := by
        simp only [Nat.shiftLeft_eq] at hshifted
        rw [hshifted]
        apply Nat.mod_eq_of_lt
        have := toNanos_lt b.max
        simp only [U128.size]
        exact lt_of_le_of_lt hle (lt_trans this (by simp [U128.numBits]))
      have hmax := from_nanos_u128_val shifted b.max (hval ▸ hle)
      apply WP.spec_mono hmax
      intro d hd
      rw [hd, hval, delayNanos, ← hk, Nat.min_eq_left hle]

private theorem double_below (x hi : Nat) :
    min (x * 2) hi = if 2 * min x hi > hi then hi else 2 * min x hi := by
  split <;> scalar_tac

private theorem delayNanos_eq_delayAfter (b : JournalFailureBackoff) (hb : Valid b) (n : Nat) :
    delayNanos b (n + 1) = Spec.delayAfter b.min.toNanos b.max.toNanos n := by
  induction n with
  | zero => simp [delayNanos, Spec.delayAfter, Spec.nextDelay, hb.2]
  | succ n ih =>
    simp only [Spec.delayAfter, Spec.nextDelay, ← ih, delayNanos, Nat.add_sub_cancel,
      Nat.succ_ne_zero, ite_false, Nat.pow_succ, ← Nat.mul_assoc]
    exact double_below _ _

/-- The delay is the minimum first, and then `nextDelay` of the delay before it. -/
theorem delay_refines (b : JournalFailureBackoff) (hb : Valid b) (attempt : U32)
    (h : 1 ≤ attempt.val) :
    JournalFailureBackoff.delay b attempt ⦃ d =>
      d.toNanos = Spec.delayAfter b.min.toNanos b.max.toNanos (attempt.val - 1) ⦄ := by
  apply WP.spec_mono (delay_closed_form b hb attempt)
  intro d hd
  rw [hd, ← delayNanos_eq_delayAfter b hb, Nat.sub_add_cancel h]

theorem delay_within_bounds (b : JournalFailureBackoff) (hb : Valid b) (attempt : U32) :
    JournalFailureBackoff.delay b attempt ⦃ d =>
      b.min.toNanos ≤ d.toNanos ∧ d.toNanos ≤ b.max.toNanos ⦄ := by
  apply WP.spec_mono (delay_closed_form b hb attempt)
  intro d hd
  rw [hd]
  exact ⟨Nat.le_min.mpr ⟨Nat.le_mul_of_pos_right _ (Nat.pow_pos (by decide)), hb.2⟩,
    Nat.min_le_right _ _⟩

/-- A later attempt never waits for less time. -/
theorem delay_never_falls (b : JournalFailureBackoff) (hb : Valid b) (earlier later : U32)
    (h : earlier.val ≤ later.val) :
    JournalFailureBackoff.delay b earlier ⦃ d =>
      JournalFailureBackoff.delay b later ⦃ d' => d.toNanos ≤ d'.toNanos ⦄ ⦄ := by
  apply WP.spec_mono (delay_closed_form b hb earlier)
  intro d hd
  apply WP.spec_mono (delay_closed_form b hb later)
  intro d' hd'
  rw [hd, hd']
  have hpow : 2 ^ (earlier.val - 1) ≤ 2 ^ (later.val - 1) :=
    Nat.pow_le_pow_right (by decide) (Nat.sub_le_sub_right h 1)
  exact min_le_min_right _ (Nat.mul_le_mul_left _ hpow)

/-- For 1 ns and 10 s this holds from attempt 35 on. -/
theorem delay_is_maximum_once_doubling_passes_it (b : JournalFailureBackoff) (hb : Valid b)
    (attempt : U32) (h : b.max.toNanos ≤ b.min.toNanos * 2 ^ (attempt.val - 1)) :
    JournalFailureBackoff.delay b attempt ⦃ d => d.toNanos = b.max.toNanos ⦄ := by
  apply WP.spec_mono (delay_closed_form b hb attempt)
  intro d hd
  rw [hd, delayNanos, Nat.min_eq_right h]

/-- Every backoff reaches its maximum, because a `Duration` has fewer than `2 ^ 94` nanoseconds. -/
theorem delay_reaches_maximum (b : JournalFailureBackoff) (hb : Valid b) (attempt : U32)
    (h : 95 ≤ attempt.val) :
    JournalFailureBackoff.delay b attempt ⦃ d => d.toNanos = b.max.toNanos ⦄ :=
  delay_is_maximum_once_doubling_passes_it b hb attempt
    (maximum_le_shifted b hb _ (by scalar_tac))

theorem stop_policy_never_restarts (restarts : U32) (stopRequested : Bool) :
    JournalFailurePolicy.next_restart .Stop restarts stopRequested = ok none := by
  rfl

theorem requested_stop_never_restarts (policy : JournalFailurePolicy) (restarts : U32) :
    JournalFailurePolicy.next_restart policy restarts true = ok none := by
  cases policy <;> rfl

private theorem backoff_next_restart (b : JournalFailureBackoff) (hb : Valid b) (restarts : U32) :
    JournalFailureBackoff.next_restart b restarts ⦃ r =>
      (r.isSome = true ↔ ∀ m, b.max_restarts = some m → restarts.val < m.val) ∧
      ∀ p, r = some p → p.attempt.val = min U32.max (restarts.val + 1) ∧
        p.delay.toNanos =
          Spec.delayAfter b.min.toNanos b.max.toNanos (p.attempt.val - 1) ⦄ := by
  have hattempt := u32_saturating_add_val restarts 1#u32
  have hpos : 1 ≤ (core.num.U32.saturating_add restarts 1#u32).val := by
    rw [hattempt]
    exact Nat.le_min.mpr ⟨by scalar_tac, by scalar_tac⟩
  have hdelay := delay_refines b hb _ hpos
  unfold JournalFailureBackoff.next_restart
  simp only [lift, bind_ok]
  split
  · next hnone =>
    step with hdelay as ⟨d, hd⟩
    simpa [hnone, hd] using hattempt
  · next m hsome =>
    split
    · next hge =>
      have hge : m.val ≤ restarts.val := by simpa using hge
      simp [hsome, hge]
    · next hlt =>
      have hlt : restarts.val < m.val := by simpa using hlt
      step with hdelay as ⟨d, hd⟩
      simpa [hsome, hd, hlt] using hattempt

/-- The actor restarts exactly when Quint lets it restart. -/
theorem restarts_iff_may_restart (policy : JournalFailurePolicy)
    (hp : ∀ b, policy = .RestartWithBackoff b → Valid b) (restarts : U32) (stopRequested : Bool) :
    JournalFailurePolicy.next_restart policy restarts stopRequested ⦃ r =>
      r.isSome = true ↔ Spec.MayRestart (toSpec policy) restarts.val stopRequested ⦄ := by
  cases policy with
  | Stop => simp [stop_policy_never_restarts, toSpec, Spec.MayRestart]
  | RestartWithBackoff b =>
    cases stopRequested with
    | true => simp [requested_stop_never_restarts, toSpec, Spec.MayRestart]
    | false =>
      apply WP.spec_mono (backoff_next_restart b (hp b rfl) restarts)
      intro r hr
      simpa [toSpec, Spec.MayRestart] using hr.1

/-- A restart counts one more than the restarts before it, and waits for the delay of that number.
The number stays at `u32::MAX` once it is there. -/
theorem restart_has_next_attempt_and_delay (b : JournalFailureBackoff) (hb : Valid b)
    (restarts : U32) (stopRequested : Bool) :
    JournalFailurePolicy.next_restart (.RestartWithBackoff b) restarts stopRequested ⦃ r =>
      ∀ p, r = some p → p.attempt.val = min U32.max (restarts.val + 1) ∧
        p.delay.toNanos =
          Spec.delayAfter b.min.toNanos b.max.toNanos (p.attempt.val - 1) ⦄ := by
  cases stopRequested with
  | true => simp [requested_stop_never_restarts]
  | false => exact WP.spec_mono (backoff_next_restart b hb restarts) fun _ hr => hr.2

theorem attempts_stay_within_limit (b : JournalFailureBackoff) (hb : Valid b) (m : U32)
    (hm : b.max_restarts = some m) (restarts : U32) (stopRequested : Bool) :
    JournalFailurePolicy.next_restart (.RestartWithBackoff b) restarts stopRequested ⦃ r =>
      ∀ p, r = some p → p.attempt.val ≤ m.val ⦄ := by
  cases stopRequested with
  | true => simp [requested_stop_never_restarts]
  | false =>
    apply WP.spec_mono (backoff_next_restart b hb restarts)
    intro r hr p hp
    have hlt := hr.1.mp (by simp [hp]) m hm
    rw [(hr.2 p hp).1]
    exact le_trans (Nat.min_le_right _ _) hlt

end JournalFailureRestart
