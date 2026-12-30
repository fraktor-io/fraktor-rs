import DnsCache.Generated
import DnsCache.Spec
/-
Proofs about the extracted deadlines of `fraktor-actor-domain` for cached DNS answers.

Source: `crates/actor/kernel/specs/interface/simple_dns_cache_contract.qnt`, the helpers `deadline` and
`isValid` and the invariants `hitIsLastPutAndNotExpired` and `neverExpiredEntryIsAnswered`. Every theorem
holds for every `i64`: negative times and lifetimes, and those whose sum leaves the range.

Outline: a saturating sum is the sum over the integers, brought to the nearest `i64`. The rest compares
integers.
-/

namespace DnsCache.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DnsCache.Spec
open dns.cache_deadline dns.cache_lifetime

/-- The policy of the contract that a lifetime stands for. -/
def policyOf : CacheLifetime → Policy
  | .Never => .never
  | .Forever => .forever
  | .Millis millis => .ttl millis.val

theorem nearestTime_eq (time : Int) : nearestTime time = max I64.min (min I64.max time) := by
  unfold nearestTime leastTime foreverUntil
  scalar_tac

theorem saturating_add_val (x y : I64) :
    (core.num.I64.saturating_add x y).val = nearestTime (x.val + y.val) := by
  change (BitVec.ofInt 64 (max (IScalar.min .I64) (min (IScalar.max .I64) (x.val + y.val)))).toInt = _
  rw [IScalar.min_IScalarTy_I64_eq, IScalar.max_IScalarTy_I64_eq, nearestTime_eq]
  apply BitVec.toInt_ofInt_eq_self (by decide) <;> scalar_tac

theorem saturating_sub_val (x y : I64) :
    (core.num.I64.saturating_sub x y).val = nearestTime (x.val - y.val) := by
  change (BitVec.ofInt 64 (max (IScalar.min .I64) (min (IScalar.max .I64) (x.val - y.val)))).toInt = _
  rw [IScalar.min_IScalarTy_I64_eq, IScalar.max_IScalarTy_I64_eq, nearestTime_eq]
  apply BitVec.toInt_ofInt_eq_self (by decide) <;> scalar_tac

/-- `isValid`: an entry is live exactly before its deadline. -/
theorem is_live_at_refines (entry : CacheDeadline) (now : I64) :
    CacheDeadline.is_live_at entry now
      ⦃ live => live = true ↔ isValid entry.millis.val now.val ⦄ := by
  unfold CacheDeadline.is_live_at isValid
  simp [WP.spec_ok]

/-- `deadline`: the deadline is the one of the contract, or the nearest time that there is. -/
theorem deadline_refines (lifetime : CacheLifetime) (now : I64) :
    CacheLifetime.deadline lifetime now
      ⦃ entry => entry.millis.val = nearestTime (deadline (policyOf lifetime) now.val) ⦄ := by
  unfold CacheLifetime.deadline CacheDeadline.at
  cases lifetime with
  | Never =>
    have h := saturating_sub_val now 1#i64
    simpa [WP.spec_ok, lift, policyOf, deadline] using h
  | Forever =>
    simp [WP.spec_ok, policyOf, deadline, nearestTime, leastTime, foreverUntil, core.num.I64.MAX]
    rfl
  | Millis millis =>
    have h := saturating_add_val now millis
    simpa [WP.spec_ok, lift, policyOf, deadline] using h

/-- Whether an entry that is put at `put` is answered at `now`. -/
def answered (lifetime : CacheLifetime) (put now : I64) : Result Bool := do
  let entry ← CacheLifetime.deadline lifetime put
  CacheDeadline.is_live_at entry now

/-- `hitIsLastPutAndNotExpired`, `neverExpiredEntryIsAnswered`: an entry is answered exactly while the
contract says so. Only at the largest time that there is, no entry is answered. -/
theorem answered_refines (lifetime : CacheLifetime) (put now : I64) :
    answered lifetime put now
      ⦃ live => live = true ↔
        isValid (deadline (policyOf lifetime) put.val) now.val ∧ now.val ≠ foreverUntil ⦄ := by
  unfold answered
  apply WP.spec_bind (deadline_refines lifetime put)
  intro entry hEntry
  apply WP.spec_mono (is_live_at_refines entry now)
  intro live hLive
  rw [hLive, hEntry]
  unfold isValid nearestTime leastTime foreverUntil
  scalar_tac

/-- `Never`: the entry is answered only on a clock that is set back to more than a millisecond before
the put, so not when it is put, nor at any later time. -/
theorem never_is_not_answered (put now : I64) :
    answered .Never put now ⦃ live => live = true ↔ now.val < put.val - 1 ⦄ := by
  apply WP.spec_mono (answered_refines .Never put now)
  intro live hLive
  rw [hLive]
  unfold policyOf deadline isValid foreverUntil
  scalar_tac

/-- `Forever`: the entry is answered at every time before the largest one. -/
theorem forever_is_answered (put now : I64) :
    answered .Forever put now ⦃ live => live = true ↔ now.val ≠ foreverUntil ⦄ := by
  apply WP.spec_mono (answered_refines .Forever put now)
  intro live hLive
  rw [hLive]
  unfold policyOf deadline isValid foreverUntil
  scalar_tac

/-- `CachePolicyIsOrdered`: the order of the lifetimes is the one of the policies. -/
theorem cache_policy_order (lifetime other : CacheLifetime) :
    CacheLifetime.is_shorter_than lifetime other
      ⦃ shorter => shorter = true ↔ isShorter (policyOf lifetime) (policyOf other) ⦄ := by
  cases lifetime <;> cases other <;>
    simp [CacheLifetime.is_shorter_than, WP.spec_ok, isShorter, policyOf]

/-- The shorter of two lifetimes, the first one when neither is shorter. -/
def shorterOf (first second : CacheLifetime) : Result CacheLifetime := do
  let isShorterOne ← CacheLifetime.is_shorter_than second first
  if isShorterOne then ok second else ok first

/-- The shortest of the positive policy and the lifetimes of the records (`AsyncDnsResolver.scala:140`). -/
def minimum (positive : CacheLifetime) : List CacheLifetime → Result CacheLifetime
  | [] => ok positive
  | lifetime :: rest => do
    let shorter ← shorterOf positive lifetime
    minimum shorter rest

/-- `min`: the answer is kept for one of the given lifetimes, and none of them is shorter. -/
theorem positive_ttl_is_minimum (positive : CacheLifetime) (lifetimes : List CacheLifetime) :
    minimum positive lifetimes
      ⦃ least => least ∈ positive :: lifetimes ∧
        ∀ lifetime ∈ positive :: lifetimes, ¬isShorter (policyOf lifetime) (policyOf least) ⦄ := by
  induction lifetimes generalizing positive with
  | nil =>
    simp only [minimum, WP.spec_ok, List.mem_singleton, forall_eq, true_and]
    cases positive <;> simp [isShorter, policyOf]
  | cons lifetime rest ih =>
    unfold minimum shorterOf
    simp only [Std.bind_assoc]
    apply WP.spec_bind (cache_policy_order lifetime positive)
    intro isLess hLess
    have hTrans : ∀ x y z : CacheLifetime, isShorter (policyOf x) (policyOf y) →
        ¬isShorter (policyOf z) (policyOf y) → isShorter (policyOf x) (policyOf z) := by
      intro x y z
      cases x <;> cases y <;> cases z <;> simp [isShorter, policyOf]
      exact fun h hNot => Int.lt_of_lt_of_le h hNot
    have hNeg : ∀ x y z : CacheLifetime, ¬isShorter (policyOf x) (policyOf y) →
        ¬isShorter (policyOf y) (policyOf z) → ¬isShorter (policyOf x) (policyOf z) := by
      intro x y z hxy hyz hxz
      exact hxy (hTrans x z y hxz hyz)
    have hAsym : ∀ x y : CacheLifetime, isShorter (policyOf x) (policyOf y) →
        ¬isShorter (policyOf y) (policyOf x) := by
      intro x y
      cases x <;> cases y <;> simp [isShorter, policyOf]
      exact fun h => Int.le_of_lt h
    cases isLess
    · have hNot : ¬isShorter (policyOf lifetime) (policyOf positive) :=
        fun h => Bool.false_ne_true (hLess.mpr h)
      simp only [Bool.false_eq_true, ↓reduceIte, bind_ok]
      apply WP.spec_mono (ih positive)
      rintro least ⟨hMem, hLeast⟩
      have hPositive := hLeast positive (List.mem_cons_self ..)
      refine ⟨?_, ?_⟩
      · rcases List.mem_cons.mp hMem with h | h
        · exact h ▸ List.mem_cons_self ..
        · exact List.mem_cons_of_mem _ (List.mem_cons_of_mem _ h)
      · intro candidate hCandidate
        rcases List.mem_cons.mp hCandidate with h | h
        · exact h ▸ hPositive
        · rcases List.mem_cons.mp h with h | h
          · exact h ▸ hNeg _ _ _ hNot hPositive
          · exact hLeast candidate (List.mem_cons_of_mem _ h)
    · have hYes : isShorter (policyOf lifetime) (policyOf positive) := hLess.mp rfl
      simp only [↓reduceIte, bind_ok]
      apply WP.spec_mono (ih lifetime)
      rintro least ⟨hMem, hLeast⟩
      have hLifetime := hLeast lifetime (List.mem_cons_self ..)
      refine ⟨List.mem_cons_of_mem _ hMem, ?_⟩
      intro candidate hCandidate
      rcases List.mem_cons.mp hCandidate with h | h
      · exact h ▸ hNeg _ _ _ (hAsym _ _ hYes) hLifetime
      · exact hLeast candidate h

end DnsCache.Proofs
