-- SPDX-License-Identifier: Apache-2.0
import ClaudeReview.Funs

open Aeneas Aeneas.Std Aeneas.Std.WP Result claude_review_domain

namespace ClaudeReview

/-- Without the API key nothing is reviewed, whatever else the gate observed. -/
theorem no_key_skips (t : Trigger) (a : Association) (p m s i r : Bool) :
    claude_review_domain.decide ⟨t, a, false, p, m, s, i, r⟩ = ok Decision.NoKey := by
  simp [claude_review_domain.decide]

/-- A pull request from another repository is never reviewed, on either trigger. -/
theorem fork_never_reviewed (t : Trigger) (a : Association) (k p m i r : Bool) :
    claude_review_domain.decide ⟨t, a, k, p, m, false, i, r⟩ ≠ ok Decision.Review := by
  cases t <;> cases a <;> cases k <;> cases p <;> cases m <;>
    simp [claude_review_domain.decide, claude_review_domain.writer]

/-- A comment starts a review exactly when a writer mentions `@claude` on a same-repository pull
request while the key is configured. Scope and earlier summaries do not matter. -/
theorem comment_review_iff (a : Association) (k p m s i r : Bool) :
    claude_review_domain.decide ⟨.Comment, a, k, p, m, s, i, r⟩ = ok Decision.Review ↔
      k = true ∧ p = true ∧ m = true ∧ s = true ∧ a ≠ Association.Other := by
  cases a <;> cases k <;> cases p <;> cases m <;> cases s <;>
    simp [claude_review_domain.decide, claude_review_domain.writer]

/-- Someone outside the repository's owners, members and collaborators never starts a review. -/
theorem outsider_never_triggers (k p m s i r : Bool) :
    claude_review_domain.decide ⟨.Comment, .Other, k, p, m, s, i, r⟩ ≠ ok Decision.Review := by
  cases k <;> cases p <;> cases m <;> simp [claude_review_domain.decide, claude_review_domain.writer]

/-- An automatic run reviews exactly a scoped, same-repository head that has no summary yet. -/
theorem automatic_review_iff (t : Trigger) (ht : t = .Opened ∨ t = .ReadyForReview) (a : Association)
    (k p m s i r : Bool) :
    claude_review_domain.decide ⟨t, a, k, p, m, s, i, r⟩ = ok Decision.Review ↔
      k = true ∧ p = true ∧ s = true ∧ i = true ∧ r = false := by
  rcases ht with rfl | rfl <;> cases k <;> cases p <;> cases s <;> cases i <;> cases r <;>
    simp [claude_review_domain.decide]

/-- Promoting a Draft whose head already carries a summary does not review it again. -/
theorem reviewed_head_skipped (t : Trigger) (ht : t = .Opened ∨ t = .ReadyForReview) (a : Association)
    (m : Bool) :
    claude_review_domain.decide ⟨t, a, true, true, m, true, true, true⟩ = ok Decision.Reviewed := by
  rcases ht with rfl | rfl <;> simp [claude_review_domain.decide]

/-! ## Rotation and fallback over the secrets `CLAUDE_API_KEY_1` to `CLAUDE_API_KEY_3` -/

deriving instance DecidableEq for KeyChoice
deriving instance DecidableEq for Shift

/-- The registered keys in their fixed order, padded with `NoKey`. -/
def regOrder (k1 k2 k3 : Bool) : KeyOrder :=
  match k1, k2, k3 with
  | true, true, true => ⟨.Key1, .Key2, .Key3⟩
  | true, true, false => ⟨.Key1, .Key2, .NoKey⟩
  | true, false, true => ⟨.Key1, .Key3, .NoKey⟩
  | true, false, false => ⟨.Key1, .NoKey, .NoKey⟩
  | false, true, true => ⟨.Key2, .Key3, .NoKey⟩
  | false, true, false => ⟨.Key2, .NoKey, .NoKey⟩
  | false, false, true => ⟨.Key3, .NoKey, .NoKey⟩
  | false, false, false => ⟨.NoKey, .NoKey, .NoKey⟩

def regCount (k1 k2 k3 : Bool) : Nat :=
  match k1, k2, k3 with
  | true, true, true => 3
  | true, true, false => 2
  | true, false, true => 2
  | true, false, false => 1
  | false, true, true => 2
  | false, true, false => 1
  | false, false, true => 1
  | false, false, false => 0

def shiftOf (r : Nat) : Shift := if r = 0 then .Zero else if r = 1 then .One else .Two

/-- The rotation for interval number `q` among `c` registered keys. -/
def shiftNat (q c : Nat) : Shift := if c = 0 then .Zero else shiftOf (q % c)

def rotateSpec (o : KeyOrder) (b : Shift) : KeyOrder :=
  match b with
  | .Zero => o
  | .One =>
    match o.third with
    | .NoKey => ⟨o.second, o.first, .NoKey⟩
    | k => ⟨o.second, k, o.first⟩
  | .Two => ⟨o.third, o.first, o.second⟩

/-- The try order at interval number `q`. -/
def orderSpec (q : Nat) (k1 k2 k3 : Bool) : KeyOrder :=
  rotateSpec (regOrder k1 k2 k3) (shiftNat q (regCount k1 k2 k3))

/-- Whether a choice names a registered key. Choosing no key is always allowed. -/
def keySet (c : KeyChoice) (k1 k2 k3 : Bool) : Bool :=
  match c with
  | .Key1 => k1
  | .Key2 => k2
  | .Key3 => k3
  | .NoKey => true

/-- The registered key after `k`, cyclically. -/
def nextReg (k1 k2 k3 : Bool) (k : KeyChoice) : KeyChoice :=
  let o := regOrder k1 k2 k3
  if k = o.first then (if o.second = .NoKey then o.first else o.second)
  else if k = o.second then (if o.third = .NoKey then o.first else o.third)
  else o.first

theorem mod3_cases (m : Nat) : m % 3 = 0 ∨ m % 3 = 1 ∨ m % 3 = 2 := by
  have h : m % 3 < 3 := Nat.mod_lt m (by decide)
  generalize m % 3 = r at h ⊢
  rcases r with _ | _ | _ | r
  · exact Or.inl rfl
  · exact Or.inr (Or.inl rfl)
  · exact Or.inr (Or.inr rfl)
  · exfalso
    first
    | simp at h
    | agrind

@[step]
theorem registered_spec (k1 k2 k3 : Bool) :
    claude_review_domain.registered k1 k2 k3 ⦃ o => o = regOrder k1 k2 k3 ⦄ := by
  cases k1 <;> cases k2 <;> cases k3 <;> simp [claude_review_domain.registered, regOrder]

@[step]
theorem registered_count_spec (k1 k2 k3 : Bool) :
    claude_review_domain.registered_count k1 k2 k3 ⦃ c => c.val = regCount k1 k2 k3 ⦄ := by
  cases k1 <;> cases k2 <;> cases k3 <;> simp [claude_review_domain.registered_count, regCount]

@[step]
theorem shift_spec (turn count : Std.U64) :
    claude_review_domain.shift turn count ⦃ s => s = shiftNat turn.val count.val ⦄ := by
  unfold claude_review_domain.shift
  step*
  all_goals first
    | (simp [shiftNat, show count.val = 0 by scalar_tac]; done)
    | (simp [shiftNat, shiftOf, show count.val ≠ 0 by scalar_tac,
        show turn.val % count.val = 0 by scalar_tac]; done)
    | (simp [shiftNat, shiftOf, show count.val ≠ 0 by scalar_tac,
        show turn.val % count.val = 1 by scalar_tac]; done)
    | (simp [shiftNat, shiftOf, show count.val ≠ 0 by scalar_tac,
        show turn.val % count.val ≠ 0 by scalar_tac, show turn.val % count.val ≠ 1 by scalar_tac]; done)

@[step]
theorem rotate_spec (o : KeyOrder) (b : Shift) :
    claude_review_domain.rotate o b ⦃ r => r = rotateSpec o b ⦄ := by
  rcases o with ⟨f, s, t⟩
  cases b <;> cases t <;> simp [claude_review_domain.rotate, rotateSpec]

theorem try_order_spec (t : Std.U64) (k1 k2 k3 : Bool) :
    claude_review_domain.try_order t k1 k2 k3 ⦃ o => o = orderSpec (t.val / 60) k1 k2 k3 ⦄ := by
  unfold claude_review_domain.try_order
  step*
  all_goals first
    | rfl
    | (simp_all [orderSpec]; done)
    | (subst_vars; simp_all [orderSpec])

/-- The rotation never takes more places than there are registered keys. -/
theorem shiftNat_cases (q : Nat) (k1 k2 k3 : Bool) :
    shiftNat q (regCount k1 k2 k3) = .Zero ∨
      (regCount k1 k2 k3 = 2 ∧ shiftNat q (regCount k1 k2 k3) = .One) ∨
      (regCount k1 k2 k3 = 3 ∧
        (shiftNat q (regCount k1 k2 k3) = .One ∨ shiftNat q (regCount k1 k2 k3) = .Two)) := by
  cases k1 <;> cases k2 <;> cases k3 <;> simp only [regCount] <;> unfold shiftNat <;> first
    | (simp [shiftOf, Nat.mod_one]; done)
    | (rcases Nat.mod_two_eq_zero_or_one q with h | h <;> simp [h, shiftOf]; done)
    | (rcases mod3_cases q with h | h | h <;> simp [h, shiftOf])

/-- (1) Only registered keys are chosen, whatever the time. -/
theorem only_registered_keys (t : Std.U64) (k1 k2 k3 : Bool) :
    claude_review_domain.try_order t k1 k2 k3 ⦃ o =>
      keySet o.first k1 k2 k3 = true ∧ keySet o.second k1 k2 k3 = true ∧
        keySet o.third k1 k2 k3 = true ⦄ := by
  apply spec_mono (try_order_spec t k1 k2 k3)
  intro o ho
  subst ho
  unfold orderSpec
  generalize shiftNat (t.val / 60) (regCount k1 k2 k3) = s
  cases s <;> cases k1 <;> cases k2 <;> cases k3 <;> first | decide | simp [rotateSpec, regOrder, keySet]

/-- (2) No key is used twice in one run: the try order names each key at most once. -/
theorem no_key_twice (t : Std.U64) (k1 k2 k3 : Bool) :
    claude_review_domain.try_order t k1 k2 k3 ⦃ o =>
      (o.first ≠ .NoKey → o.first ≠ o.second ∧ o.first ≠ o.third) ∧
        (o.second ≠ .NoKey → o.second ≠ o.third) ⦄ := by
  apply spec_mono (try_order_spec t k1 k2 k3)
  intro o ho
  subst ho
  unfold orderSpec
  generalize shiftNat (t.val / 60) (regCount k1 k2 k3) = s
  cases s <;> cases k1 <;> cases k2 <;> cases k3 <;> first | decide | simp [rotateSpec, regOrder]

/-- (3) A run makes at most three attempts: after the third, it never tries another key. -/
theorem at_most_three_attempts (o : KeyOrder) (last : Outcome) (k : KeyChoice) :
    claude_review_domain.next_step o .Three last ≠ ok (.Try k) := by
  cases last <;> simp [claude_review_domain.next_step]

/-- (4) A failure not caused by the key stops the run. -/
theorem non_key_failure_stops (o : KeyOrder) (t : Tried) (ht : t ≠ .Zero) :
    claude_review_domain.next_step o t .OtherFailure = ok .Stopped ∧
      claude_review_domain.classify false false = ok .OtherFailure := by
  cases t <;> simp_all [claude_review_domain.next_step, claude_review_domain.classify]

/-- (5a) Every registered key is in the try order, ahead of any empty place. -/
theorem every_registered_key_is_tried (t : Std.U64) (k1 k2 k3 : Bool) :
    claude_review_domain.try_order t k1 k2 k3 ⦃ o =>
      (k1 = true → o.first = .Key1 ∨ o.second = .Key1 ∨ o.third = .Key1) ∧
        (k2 = true → o.first = .Key2 ∨ o.second = .Key2 ∨ o.third = .Key2) ∧
        (k3 = true → o.first = .Key3 ∨ o.second = .Key3 ∨ o.third = .Key3) ∧
        (o.first = .NoKey → o.second = .NoKey) ∧ (o.second = .NoKey → o.third = .NoKey) ⦄ := by
  apply spec_mono (try_order_spec t k1 k2 k3)
  intro o ho
  subst ho
  unfold orderSpec
  rcases shiftNat_cases (t.val / 60) k1 k2 k3 with h | ⟨hc, h⟩ | ⟨hc, h | h⟩ <;> rw [h] <;>
    cases k1 <;> cases k2 <;> cases k3 <;> simp_all [regCount, regOrder, rotateSpec]

/-- (5b) A key failure moves to the next key in the order, so a run reaches every usable key
that the keys before it did not already serve. -/
theorem key_failure_reaches_next_key (o : KeyOrder) :
    (o.first ≠ .NoKey → ∀ last, claude_review_domain.next_step o .Zero last = ok (.Try o.first)) ∧
      (o.second ≠ .NoKey → claude_review_domain.next_step o .One .KeyFailure = ok (.Try o.second)) ∧
      (o.third ≠ .NoKey → claude_review_domain.next_step o .Two .KeyFailure = ok (.Try o.third)) := by
  rcases o with ⟨a, b, c⟩
  cases a <;> cases b <;> cases c <;>
    simp [claude_review_domain.next_step, claude_review_domain.attempt]

/-- (6) on `Nat`: the next interval starts at the next registered key. -/
theorem first_key_steps (q : Nat) (k1 k2 k3 : Bool) :
    (orderSpec (q + 1) k1 k2 k3).first = nextReg k1 k2 k3 (orderSpec q k1 k2 k3).first := by
  unfold orderSpec
  cases k1 <;> cases k2 <;> cases k3 <;> simp only [regCount] <;> unfold shiftNat <;> first
    | (simp [shiftOf, rotateSpec, nextReg, regOrder, Nat.mod_one]; done)
    | (rw [← Nat.mod_add_mod q 2 1]
       rcases Nat.mod_two_eq_zero_or_one q with h | h <;> rw [h] <;>
         simp [shiftOf, rotateSpec, nextReg, regOrder])
    | (rw [← Nat.mod_add_mod q 3 1]
       rcases mod3_cases q with h | h | h <;> rw [h] <;>
         simp [shiftOf, rotateSpec, nextReg, regOrder])

/-- (6) As time advances by one interval (60 seconds), the first key steps to the next registered
key, so every registered key leads in turn. -/
theorem first_key_rotates_with_time (t t' : Std.U64) (ht : t'.val = t.val + 60) (k1 k2 k3 : Bool)
    (o o' : KeyOrder)
    (e : claude_review_domain.try_order t k1 k2 k3 = ok o)
    (e' : claude_review_domain.try_order t' k1 k2 k3 = ok o') :
    o'.first = nextReg k1 k2 k3 o.first := by
  have s := try_order_spec t k1 k2 k3
  have s' := try_order_spec t' k1 k2 k3
  simp only [e, e', spec_ok] at s s'
  rw [ht, Nat.add_div_right _ (by decide : 0 < 60)] at s'
  subst s s'
  exact first_key_steps (t.val / 60) k1 k2 k3

end ClaudeReview
