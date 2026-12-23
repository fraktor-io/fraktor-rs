-- SPDX-License-Identifier: Apache-2.0
import CheckRunner.Funs

namespace CheckRunner
open Aeneas Aeneas.Std Result check_domain
open check_domain.presence check_domain.status check_domain.event_kind

theorem inventory_parity {ι : Type} (cargo nextest : ι → Presence)
    (h : ∀ i, check_domain.inventory_parity (cargo i) (nextest i) = ok .Equal) :
    (∀ i, cargo i = .Selected ↔ nextest i = .Selected) ∧
    (∀ i, cargo i = .Ignored ↔ nextest i = .Ignored) := by
  have same : cargo = nextest := by
    funext i
    specialize h i
    generalize cargo i = x at h ⊢
    generalize nextest i = y at h ⊢
    cases x <;> cases y <;> simp [check_domain.inventory_parity] at h ⊢
  subst nextest
  exact ⟨fun _ => Iff.rfl, fun _ => Iff.rfl⟩

theorem cache_write_allowed (e : EventKind) (main : Bool)
    (h : evidence.cache_write_allowed e main = ok true) :
    (e = .Push ∨ e = .Schedule) ∧ main = true := by
  cases e <;> cases main <;> simp [evidence.cache_write_allowed] at h ⊢

theorem cache_ref (event : EventKind) (refName : String)
    (h : evidence.cache_write_allowed event (decide (refName = "refs/heads/main")) = ok true) :
    (event = .Push ∨ event = .Schedule) ∧ refName = "refs/heads/main" := by
  obtain ⟨onMain, main⟩ := cache_write_allowed _ _ h
  exact ⟨onMain, of_decide_eq_true main⟩

theorem passes (t l : Status) (h : evidence.evidence_verdict t l = ok .Accept) :
    t = .Pass ∧ l = .Pass := by
  cases t <;> cases l <;> simp [evidence.evidence_verdict] at h ⊢

theorem bound (a b : evidence.Run) (s : Status)
    (h : evidence.bind a b s = ok .Pass) : a = b ∧ s = .Pass := by
  rcases a with ⟨e, n, ⟨hi, lo⟩, id⟩
  rcases b with ⟨f, m, ⟨hi', lo'⟩, other⟩
  by_cases hid : id = other
  case neg => simp [evidence.bind, bne_iff_ne, hid] at h
  subst other
  by_cases hh : hi = hi'
  case neg => simp [evidence.bind, bne_iff_ne, UScalar.neq_to_neq_val.mp hh] at h
  subst hi'
  by_cases hl : lo = lo'
  case neg => simp [evidence.bind, bne_iff_ne, UScalar.neq_to_neq_val.mp hl] at h
  subst lo'
  by_cases hn : n = m
  case neg => simp [evidence.bind, bne_iff_ne, hn] at h
  subst m
  cases e <;> cases f <;> simp [evidence.bind] at h ⊢ <;> exact h

theorem evidence_verdict (expected t l : evidence.Run) (ts ls bt bl : Status)
    (ht : evidence.bind expected t ts = ok bt) (hl : evidence.bind expected l ls = ok bl)
    (h : evidence.evidence_verdict bt bl = ok .Accept) :
    expected = t ∧ ts = .Pass ∧ expected = l ∧ ls = .Pass := by
  obtain ⟨rfl, rfl⟩ := passes bt bl h
  exact ⟨(bound _ _ _ ht).1, (bound _ _ _ ht).2, bound _ _ _ hl⟩

theorem cancel_final (event : notification.Notification) :
    evidence.advance .Cancelled event = ok .Cancelled := by rfl

theorem one_lane (step : obligation.Obligation) :
    (plan.CheckPlan.lane step = ok .Tests ∨ plan.CheckPlan.lane step = ok .Lints ∨ plan.CheckPlan.lane step = ok .Tools) ∧
      ¬ (plan.CheckPlan.lane step = ok .Tests ∧ plan.CheckPlan.lane step = ok .Lints) ∧
      ¬ (plan.CheckPlan.lane step = ok .Tests ∧ plan.CheckPlan.lane step = ok .Tools) ∧
      ¬ (plan.CheckPlan.lane step = ok .Lints ∧ plan.CheckPlan.lane step = ok .Tools) := by
  cases step <;> simp [plan.CheckPlan.lane]

theorem unknown_asset : release.release .Unsupported = ok none := by rfl

theorem pinned_assets :
    release.release .LinuxX64 = ok (some ⟨toStr "x86_64-unknown-linux-gnu",
      toStr "4168dffaa1d41dd9490c7027e4f59fe654d0a139cebcc96bf418d42c7c4b0e31"⟩) ∧
    release.release .LinuxArm64 = ok (some ⟨toStr "aarch64-unknown-linux-gnu",
      toStr "991bd6d0abb41769429936b95e3ae3f925e61a6098cc205d73aca3b1bffabe80"⟩) ∧
    release.release .Darwin = ok (some ⟨toStr "universal-apple-darwin",
      toStr "0418664e66de28e13d9e2cf8c3e0db947b2f59c6d5133c593538aef4e23f4ca8"⟩) :=
  ⟨rfl, rfl, rfl⟩

theorem valid_control_iff (listed found negative sameSpec : Bool) :
    replay_control.classify listed found negative sameSpec = ok .Valid ↔
      listed = true ∧ found = true ∧ negative = true ∧ sameSpec = true := by
  cases listed <;> cases found <;> cases negative <;> cases sameSpec <;> simp [replay_control.classify]

theorem missing_control_iff (listed found negative sameSpec : Bool) :
    replay_control.classify listed found negative sameSpec = ok .Missing ↔ listed = false := by
  cases listed <;> cases found <;> cases negative <;> cases sameSpec <;> simp [replay_control.classify]

end CheckRunner
