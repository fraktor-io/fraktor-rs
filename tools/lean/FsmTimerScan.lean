-- SPDX-License-Identifier: Apache-2.0
import FsmTimerScan.Funs

open Aeneas Aeneas.Std Result
open fsm_timer_scan_domain

namespace FsmTimerScan

/-! ## Expectations and counter differences -/

/-- Removing a timer reads no row of the timer table in any measured test. -/
theorem removal_reads_no_rows (t : MeasuredTest) : expected_rows t .RemoveFsmTimer = ok 0#u64 := by
  cases t <;> rfl

/-- A counter difference exists exactly when the cancelling run counted at least as often as its
setup-only run, and it is then the difference of the two readings. -/
theorem extra_spec (s c : Std.U64) :
    (extra s c = ok none ↔ c.val < s.val) ∧
      ∀ e, extra s c = ok (some e) → s.val ≤ c.val ∧ e.count.val = c.val - s.val := by
  have h := U64.checked_sub_bv_spec c s
  unfold extra lift
  cases hc : U64.checked_sub c s with
  | none =>
    simp only [hc] at h
    refine ⟨⟨fun _ => h, fun _ => ?_⟩, fun e he => ?_⟩
    · simp
    · simp at he
  | some z =>
    simp only [hc] at h
    obtain ⟨hle, hval, -⟩ := h
    refine ⟨⟨fun he => ?_, fun hlt => absurd hle (Nat.not_le.mpr hlt)⟩, fun e he => ?_⟩
    · simp at he
    · simp at he
      subst he
      exact ⟨hle, hval⟩

/-! ## One sample: the method runs once and reads the expected rows -/

/-- An iterator that ran with no callback body after it to count the rows it read. -/
def blind : Site → Prop
  | .Lookup _ => False
  | .Iteration _ e none => ¬ e.count = 0#u64
  | .Iteration _ _ (some _) => False

theorem scan_total (acc : Rows) (s : Site) : ∃ x, scan acc s = ok x := by
  unfold scan lift
  repeat' split
  all_goals simp

/-- One site keeps the rows counted exactly when they were counted and the site is not blind. -/
theorem scan_counted (acc : Rows) (s : Site) (x : Rows) (h : scan acc s = ok x) :
    (∃ n, x = .Counted n) ↔ (∃ n, acc = .Counted n) ∧ ¬ blind s := by
  cases acc with
  | Unmeasured l =>
    simp [scan] at h
    subst h
    simp
  | Counted n =>
    cases s with
    | Lookup e =>
      simp [scan, lift] at h
      subst h
      simp [blind]
    | Iteration l e b =>
      cases b with
      | some _ =>
        simp [scan, lift] at h
        subst h
        simp [blind]
      | none =>
        by_cases hz : e.count = 0#u64
        · simp [scan, hz] at h
          subst h
          simp [blind, hz]
        · simp [scan, hz] at h
          subst h
          simp [blind, hz]

/-- `scan` folded over the sites of a method in source order, as the command folds it. -/
def fold_scan : Rows → List Site → Result Rows
  | acc, [] => ok acc
  | acc, s :: ss => do
    let next_acc ← scan acc s
    fold_scan next_acc ss

theorem fold_counted (ss : List Site) :
    ∀ (acc r : Rows), fold_scan acc ss = ok r →
      ((∃ n, r = .Counted n) ↔ (∃ n, acc = .Counted n) ∧ ∀ s ∈ ss, ¬ blind s) := by
  induction ss with
  | nil =>
    intro acc r h
    simp [fold_scan] at h
    subst h
    simp
  | cons s ss ih =>
    intro acc r h
    obtain ⟨x, hx⟩ := scan_total acc s
    simp only [fold_scan, hx, bind_ok] at h
    rw [ih x r h, scan_counted acc s x hx]
    simp

theorem entered_none_iff (m : Method) (e : Extra) : entered m e = ok none ↔ e.count = 1#u64 := by
  unfold entered
  split <;> simp_all

/-- A failed entry check names the method and how often it ran. -/
theorem entered_names_method (m : Method) (e : Extra) (f : Finding) (h : entered m e = ok (some f)) :
    f = .Entered m e.count ∧ ¬ e.count = 1#u64 := by
  unfold entered at h
  split at h <;> simp_all

theorem expected_rows_total (t : MeasuredTest) (m : Method) : ∃ n, expected_rows t m = ok n := by
  cases t <;> cases m <;> exact ⟨_, rfl⟩

theorem scanned_none_iff (t : MeasuredTest) (m : Method) (r : Rows) :
    scanned t m r = ok none ↔ ∃ n, expected_rows t m = ok n ∧ r = .Counted n := by
  obtain ⟨n, hn⟩ := expected_rows_total t m
  cases r with
  | Unmeasured l => simp [scanned]
  | Counted rows =>
    simp only [scanned, hn, bind_ok]
    split <;> simp_all

/-- A failed row check names the method, with the iterator it could not count or the rows it read
against the rows it may read. -/
theorem scanned_names_method (t : MeasuredTest) (m : Method) (r : Rows) (f : Finding)
    (h : scanned t m r = ok (some f)) :
    (∃ l, r = .Unmeasured l ∧ f = .Unmeasured m l) ∨
      (∃ rows n, r = .Counted rows ∧ expected_rows t m = ok n ∧ ¬ rows = n ∧ f = .Scanned m rows n) := by
  obtain ⟨n, hn⟩ := expected_rows_total t m
  cases r with
  | Unmeasured l =>
    simp [scanned] at h
    subst h
    exact Or.inl ⟨l, rfl, rfl⟩
  | Counted rows =>
    simp only [scanned, hn, bind_ok] at h
    split at h
    · simp at h
    · simp at h
      subst h
      exact Or.inr ⟨rows, n, rfl, hn, by assumption, rfl⟩

/-- A sample of a method passes exactly when the method ran once and the rows it read were counted
and equal the rows the test allows it. -/
theorem sample_passes_iff (t : MeasuredTest) (m : Method) (e : Extra) (r : Rows) :
    (entered m e = ok none ∧ scanned t m r = ok none) ↔
      e.count = 1#u64 ∧ ∃ n, expected_rows t m = ok n ∧ r = .Counted n := by
  rw [entered_none_iff, scanned_none_iff]

/-- An iterator that ran with no callback body fails the sample, whatever the other sites read. -/
theorem blind_iteration_fails (t : MeasuredTest) (m : Method) (ss : List Site) (r : Rows)
    (h : fold_scan (.Counted 0#u64) ss = ok r) (hb : ∃ s ∈ ss, blind s) : scanned t m r ≠ ok none := by
  intro hp
  obtain ⟨n, -, rfl⟩ := (scanned_none_iff t m r).1 hp
  obtain ⟨s, hs, hbs⟩ := hb
  exact (((fold_counted ss _ _ h).1 ⟨n, rfl⟩).2 s hs) hbs

/-! ## A pair of samples: no counter grows with the unrelated timers -/

theorem gap_total (lo hi : Extra) : ∃ g, gap lo hi = ok g := by
  unfold gap
  split <;> simp

theorem compare_total (acc : Growth) (l : Std.U32) (lo hi : Extra) :
    ∃ x, fsm_timer_scan_domain.compare acc l lo hi = ok x := by
  unfold fsm_timer_scan_domain.compare
  split
  · simp
  · cases acc with
    | Steady => simp
    | Grew _ wl wh =>
      obtain ⟨g1, h1⟩ := gap_total lo hi
      obtain ⟨g2, h2⟩ := gap_total wl wh
      simp only [h1, h2, bind_ok]
      split <;> simp

theorem compare_steady (acc : Growth) (l : Std.U32) (lo hi : Extra) (x : Growth)
    (h : fsm_timer_scan_domain.compare acc l lo hi = ok x) :
    x = .Steady ↔ acc = .Steady ∧ lo.count = hi.count := by
  unfold fsm_timer_scan_domain.compare at h
  split at h
  · simp at h
    subst h
    simp_all
  · cases acc with
    | Steady =>
      simp at h
      subst h
      simp_all
    | Grew l' wl wh =>
      obtain ⟨g1, h1⟩ := gap_total lo hi
      obtain ⟨g2, h2⟩ := gap_total wl wh
      simp only [h1, h2, bind_ok] at h
      split at h <;> (simp at h; subst h; simp)

/-- The counter `compare` keeps is the one it had or the one it was given, and it keeps the given
one only when that counter changed. -/
theorem compare_grew (acc : Growth) (l : Std.U32) (lo hi : Extra) (x : Growth)
    (h : fsm_timer_scan_domain.compare acc l lo hi = ok x) (l' : Std.U32) (lo' hi' : Extra)
    (hx : x = .Grew l' lo' hi') :
    acc = .Grew l' lo' hi' ∨ (l' = l ∧ lo' = lo ∧ hi' = hi ∧ ¬ lo.count = hi.count) := by
  subst hx
  unfold fsm_timer_scan_domain.compare at h
  split at h
  · simp at h
    exact Or.inl h
  · cases acc with
    | Steady =>
      simp at h
      obtain ⟨rfl, rfl, rfl⟩ := h
      exact Or.inr ⟨rfl, rfl, rfl, by assumption⟩
    | Grew l0 wl wh =>
      obtain ⟨g1, h1⟩ := gap_total lo hi
      obtain ⟨g2, h2⟩ := gap_total wl wh
      simp only [h1, h2, bind_ok] at h
      split at h
      · simp at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        exact Or.inr ⟨rfl, rfl, rfl, by assumption⟩
      · simp at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        exact Or.inl rfl

/-- `compare` folded over the counters of a method in source order, as the command folds it. Each
entry is a line and the executions with 1,000 and with 2,000 unrelated timers. -/
def fold_compare : Growth → List (Std.U32 × Extra × Extra) → Result Growth
  | acc, [] => ok acc
  | acc, (l, lo, hi) :: ps => do
    let next_acc ← fsm_timer_scan_domain.compare acc l lo hi
    fold_compare next_acc ps

theorem fold_steady (ps : List (Std.U32 × Extra × Extra)) :
    ∀ (acc r : Growth), fold_compare acc ps = ok r →
      (r = .Steady ↔ acc = .Steady ∧ ∀ p ∈ ps, p.2.1.count = p.2.2.count) := by
  induction ps with
  | nil =>
    intro acc r h
    simp [fold_compare] at h
    subst h
    simp
  | cons p ps ih =>
    intro acc r h
    obtain ⟨l, lo, hi⟩ := p
    obtain ⟨x, hx⟩ := compare_total acc l lo hi
    simp only [fold_compare, hx, bind_ok] at h
    rw [ih x r h, compare_steady acc l lo hi x hx]
    simp

theorem fold_grew (ps : List (Std.U32 × Extra × Extra)) :
    ∀ (acc r : Growth), fold_compare acc ps = ok r → ∀ l lo hi, r = .Grew l lo hi →
      acc = .Grew l lo hi ∨ ((l, lo, hi) ∈ ps ∧ ¬ lo.count = hi.count) := by
  induction ps with
  | nil =>
    intro acc r h l lo hi hr
    simp [fold_compare] at h
    subst h
    exact Or.inl hr
  | cons p ps ih =>
    intro acc r h l lo hi hr
    obtain ⟨pl, plo, phi⟩ := p
    obtain ⟨x, hx⟩ := compare_total acc pl plo phi
    simp only [fold_compare, hx, bind_ok] at h
    rcases ih x r h l lo hi hr with hx' | ⟨hm, hne⟩
    · rcases compare_grew acc pl plo phi x hx l lo hi hx' with ha | ⟨rfl, rfl, rfl, hne⟩
      · exact Or.inl ha
      · exact Or.inr ⟨by simp, hne⟩
    · exact Or.inr ⟨List.mem_cons_of_mem _ hm, hne⟩

theorem grown_none_iff (m : Method) (g : Growth) : grown m g = ok none ↔ g = .Steady := by
  cases g <;> simp [grown]

/-- The growth check of a method passes exactly when every counter of the method executed as often
with 2,000 unrelated timers as with 1,000. -/
theorem growth_passes_iff (m : Method) (ps : List (Std.U32 × Extra × Extra)) (r : Growth)
    (h : fold_compare .Steady ps = ok r) : grown m r = ok none ↔ ∀ p ∈ ps, p.2.1.count = p.2.2.count := by
  rw [grown_none_iff, fold_steady ps .Steady r h]
  simp

/-- A counter of `m` that changed between the two runs is always reported, as a finding that names
`m` and a counter of `m` that changed. -/
theorem changed_counter_reported (m : Method) (ps : List (Std.U32 × Extra × Extra)) (r : Growth)
    (h : fold_compare .Steady ps = ok r) (hc : ∃ p ∈ ps, ¬ p.2.1.count = p.2.2.count) :
    ∃ l lo hi, (l, lo, hi) ∈ ps ∧ ¬ lo.count = hi.count ∧
      grown m r = ok (some (.Grew m l lo.count hi.count)) := by
  have hs := fold_steady ps .Steady r h
  cases r with
  | Steady =>
    obtain ⟨p, hp, hne⟩ := hc
    exact absurd ((hs.1 rfl).2 p hp) hne
  | Grew l lo hi =>
    rcases fold_grew ps .Steady (.Grew l lo hi) h l lo hi rfl with h0 | ⟨hm, hne⟩
    · cases h0
    · exact ⟨l, lo, hi, hm, hne, rfl⟩

end FsmTimerScan
