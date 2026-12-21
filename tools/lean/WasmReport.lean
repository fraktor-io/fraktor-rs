-- SPDX-License-Identifier: Apache-2.0
import WasmReport.Funs

open Aeneas Aeneas.Std Result
namespace wasm_report_domain

theorem same_bytes_loop_spec (a b : Slice U8) (i : Usize)
    (hlen : a.length = b.length) (hi : i.val ≤ a.length)
    (hpre : ∀ k < i.val, a.val[k]? = b.val[k]?) :
    same_bytes_loop a b i ⦃ r => (r = true ↔ a.val = b.val) ⦄ := by
  unfold same_bytes_loop
  refine loop.spec_decr_nat
    (fun i : Usize => a.length - i.val)
    (fun i => i.val ≤ a.length ∧ ∀ k < i.val, a.val[k]? = b.val[k]?)
    _ _ _ ?_ ⟨hi, hpre⟩
  rintro i ⟨hi, hpre⟩
  unfold same_bytes_loop.body
  dsimp only
  split
  · rename_i hlt
    step as ⟨x, hx⟩
    step as ⟨y, hy⟩
    split
    · rename_i hne
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      intro heq
      have hxa : a.val[i.val]? = some x := by
        rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hx]
      have hyb : b.val[i.val]? = some y := by
        rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hy]
      rw [heq] at hxa
      rw [hyb] at hxa
      simp at hxa
      simp [hxa] at hne
    · rename_i heq
      step as ⟨i1, hi1⟩
      refine ⟨by scalar_tac, fun k hk => ?_, by scalar_tac⟩
      rcases Nat.lt_or_ge k i.val with hk' | hk'
      · exact hpre k hk'
      · have hki : k = i.val := by scalar_tac
        subst hki
        have hxy : x = y := UScalar.eq_of_val_eq (by simpa using heq)
        have hxa : a.val[i.val]? = some x := by
          rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hx]
        have hyb : b.val[i.val]? = some y := by
          rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hy]
        rw [hxa, hyb, hxy]
  · rename_i hge
    simp only [WP.spec_ok, true_iff]
    apply List.ext_getElem?
    intro k
    by_cases hk : k < a.length
    · exact hpre k (by scalar_tac)
    · rw [List.getElem?_eq_none (by scalar_tac), List.getElem?_eq_none (by scalar_tac)]

/-- `same_bytes` returns `true` iff both slices contain the exact same bytes. -/
theorem same_bytes_spec (a b : Slice U8) :
    same_bytes a b ⦃ r => (r = true ↔ a.val = b.val) ⦄ := by
  unfold same_bytes
  dsimp only
  split
  · rename_i hne
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    intro heq
    have hl : a.length = b.length := by simp [heq]
    scalar_tac
  · rename_i heq
    exact same_bytes_loop_spec a b 0#usize (by scalar_tac) (by simp) (by intro k hk; simp at hk)

theorem same_generations_loop_spec (a b : Slice GenerationCounts) (i : Usize)
    (hlen : a.length = b.length) (hi : i.val ≤ a.length)
    (hpre : ∀ k < i.val, a.val[k]? = b.val[k]?) :
    same_generations_loop a b i ⦃ r => (r = true ↔ a.val = b.val) ⦄ := by
  unfold same_generations_loop
  refine loop.spec_decr_nat
    (fun i : Usize => a.length - i.val)
    (fun i => i.val ≤ a.length ∧ ∀ k < i.val, a.val[k]? = b.val[k]?)
    _ _ _ ?_ ⟨hi, hpre⟩
  rintro i ⟨hi, hpre⟩
  unfold same_generations_loop.body
  dsimp only
  split
  · rename_i hlt
    step as ⟨gc, hgc⟩
    step as ⟨gc1, hgc1⟩
    split
    · rename_i hne
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      intro heq
      have hxa : a.val[i.val]? = some gc := by
        rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hgc]
      have hyb : b.val[i.val]? = some gc1 := by
        rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hgc1]
      rw [heq] at hxa
      rw [hyb] at hxa
      simp at hxa
      simp [hxa] at hne
    · rename_i heq_gen
      split
      · rename_i hne
        simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
        intro heq
        have hxa : a.val[i.val]? = some gc := by
          rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hgc]
        have hyb : b.val[i.val]? = some gc1 := by
          rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hgc1]
        rw [heq] at hxa
        rw [hyb] at hxa
        simp at hxa
        simp [hxa] at hne
      · rename_i heq_pongs
        split
        · rename_i hne
          simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
          intro heq
          have hxa : a.val[i.val]? = some gc := by
            rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hgc]
          have hyb : b.val[i.val]? = some gc1 := by
            rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hgc1]
          rw [heq] at hxa
          rw [hyb] at hxa
          simp at hxa
          simp [hxa] at hne
        · rename_i heq_ticks
          step as ⟨i1, hi1⟩
          refine ⟨by scalar_tac, fun k hk => ?_, by scalar_tac⟩
          rcases Nat.lt_or_ge k i.val with hk' | hk'
          · exact hpre k hk'
          · have hki : k = i.val := by scalar_tac
            subst hki
            have h1 : gc.generation = gc1.generation := UScalar.eq_of_val_eq (by simpa using heq_gen)
            have h2 : gc.pongs = gc1.pongs := UScalar.eq_of_val_eq (by simpa using heq_pongs)
            have h3 : gc.ticks = gc1.ticks := UScalar.eq_of_val_eq (by simpa using heq_ticks)
            have heq_gc : gc = gc1 := by cases gc; cases gc1; simp_all
            have hxa : a.val[i.val]? = some gc := by
              rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hgc]
            have hyb : b.val[i.val]? = some gc1 := by
              rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hgc1]
            rw [hxa, hyb, heq_gc]
  · rename_i hge
    simp only [WP.spec_ok, true_iff]
    apply List.ext_getElem?
    intro k
    by_cases hk : k < a.length
    · exact hpre k (by scalar_tac)
    · rw [List.getElem?_eq_none (by scalar_tac), List.getElem?_eq_none (by scalar_tac)]

/-- `same_generations` returns `true` iff both slices have identical per-generation counts. -/
theorem same_generations_spec (a b : Slice GenerationCounts) :
    same_generations a b ⦃ r => (r = true ↔ a.val = b.val) ⦄ := by
  unfold same_generations
  dsimp only
  split
  · rename_i hne
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    intro heq
    have hl : a.length = b.length := by simp [heq]
    scalar_tac
  · rename_i heq
    exact same_generations_loop_spec a b 0#usize (by scalar_tac) (by simp) (by intro k hk; simp at hk)

/-- `check_reports` returns `Verdict.Pass` iff both reports succeeded, share the same non-empty
    artifact SHA-256, leave zero open timers and zero pending pumps, and agree on non-empty
    per-generation pong and tick counts. -/
theorem check_reports_spec (node browser : RuntimeReport) :
    check_reports node browser ⦃ v =>
      (v = Verdict.Pass ↔
        node.ok = true ∧
        browser.ok = true ∧
        node.artifact_sha256.length ≠ 0 ∧
        node.artifact_sha256.val = browser.artifact_sha256.val ∧
        node.open_timers = 0#u64 ∧
        browser.open_timers = 0#u64 ∧
        node.pending_pumps = 0#u64 ∧
        browser.pending_pumps = 0#u64 ∧
        node.generations.length ≠ 0 ∧
        node.generations.val = browser.generations.val) ⦄ := by
  unfold check_reports
  by_cases hnode_ok : node.ok = true
  · rw [ite_cond_eq_true _ _ (eq_true hnode_ok)]
    by_cases hbrowser_ok : browser.ok = true
    · rw [ite_cond_eq_true _ _ (eq_true hbrowser_ok)]
      step as ⟨b, hb⟩
      by_cases hempty_node : b = true
      · rw [ite_cond_eq_true _ _ (eq_true hempty_node)]
        simp only [WP.spec_ok, reduceCtorEq, false_iff]
        intro h
        have hlen : node.artifact_sha256.length = 0 := by simpa [hempty_node] using hb
        exact h.2.2.1 hlen
      · rw [ite_cond_eq_false _ _ (eq_false hempty_node)]
        have hne_node : node.artifact_sha256.length ≠ 0 := by simpa [hempty_node] using hb
        step as ⟨b1, hb1⟩
        by_cases hempty_browser : b1 = true
        · rw [ite_cond_eq_true _ _ (eq_true hempty_browser)]
          simp only [WP.spec_ok, reduceCtorEq, false_iff]
          intro h
          have hlen : browser.artifact_sha256.length = 0 := by simpa [hempty_browser] using hb1
          have hsame_len : node.artifact_sha256.length = browser.artifact_sha256.length := by
            simp [h.2.2.2.1]
          exact hne_node (hsame_len.trans hlen)
        · rw [ite_cond_eq_false _ _ (eq_false hempty_browser)]
          step with same_bytes_spec as ⟨b2, hb2⟩
          by_cases hsame_digest : b2 = true
          · rw [ite_cond_eq_true _ _ (eq_true hsame_digest)]
            have hdigest_eq : node.artifact_sha256.val = browser.artifact_sha256.val := by
              simpa [alloc.vec.Vec.deref] using hb2.mp hsame_digest
            by_cases hnode_timers : (node.open_timers != 0#u64) = true
            · rw [ite_cond_eq_true _ _ (eq_true hnode_timers)]
              simp only [WP.spec_ok, reduceCtorEq, false_iff]
              intro h
              simp [h.2.2.2.2.1] at hnode_timers
            · rw [ite_cond_eq_false _ _ (eq_false hnode_timers)]
              have hnt : node.open_timers = 0#u64 := UScalar.eq_of_val_eq (by simpa using hnode_timers)
              by_cases hbrowser_timers : (browser.open_timers != 0#u64) = true
              · rw [ite_cond_eq_true _ _ (eq_true hbrowser_timers)]
                simp only [WP.spec_ok, reduceCtorEq, false_iff]
                intro h
                simp [h.2.2.2.2.2.1] at hbrowser_timers
              · rw [ite_cond_eq_false _ _ (eq_false hbrowser_timers)]
                have hbt : browser.open_timers = 0#u64 := UScalar.eq_of_val_eq (by simpa using hbrowser_timers)
                by_cases hnode_pumps : (node.pending_pumps != 0#u64) = true
                · rw [ite_cond_eq_true _ _ (eq_true hnode_pumps)]
                  simp only [WP.spec_ok, reduceCtorEq, false_iff]
                  intro h
                  simp [h.2.2.2.2.2.2.1] at hnode_pumps
                · rw [ite_cond_eq_false _ _ (eq_false hnode_pumps)]
                  have hnp : node.pending_pumps = 0#u64 := UScalar.eq_of_val_eq (by simpa using hnode_pumps)
                  by_cases hbrowser_pumps : (browser.pending_pumps != 0#u64) = true
                  · rw [ite_cond_eq_true _ _ (eq_true hbrowser_pumps)]
                    simp only [WP.spec_ok, reduceCtorEq, false_iff]
                    intro h
                    simp [h.2.2.2.2.2.2.2.1] at hbrowser_pumps
                  · rw [ite_cond_eq_false _ _ (eq_false hbrowser_pumps)]
                    have hbp : browser.pending_pumps = 0#u64 := UScalar.eq_of_val_eq (by simpa using hbrowser_pumps)
                    step as ⟨b3, hb3⟩
                    by_cases hempty_gens_node : b3 = true
                    · rw [ite_cond_eq_true _ _ (eq_true hempty_gens_node)]
                      simp only [WP.spec_ok, reduceCtorEq, false_iff]
                      intro h
                      have hlen : node.generations.length = 0 := by simpa [hempty_gens_node] using hb3
                      exact h.2.2.2.2.2.2.2.2.1 hlen
                    · rw [ite_cond_eq_false _ _ (eq_false hempty_gens_node)]
                      have hne_gens : node.generations.length ≠ 0 := by simpa [hempty_gens_node] using hb3
                      step as ⟨b4, hb4⟩
                      by_cases hempty_gens_browser : b4 = true
                      · rw [ite_cond_eq_true _ _ (eq_true hempty_gens_browser)]
                        simp only [WP.spec_ok, reduceCtorEq, false_iff]
                        intro h
                        have hlen : browser.generations.length = 0 := by simpa [hempty_gens_browser] using hb4
                        have hsame_len : node.generations.length = browser.generations.length := by
                          simp [h.2.2.2.2.2.2.2.2.2]
                        exact hne_gens (hsame_len.trans hlen)
                      · rw [ite_cond_eq_false _ _ (eq_false hempty_gens_browser)]
                        step with same_generations_spec as ⟨b5, hb5⟩
                        by_cases hsame_gens : b5 = true
                        · rw [ite_cond_eq_true _ _ (eq_true hsame_gens)]
                          simp only [WP.spec_ok, true_iff]
                          have hgens_eq : node.generations.val = browser.generations.val := by
                            simpa [alloc.vec.Vec.deref] using hb5.mp hsame_gens
                          exact ⟨hnode_ok, hbrowser_ok, hne_node, hdigest_eq, hnt, hbt, hnp, hbp, hne_gens, hgens_eq⟩
                        · rw [ite_cond_eq_false _ _ (eq_false hsame_gens)]
                          simp only [WP.spec_ok, reduceCtorEq, false_iff]
                          intro h
                          have htrue : b5 = true := hb5.mpr (by simpa [alloc.vec.Vec.deref] using h.2.2.2.2.2.2.2.2.2)
                          exact hsame_gens htrue
          · rw [ite_cond_eq_false _ _ (eq_false hsame_digest)]
            simp only [WP.spec_ok, reduceCtorEq, false_iff]
            intro h
            have htrue : b2 = true := hb2.mpr (by simpa [alloc.vec.Vec.deref] using h.2.2.2.1)
            exact hsame_digest htrue
    · rw [ite_cond_eq_false _ _ (eq_false hbrowser_ok)]
      simp only [WP.spec_ok, reduceCtorEq, false_iff]
      intro h
      exact hbrowser_ok h.2.1
  · rw [ite_cond_eq_false _ _ (eq_false hnode_ok)]
    simp only [WP.spec_ok, reduceCtorEq, false_iff]
    intro h
    exact hnode_ok h.1

end wasm_report_domain
