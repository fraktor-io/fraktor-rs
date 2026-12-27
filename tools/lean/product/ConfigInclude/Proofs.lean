-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.WordPort

/-! Formal proofs for `fraktor-config-domain::include` (#3101): for every input, `UrlRule::judge` ends without a
panic and gives the verdict of `UrlSpec.judge`. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open include.authority_rule include.byte_scan include.char_scan include.url_rule include.url_verdict

/-- What a verdict of the Rust code says about `input`. -/
def meaning (input : Slice Std.U8) : UrlVerdict → UrlSpec.Verdict
  | .Refused => .refused
  | .Accepted => .accepted
  | .AcceptedIfIpv6 first last => .acceptedIfIpv6 (part input first.val last.val)

/-- The indexes of an address lie in `input`. -/
def InBounds (input : Slice Std.U8) (verdict : UrlVerdict) : Prop :=
  ∀ first last, verdict = .AcceptedIfIpv6 first last →
    first.val ≤ last.val ∧ last.val ≤ input.val.length

private theorem refused_in_bounds (input : Slice Std.U8) : InBounds input .Refused := by simp [InBounds]
private theorem accepted_in_bounds (input : Slice Std.U8) : InBounds input .Accepted := by simp [InBounds]

@[step]
private theorem judge_bracketed_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    AuthorityRule.judge_bracketed input first last ⦃ v => InBounds input v ∧
      meaning input v = UrlSpec.hostAndPort (91 :: part input first.val last.val) ⦄ := by
  unfold AuthorityRule.judge_bracketed UrlSpec.hostAndPort
  simp only [List.head?_cons, ↓reduceIte, List.tail_cons]
  step as ⟨close, h1, h2, h3, _⟩
  rw [h3]
  split
  · rename_i heq
    simp only [WP.spec_ok]
    refine ⟨refused_in_bounds input, ?_⟩
    simp [heq, meaning]
  · rw [ite_eq_left (by scalar_tac)]
    simp only
    step as ⟨after, h4⟩
    rw [← h4]
    split
    · rename_i heq
      step as ⟨zone, h5, h6, _, h7⟩
      refine ⟨by rintro a b ⟨⟩; scalar_tac, ?_⟩
      simp [heq, part_self, meaning, ← h7]
    · have hc := part_cons input after.val last.val (by scalar_tac) hl
      step with byte_spec as ⟨i, hi⟩
      rw [← hi] at hc
      rw [hc]
      split
      · rename_i h58
        have hv : i.val = 58 := by simp [h58]
        step as ⟨i1, h8⟩
        step as ⟨b, hb⟩
        rw [h8] at hb
        split
        · rename_i ht
          step as ⟨zone, h5, h6, _, h7⟩
          refine ⟨by rintro a b ⟨⟩; scalar_tac, ?_⟩
          rw [ite_eq_left (Or.inr ⟨_, by rw [hv], hb.mp ht⟩), h7, meaning]
        · rename_i hf
          simp only [WP.spec_ok]
          refine ⟨refused_in_bounds input, ?_⟩
          rw [ite_eq_right, meaning]
          rintro (hn | ⟨port, hp, hport⟩)
          · simp at hn
          · simp only [List.cons.injEq] at hp
            exact hf (hb.mpr (hp.2 ▸ hport))
      · rename_i h58
        have hv : i.val ≠ 58 := by scalar_tac
        simp only [WP.spec_ok]
        refine ⟨refused_in_bounds input, ?_⟩
        rw [ite_eq_right, meaning]
        rintro (hn | ⟨port, hp, -⟩)
        · simp at hn
        · simp only [List.cons.injEq] at hp
          exact hv hp.1

/-- The part of `AuthorityRule::judge_host` for a host without brackets. -/
private theorem plain_host_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length)
    (hh : (part input first.val last.val).head? ≠ some 91) :
    (do
      let colon ← ByteScan.find input first last 58#u8
      let s ← lift (Array.to_slice CharScan.DELIMITERS)
      let b ← CharScan.has_char_in input first colon s
      if b then ok UrlVerdict.Refused
      else
        if colon = last then ok UrlVerdict.Accepted
        else
          let i5 ← colon + 1#usize
          let b1 ← AuthorityRule.is_port input i5 last
          if b1 then ok UrlVerdict.Accepted else ok UrlVerdict.Refused) ⦃ v => InBounds input v ∧
      meaning input v = UrlSpec.hostAndPort (part input first.val last.val) ⦄ := by
  unfold UrlSpec.hostAndPort
  rw [ite_eq_right hh]
  step as ⟨colon, h1, h2, h3, _⟩
  rw [h3]
  step as ⟨s, hs⟩
  step as ⟨b, hb⟩
  rw [hs] at hb
  simp only [delimiters_table] at hb
  split
  · rename_i ht
    simp only [WP.spec_ok]
    refine ⟨refused_in_bounds input, ?_⟩
    split
    · rename_i hnone
      have heq : colon.val = last.val := by
        by_contra hne
        rw [ite_eq_left (by scalar_tac)] at hnone
        simp at hnone
      rw [heq] at hb
      rw [ite_eq_left (hb.mp ht), meaning]
    · rename_i host port hsome
      split at hsome
      · obtain ⟨rfl, rfl⟩ := Prod.mk.inj (Option.some.inj hsome)
        rw [ite_eq_left (hb.mp ht), meaning]
      · simp at hsome
  rename_i hf
  have hno := fun hp => hf (hb.mpr hp)
  split
  · rename_i heq
    simp only [WP.spec_ok]
    refine ⟨accepted_in_bounds input, ?_⟩
    rw [heq] at hno
    rw [ite_eq_right (by scalar_tac)]
    simp only
    rw [ite_eq_right hno, meaning]
  · rw [ite_eq_left (by scalar_tac)]
    simp only
    rw [ite_eq_right hno]
    step as ⟨i, h4⟩
    step as ⟨b, hb⟩
    rw [h4] at hb
    split
    · rename_i ht
      simp only [WP.spec_ok]
      exact ⟨accepted_in_bounds input, by rw [ite_eq_left (hb.mp ht), meaning]⟩
    · rename_i hf
      simp only [WP.spec_ok]
      exact ⟨refused_in_bounds input, by rw [ite_eq_right (fun hp => hf (hb.mpr hp)), meaning]⟩

@[step]
private theorem judge_host_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    AuthorityRule.judge_host input first last ⦃ v => InBounds input v ∧
      meaning input v = UrlSpec.hostAndPort (part input first.val last.val) ⦄ := by
  unfold AuthorityRule.judge_host
  split
  · have hh := part_cons input first.val last.val (by scalar_tac) hl
    step with byte_spec as ⟨i, hi⟩
    rw [← hi] at hh
    split
    · rename_i h91
      have hv : i.val = 91 := by simp [h91]
      step as ⟨i1, h1⟩
      step as ⟨v, h2, h3⟩
      exact ⟨h2, by rw [h3, hh, hv, h1]⟩
    · rename_i h91
      have hv : i.val ≠ 91 := by scalar_tac
      exact plain_host_spec input first last h hl (by rw [hh]; simpa using hv)
  · have : first.val = last.val := by scalar_tac
    exact plain_host_spec input first last h hl (by simp [this, part_self])

@[step]
private theorem authority_judge_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    AuthorityRule.judge input first last ⦃ v => InBounds input v ∧
      meaning input v = UrlSpec.afterProtocol (part input first.val last.val) ⦄ := by
  unfold AuthorityRule.judge UrlSpec.afterProtocol
  step as ⟨i, h1⟩
  split
  · simp only [WP.spec_ok]
    refine ⟨accepted_in_bounds input, ?_⟩
    rw [ite_eq_right, meaning]
    intro heq
    have := congrArg List.length heq
    rw [List.length_take, part_length input _ _ hl] at this
    simp only [List.length_cons, List.length_nil] at this
    scalar_tac
  · have hc := part_cons input first.val last.val (by scalar_tac) hl
    have hc2 := part_cons input (first.val + 1) last.val (by scalar_tac) hl
    step with byte_spec as ⟨i1, h2⟩
    rw [← h2] at hc
    split
    · rename_i hne
      have hv : i1.val ≠ 47 := by simpa using hne
      simp only [WP.spec_ok]
      refine ⟨accepted_in_bounds input, ?_⟩
      rw [hc, hc2]
      simp [hv, meaning]
    · rename_i heq
      have hv : i1.val = 47 := by simpa using heq
      step as ⟨i2, h3⟩
      step with byte_spec as ⟨i3, h4⟩
      rw [h3] at h4
      rw [← h4] at hc2
      split
      · rename_i hne
        have hv3 : i3.val ≠ 47 := by simpa using hne
        simp only [WP.spec_ok]
        refine ⟨accepted_in_bounds input, ?_⟩
        rw [hc, hc2]
        simp [hv3, meaning]
      · rename_i heq3
        have hv3 : i3.val = 47 := by simpa using heq3
        rw [hc, hc2, hv, hv3]
        simp only [List.take_succ_cons, List.take_zero, ↓reduceIte, List.drop_succ_cons, List.drop_zero]
        step as ⟨start, h5⟩
        have h5' : first.val + 1 + 1 = start.val := by scalar_tac
        rw [h5']
        clear h5'
        step as ⟨stop, h6, h7, h8⟩
        rw [h8]
        unfold UrlSpec.authority
        step as ⟨at_, h9, h10, h11, _⟩
        rw [h11]
        split
        · rename_i heq
          rw [ite_eq_right (by scalar_tac)]
          step as ⟨v, h12, h13⟩
          exact ⟨h12, h13⟩
        · rw [ite_eq_left (by scalar_tac)]
          simp only
          step as ⟨host, h12⟩
          step as ⟨next, h13, h14, _, h15⟩
          have hm := found_iff input host.val stop.val next.val 64 h13 h14 (by scalar_tac) h15
          rw [← h12]
          split
          · rw [ite_eq_left (hm.mp (by scalar_tac))]
            step as ⟨b, hb⟩
            split
            · rename_i ht
              simp only [WP.spec_ok]
              exact ⟨accepted_in_bounds input, by rw [ite_eq_left (hb.mp ht), meaning]⟩
            · rename_i hf
              simp only [WP.spec_ok]
              exact ⟨refused_in_bounds input, by rw [ite_eq_right (fun hp => hf (hb.mpr hp)), meaning]⟩
          · rw [ite_eq_right (fun hp => absurd (hm.mpr hp) (by scalar_tac))]
            step as ⟨b, hb⟩
            split
            · rename_i ht
              step as ⟨opening, h16, h17, _, h18⟩
              have ho := found_iff input start.val at_.val opening.val 91 h16 h17 (by scalar_tac) h18
              split
              · step as ⟨closing, h19, h20, _, h21⟩
                have hc := found_iff input start.val at_.val closing.val 93 h19 h20 (by scalar_tac) h21
                split
                · rw [ite_eq_left ⟨hb.mp ht, fun hp => absurd (ho.mpr hp) (by scalar_tac),
                    fun hp => absurd (hc.mpr hp) (by scalar_tac)⟩]
                  step as ⟨v, h22, h23⟩
                  exact ⟨h22, h23⟩
                · simp only [WP.spec_ok]
                  exact ⟨refused_in_bounds input, by
                    rw [ite_eq_right (fun hp => hp.2.2 (hc.mp (by scalar_tac))), meaning]⟩
              · simp only [WP.spec_ok]
                exact ⟨refused_in_bounds input, by
                  rw [ite_eq_right (fun hp => hp.2.1 (ho.mp (by scalar_tac))), meaning]⟩
            · rename_i hf
              simp only [WP.spec_ok]
              exact ⟨refused_in_bounds input, by
                rw [ite_eq_right (fun hp => hf (hb.mpr hp.1)), meaning]⟩

@[step]
private theorem skip_url_prefix_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    UrlRule.skip_url_prefix input first last ⦃ r => first.val ≤ r.val ∧ r.val ≤ last.val ∧
      UrlSpec.withoutPrefix (part input first.val last.val) = part input r.val last.val ⦄ := by
  unfold UrlRule.skip_url_prefix UrlSpec.withoutPrefix
  step as ⟨colon, h1, h2, h3, _⟩
  rw [h3]
  split
  · rw [ite_eq_left (by scalar_tac)]
    simp only
    step as ⟨s, hs⟩
    step as ⟨b, hb⟩
    have hw : b = true ↔ UrlSpec.IsWord "url" (part input first.val colon.val) := by
      rw [hb, hs]; exact Iff.rfl
    split
    · rename_i ht
      step as ⟨r, hr⟩
      exact ⟨by scalar_tac, by scalar_tac, by rw [ite_eq_left (hw.mp ht), hr]⟩
    · rename_i hf
      simp only [WP.spec_ok]
      exact ⟨Nat.le_refl _, h, by rw [ite_eq_right (fun hp => hf (hw.mpr hp))]⟩
  · rw [ite_eq_right (by scalar_tac)]
    simp [h]

@[step]
private theorem before_entry_loop_spec (input : Slice Std.U8) (first idx : Std.Usize)
    (h : first.val ≤ idx.val) (hl : idx.val ≤ input.val.length) :
    UrlRule.before_entry_loop input first idx ⦃ r => first.val ≤ r.val ∧ r.val ≤ idx.val ∧
      UrlSpec.beforeEntry (part input first.val idx.val) =
        (if 2 ≤ r.val - first.val then some (part input first.val (r.val - 2)) else none) ⦄ := by
  unfold UrlRule.before_entry_loop UrlSpec.beforeEntry
  step as ⟨i, hi⟩
  split
  · have hc := part_snoc input first.val idx.val (by scalar_tac) hl
    have hc2 := part_snoc input first.val (idx.val - 1) (by scalar_tac) (by scalar_tac)
    have h11 : idx.val - 1 - 1 = idx.val - 2 := by scalar_tac
    rw [h11] at hc2
    step as ⟨i1, h1⟩
    step with byte_spec as ⟨i2, h2⟩
    have h1' : i1.val = idx.val - 2 := by scalar_tac
    rw [h1'] at h2
    rw [← h2] at hc2
    split
    · rename_i h33
      have hv2 : i2.val = 33 := by simp [h33]
      step as ⟨i3, h3⟩
      have h3' : i3.val = idx.val - 1 := by scalar_tac
      step with byte_spec as ⟨i4, h4⟩
      rw [h3'] at h4
      rw [← h4] at hc
      split
      · rename_i h47
        have hv4 : i4.val = 47 := by simp [h47]
        simp only [WP.spec_ok]
        refine ⟨h, Nat.le_refl _, ?_⟩
        rw [ite_eq_left (by scalar_tac), hc, hc2]
        simp [UrlSpec.beforeEntryReversed, hv2, hv4]
      · rename_i h47
        have hv4 : i4.val ≠ 47 := by scalar_tac
        step as ⟨r, h5, h6, h7⟩
        refine ⟨h5, by scalar_tac, ?_⟩
        rw [← h7, hc, h3', UrlSpec.beforeEntry]
        simp [UrlSpec.beforeEntryReversed, hv4]
    · rename_i h33
      have hv2 : i2.val ≠ 33 := by scalar_tac
      step as ⟨i3, h3⟩
      have h3' : i3.val = idx.val - 1 := by scalar_tac
      step as ⟨r, h5, h6, h7⟩
      refine ⟨h5, by scalar_tac, ?_⟩
      rw [← h7, hc, h3', UrlSpec.beforeEntry, List.reverse_append, List.reverse_singleton,
        List.singleton_append, UrlSpec.beforeEntryReversed, ite_eq_right]
      rw [hc2]
      simp [hv2]
  · simp only [WP.spec_ok]
    refine ⟨h, Nat.le_refl _, ?_⟩
    rw [ite_eq_right (by scalar_tac)]
    by_cases heq : first.val = idx.val
    · simp [heq, part_self, UrlSpec.beforeEntryReversed]
    · have h1 : idx.val - 1 = first.val := by scalar_tac
      rw [part_snoc input first.val idx.val (by scalar_tac) hl, h1, part_self]
      simp [UrlSpec.beforeEntryReversed]
termination_by idx.val
decreasing_by all_goals scalar_decr_tac

@[step]
private theorem before_entry_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    UrlRule.before_entry input first last ⦃ r =>
      UrlSpec.beforeEntry (part input first.val last.val) = r.map (fun stop => part input first.val stop.val) ∧
      ∀ stop, r = some stop → first.val ≤ stop.val ∧ stop.val ≤ last.val ⦄ := by
  unfold UrlRule.before_entry
  step as ⟨idx, h1, h2, h3⟩
  rw [h3]
  step as ⟨i, h4⟩
  split
  · rw [ite_eq_left (by scalar_tac)]
    step as ⟨i1, h5⟩
    have h5' : i1.val = idx.val - 2 := by scalar_tac
    refine ⟨by simp [h5'], ?_⟩
    rintro stop ⟨⟩
    scalar_tac
  · rw [ite_eq_right (by scalar_tac)]
    simp

@[step]
private theorem has_authority_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    UrlRule.has_authority input first last ⦃ r =>
      (r = true ↔ UrlSpec.HasAuthority (part input first.val last.val)) ⦄ := by
  have hd : UrlSpec.HasAuthority (part input first.val last.val) ↔
      UrlSpec.IsWord "http" (part input first.val last.val) ∨
      UrlSpec.IsWord "https" (part input first.val last.val) ∨
      UrlSpec.IsWord "ftp" (part input first.val last.val) ∨
      UrlSpec.IsWord "file" (part input first.val last.val) ∨
      UrlSpec.IsWord "jrt" (part input first.val last.val) ∨
      UrlSpec.IsWord "jmod" (part input first.val last.val) := by
    simp [UrlSpec.HasAuthority]
  rw [hd]
  unfold UrlRule.has_authority
  step as ⟨s, hs⟩
  step as ⟨b, hb⟩
  have hw : b = true ↔ UrlSpec.IsWord "http" (part input first.val last.val) := by
    rw [hb, hs]; exact Iff.rfl
  split
  · simp_all
  step as ⟨s1, hs1⟩
  step as ⟨b1, hb1⟩
  have hw1 : b1 = true ↔ UrlSpec.IsWord "https" (part input first.val last.val) := by
    rw [hb1, hs1]; exact Iff.rfl
  split
  · simp_all
  step as ⟨s2, hs2⟩
  step as ⟨b2, hb2⟩
  have hw2 : b2 = true ↔ UrlSpec.IsWord "ftp" (part input first.val last.val) := by
    rw [hb2, hs2]; exact Iff.rfl
  split
  · simp_all
  step as ⟨s3, hs3⟩
  step as ⟨b3, hb3⟩
  have hw3 : b3 = true ↔ UrlSpec.IsWord "file" (part input first.val last.val) := by
    rw [hb3, hs3]; exact Iff.rfl
  split
  · simp_all
  step as ⟨s4, hs4⟩
  step as ⟨b4, hb4⟩
  have hw4 : b4 = true ↔ UrlSpec.IsWord "jrt" (part input first.val last.val) := by
    rw [hb4, hs4]; exact Iff.rfl
  split
  · simp_all
  step as ⟨s5, hs5⟩
  step as ⟨b5, hb5⟩
  have hw5 : b5 = true ↔ UrlSpec.IsWord "jmod" (part input first.val last.val) := by
    rw [hb5, hs5]; exact Iff.rfl
  simp_all

@[step]
private theorem judge_known_spec (input : Slice Std.U8) (protocol colon last : Std.Usize)
    (h1 : protocol.val ≤ colon.val) (h2 : colon.val < last.val) (hl : last.val ≤ input.val.length) :
    UrlRule.judge_known input protocol colon last ⦃ v => InBounds input v ∧
      meaning input v = UrlSpec.known (part input protocol.val colon.val)
        (part input (colon.val + 1) last.val) ⦄ := by
  unfold UrlRule.judge_known UrlSpec.known
  step as ⟨rest, h3⟩
  step as ⟨s, hs⟩
  step as ⟨b, hb⟩
  have hw : b = true ↔ UrlSpec.IsWord "mailto" (part input protocol.val colon.val) := by
    rw [hb, hs]; exact Iff.rfl
  rw [← h3]
  split
  · rename_i ht
    rw [ite_eq_left (hw.mp ht)]
    step as ⟨s1, hs1⟩
    step as ⟨b1, hb1⟩
    rw [hs1] at hb1
    simp only [white_space_table] at hb1
    split
    · rename_i ht1
      simp only [WP.spec_ok]
      exact ⟨accepted_in_bounds input, by rw [ite_eq_left (hb1.mp ht1), meaning]⟩
    · rename_i hf1
      simp only [WP.spec_ok]
      exact ⟨refused_in_bounds input, by rw [ite_eq_right (fun hp => hf1 (hb1.mpr hp)), meaning]⟩
  · rename_i hf
    rw [ite_eq_right (fun hp => hf (hw.mpr hp))]
    step as ⟨b1, hb1⟩
    split
    · rename_i ht
      rw [ite_eq_left (hb1.mp ht)]
      step as ⟨v, h4, h5⟩
      exact ⟨h4, h5⟩
    · rename_i hf1
      rw [ite_eq_right (fun hp => hf1 (hb1.mpr hp))]
      simp only [WP.spec_ok]
      exact ⟨refused_in_bounds input, rfl⟩

@[step]
private theorem judge_archive_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    UrlRule.judge_archive input first last ⦃ v => InBounds input v ∧
      meaning input v = match UrlSpec.beforeEntry (part input first.val last.val) with
        | none => .refused
        | some url => UrlSpec.archive url ⦄ := by
  unfold UrlRule.judge_archive
  step as ⟨o, h1, h2⟩
  rw [h1]
  split
  · simp only [WP.spec_ok, Option.map_none]
    exact ⟨refused_in_bounds input, rfl⟩
  · rename_i stop
    obtain ⟨h3, h4⟩ := h2 _ rfl
    simp only [Option.map_some]
    unfold UrlSpec.archive UrlSpec.trim
    step as ⟨start, h5, h6, h7⟩
    step as ⟨stop1, h8, h9, h10⟩
    rw [h7, h10]
    step as ⟨protocol, h11, h12, h13⟩
    rw [h13]
    step as ⟨colon, h14, h15, h16, _⟩
    rw [h16]
    split
    · simp only [WP.spec_ok]
      rw [ite_eq_right (by scalar_tac)]
      exact ⟨refused_in_bounds input, rfl⟩
    · rw [ite_eq_left (by scalar_tac)]
      step as ⟨v, h17, h18⟩
      exact ⟨h17, h18⟩

/-- For every byte string `UrlRule::judge` ends without a panic, its verdict is the one of `UrlSpec.judge`, and the
    indexes of an address lie in the text. -/
theorem url_judge_meets_spec (input : Slice Std.U8) :
    UrlRule.judge input ⦃ v => InBounds input v ∧
      meaning input v = UrlSpec.judge (input.val.map (·.val)) ⦄ := by
  unfold UrlRule.judge UrlSpec.judge UrlSpec.StartsWithProtocol UrlSpec.trim UrlSpec.withoutFragment
  simp only
  have hlen : (Slice.len input).val = input.val.length := by simp
  step as ⟨first, h1, h2, h3⟩
  step as ⟨last, h4, h5, h6⟩
  rw [hlen] at h2 h3 h5 h6
  have h0 : part input 0 input.val.length = input.val.map (·.val) := part_all input
  change (part input 0 input.val.length).dropWhile UrlSpec.blank = part input first.val input.val.length at h3
  have hs : (input.val.map (·.val)).dropWhile UrlSpec.blank = input.val.map (·.val) ↔ first.val = 0 := by
    rw [← h0, h3, part_inj input _ _ _ h2 (Nat.zero_le _) (Nat.le_refl _)]
  rw [hs, ← h0, h3, h6]
  step as ⟨protocol, h7, h8, h9⟩
  rw [h9, part_inj input _ _ _ h8 h4 h5]
  step as ⟨colon, h10, h11, h12, _⟩
  rw [h12]
  split
  · simp only [WP.spec_ok]
    rw [ite_eq_right (by scalar_tac)]
    exact ⟨refused_in_bounds input, rfl⟩
  · rw [ite_eq_left (by scalar_tac)]
    simp only
    step as ⟨rest, h13⟩
    step as ⟨fragment, h14, h15, _, h16⟩
    rw [← h13, h16]
    step as ⟨s, hword⟩
    step as ⟨b, hb⟩
    have hw : b = true ↔ UrlSpec.IsWord "jar" (part input protocol.val colon.val) := by
      rw [hb, hword]; exact Iff.rfl
    split
    · rename_i ht
      rw [ite_eq_left (hw.mp ht)]
      split
      · rw [ite_eq_left (by scalar_tac)]
        step as ⟨v, h17, h18⟩
        exact ⟨h17, h18⟩
      · have hno : ¬(first.val = 0 ∧ protocol.val = first.val) := by scalar_tac
        rw [ite_eq_right hno]
        have hf : (part input rest.val last.val).head? = some 35 ↔
            rest.val = fragment.val ∧ fragment.val < last.val := by
          by_cases hlt : rest.val < last.val
          · have hc := part_cons input rest.val last.val hlt h5
            rw [hc] at h16 ⊢
            have hn := part_eq_nil input rest.val fragment.val h14 (Nat.le_trans h15 h5)
            clear hc
            generalize (input.val[rest.val]!).val = head at h16 ⊢
            by_cases h35 : head = 35
            · have : part input rest.val fragment.val = [] := by rw [← h16]; simp [h35]
              have := hn.mp this
              simp only [List.head?_cons, h35, true_iff]
              exact ⟨this, this ▸ hlt⟩
            · have : part input rest.val fragment.val ≠ [] := by rw [← h16]; simp [h35]
              simp only [List.head?_cons, Option.some.injEq, h35, false_iff]
              exact fun hp => this (hn.mpr hp.1)
          · have : rest.val = last.val := by scalar_tac
            rw [this, part_self]
            simp only [List.head?_nil, reduceCtorEq, false_iff]
            scalar_tac
        split
        · split
          · simp only [WP.spec_ok]
            exact ⟨accepted_in_bounds input, by rw [ite_eq_left (hf.mpr (by scalar_tac)), meaning]⟩
          · simp only [WP.spec_ok]
            exact ⟨refused_in_bounds input, by
              rw [ite_eq_right (fun hp => absurd (hf.mp hp).2 (by scalar_tac)), meaning]⟩
        · simp only [WP.spec_ok]
          exact ⟨refused_in_bounds input, by
            rw [ite_eq_right (fun hp => absurd (hf.mp hp).1 (by scalar_tac)), meaning]⟩
    · rename_i hf
      rw [ite_eq_right (fun hp => hf (hw.mpr hp))]
      step as ⟨v, h17, h18⟩
      exact ⟨h17, by rw [h18, h13]⟩

/-- `AuthorityRule::is_port` takes exactly the ports of `UrlSpec.Port`, also when the digits exceed every integer type. -/
theorem port_taken_iff (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    AuthorityRule.is_port input first last ⦃ taken =>
      (taken = true ↔ UrlSpec.Port (part input first.val last.val)) ⦄ :=
  is_port_spec input first last h hl

end fraktor_config_domain
