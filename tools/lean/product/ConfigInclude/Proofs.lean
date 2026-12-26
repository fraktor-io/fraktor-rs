-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.WordPort

/-! Formal proofs for `fraktor-config-domain::include` (#3101): for every input, `UrlRule::judge` ends without a
panic and gives the verdict of `UrlSpec.judge`. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open include.authority_rule include.byte_scan include.url_rule include.url_verdict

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

/-- The part of `AuthorityRule::judge` for a host without brackets. -/
private theorem plain_host_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length)
    (hh : (part input first.val last.val).head? ≠ some 91) :
    (do
      let colon ← ByteScan.find input first last 58#u8
      if colon = last then ok UrlVerdict.Accepted
      else
        let i5 ← colon + 1#usize
        let b ← AuthorityRule.is_port input i5 last
        if b then ok UrlVerdict.Accepted else ok UrlVerdict.Refused) ⦃ v => InBounds input v ∧
      meaning input v = UrlSpec.hostAndPort (part input first.val last.val) ⦄ := by
  unfold UrlSpec.hostAndPort
  rw [ite_eq_right hh]
  step as ⟨colon, h1, h2, h3, _⟩
  rw [h3]
  split
  · rename_i heq
    simp only [WP.spec_ok]
    refine ⟨accepted_in_bounds input, ?_⟩
    simp [heq, meaning]
  · rw [ite_eq_left (by scalar_tac)]
    simp only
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
        step as ⟨host, h9, h10, h11⟩
        rw [h11]
        split
        · have hh := part_cons input host.val stop.val (by scalar_tac) (by scalar_tac)
          step with byte_spec as ⟨i4, h12⟩
          rw [← h12] at hh
          split
          · rename_i h91
            have hv4 : i4.val = 91 := by simp [h91]
            step as ⟨i5, h13⟩
            step as ⟨v, h14, h15⟩
            exact ⟨h14, by rw [h15, hh, hv4, h13]⟩
          · rename_i h91
            have hv4 : i4.val ≠ 91 := by scalar_tac
            exact plain_host_spec input host stop h10 (by scalar_tac) (by rw [hh]; simpa using hv4)
        · have : host.val = stop.val := by scalar_tac
          exact plain_host_spec input host stop h10 (by scalar_tac) (by simp [this, part_self])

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
private theorem archive_url_loop_spec (input : Slice Std.U8) (first idx : Std.Usize)
    (h : first.val ≤ idx.val) (hl : idx.val ≤ input.val.length) :
    UrlRule.archive_url_loop input first idx ⦃ r => first.val ≤ r.val ∧ r.val ≤ idx.val ∧
      UrlSpec.beforeEntry (part input first.val idx.val) =
        (if 2 ≤ r.val - first.val then some (part input first.val (r.val - 2)) else none) ⦄ := by
  unfold UrlRule.archive_url_loop UrlSpec.beforeEntry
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
private theorem archive_url_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    UrlRule.archive_url input first last ⦃ r =>
      UrlSpec.archive (part input first.val last.val) = r.map (fun p => part input p.1.val p.2.val) ∧
      ∀ p, r = some p → first.val < p.1.val ∧ p.1.val ≤ p.2.val ∧ p.2.val ≤ last.val ⦄ := by
  unfold UrlRule.archive_url UrlSpec.archive
  step as ⟨protocol, h1, h2, h3⟩
  rw [h3]
  step as ⟨colon, h4, h5, h6, _⟩
  rw [h6]
  split
  · rename_i heq
    simp [heq]
  · rw [ite_eq_left (by scalar_tac)]
    simp only
    step as ⟨s, hs⟩
    step as ⟨b, hb⟩
    have hw : b = true ↔ UrlSpec.IsWord "jar" (part input protocol.val colon.val) := by
      rw [hb, hs]; exact Iff.rfl
    split
    · rename_i ht
      rw [ite_eq_left (hw.mp ht)]
      step as ⟨inner, h7⟩
      step as ⟨idx, h8, h9, h10⟩
      rw [← h7, h10]
      step as ⟨i, h11⟩
      split
      · rw [ite_eq_left (by scalar_tac)]
        step as ⟨i1, h12⟩
        have h12' : i1.val = idx.val - 2 := by scalar_tac
        refine ⟨by simp [h12'], ?_⟩
        rintro p ⟨⟩
        simp only
        scalar_tac
      · rw [ite_eq_right (by scalar_tac)]
        simp
    · rename_i hf
      rw [ite_eq_right (fun hp => hf (hw.mpr hp))]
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
private theorem judge_plain_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    UrlRule.judge_plain input first last ⦃ v => InBounds input v ∧
      meaning input v = UrlSpec.plain (part input first.val last.val) ⦄ := by
  unfold UrlRule.judge_plain UrlSpec.plain
  step as ⟨protocol, h1, h2, h3⟩
  rw [h3]
  step as ⟨colon, h4, h5, h6, _⟩
  rw [h6]
  split
  · rename_i heq
    simp only [WP.spec_ok]
    exact ⟨refused_in_bounds input, by simp [heq, meaning]⟩
  · rw [ite_eq_left (by scalar_tac)]
    simp only
    step as ⟨rest, h7⟩
    step as ⟨s, hs⟩
    step as ⟨b, hb⟩
    have hw : b = true ↔ UrlSpec.IsWord "mailto" (part input protocol.val colon.val) := by
      rw [hb, hs]; exact Iff.rfl
    rw [← h7]
    have hn := part_eq_nil input rest.val last.val (by scalar_tac) hl
    split
    · rename_i ht
      rw [ite_eq_left (hw.mp ht)]
      split
      · simp only [WP.spec_ok]
        exact ⟨accepted_in_bounds input, by rw [ite_eq_right (by rw [hn]; scalar_tac), meaning]⟩
      · simp only [WP.spec_ok]
        exact ⟨refused_in_bounds input, by rw [ite_eq_left (by rw [hn]; scalar_tac), meaning]⟩
    · rename_i hf
      rw [ite_eq_right (fun hp => hf (hw.mpr hp))]
      step as ⟨b1, hb1⟩
      split
      · rename_i ht
        rw [ite_eq_left (hb1.mp ht)]
        step as ⟨v, h8, h9⟩
        exact ⟨h8, h9⟩
      · rename_i hf1
        rw [ite_eq_right (fun hp => hf1 (hb1.mpr hp))]
        simp only [WP.spec_ok]
        exact ⟨refused_in_bounds input, rfl⟩

@[step]
private theorem judge_loop_spec (last : Std.Usize) (input : Slice Std.U8) (first : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    UrlRule.judge_loop last input first ⦃ p => p.1.val ≤ p.2.val ∧ p.2.val ≤ input.val.length ∧
      UrlSpec.url (part input first.val last.val) = UrlSpec.plain (part input p.1.val p.2.val) ⦄ := by
  unfold UrlRule.judge_loop
  step as ⟨o, h1, h2⟩
  split
  · simp only [WP.spec_ok]
    refine ⟨h, hl, ?_⟩
    rw [UrlSpec.url]
    split
    · rename_i h3
      simp [h1] at h3
    · rfl
  · rename_i p
    obtain ⟨first1, last1⟩ := p
    obtain ⟨h3, h4, h5⟩ := h2 _ rfl
    simp only at h3 h4 h5 ⊢
    step as ⟨p, h6, h7, h8⟩
    refine ⟨h6, h7, ?_⟩
    rw [← h8, UrlSpec.url]
    split
    · rename_i h9
      simp only [h1, Option.map_some, Option.some.injEq] at h9
      rw [h9]
    · rename_i h9
      simp [h1] at h9
termination_by last.val - first.val
decreasing_by scalar_decr_tac

/-- For every byte string `UrlRule::judge` ends without a panic, its verdict is the one of `UrlSpec.judge`, and the
    indexes of an address lie in the text. -/
theorem url_judge_meets_spec (input : Slice Std.U8) :
    UrlRule.judge input ⦃ v => InBounds input v ∧
      meaning input v = UrlSpec.judge (input.val.map (·.val)) ⦄ := by
  unfold UrlRule.judge UrlSpec.judge UrlSpec.trim
  simp only
  step as ⟨first, h1, h2, h3⟩
  step as ⟨last, h4, h5, h6⟩
  have hlen : (Slice.len input).val = input.val.length := by simp
  rw [hlen, part_all] at h3
  rw [hlen] at h6
  rw [h3, h6]
  step as ⟨first1, last1, h7, h8, h9⟩
  rw [h9]
  step as ⟨v, h10, h11⟩
  exact ⟨h10, h11⟩

/-- `AuthorityRule::is_port` takes exactly the ports of `UrlSpec.Port`, also when the digits exceed every integer type. -/
theorem port_taken_iff (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    AuthorityRule.is_port input first last ⦃ taken =>
      (taken = true ↔ UrlSpec.Port (part input first.val last.val)) ⦄ :=
  is_port_spec input first last h hl

end fraktor_config_domain
