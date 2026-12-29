/-
Proofs about the comparison of names and the verdict on a peer (`exact_bytes.rs` and `peer_subject_verdict.rs` of
`crates/remote/domain/src/tls/`) against `RemoteTls.Spec`. Every theorem covers all inputs.

| source | theorem |
|---|---|
| `String.equals`, over which Pekko compares names | `exact_bytes_is_iff`, `exact_bytes_is_among_iff` |
| `SessionVerifier.scala:59-78`, `invariant` of `remote_peer_subject_verifier_contract.qnt` | `peer_subject_accepted_iff`, `peer_subject_no_shared_name_iff`, `peer_subject_no_certificate_iff` |
-/
import RemoteTls.Funs
import RemoteTls.Spec

open Aeneas Aeneas.Std Result
open fraktor_remote_domain

namespace RemoteTls.Proofs

abbrev ExactBytes := tls.exact_bytes.ExactBytes
abbrev PeerSubjectVerdict := tls.peer_subject_verdict.PeerSubjectVerdict

/-- The bytes as numbers. -/
def nats (bytes : Slice U8) : List Nat := bytes.val.map (·.val)

/- Informal: bytes with the same numbers are the same bytes. -/
theorem nats_eq_iff (left right : Slice U8) : nats left = nats right ↔ left.val = right.val := by
  unfold nats
  exact (List.map_injective_iff.mpr fun _ _ h => UScalar.eq_of_val_eq h).eq_iff

/- Informal: induction on the bytes left; the loop answers `true` exactly when all of them are equal. -/
theorem exact_bytes_loop_spec (left right : Slice U8) (hlen : left.length = right.length) :
    ∀ (n : Nat) (index : Usize), right.length - index.val = n →
      tls.exact_bytes.ExactBytes.is_loop left right index ⦃ r =>
        r = true ↔ ∀ k, index.val ≤ k → left.val[k]? = right.val[k]? ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn
    rw [tls.exact_bytes.ExactBytes.is_loop]
    have hnot : ¬ (index < Slice.len right) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, true_iff]
    intro k hk
    rw [List.getElem?_eq_none (by scalar_tac), List.getElem?_eq_none (by scalar_tac)]
  | succ m ih =>
    intro index hn
    rw [tls.exact_bytes.ExactBytes.is_loop]
    have hlt : index < Slice.len right := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ x, hx ⟩
    step as ⟨ y, hy ⟩
    have hxat : left.val[index.val]? = some x := by
      rw [hx]
      exact List.getElem?_eq_getElem _
    have hyat : right.val[index.val]? = some y := by
      rw [hy]
      exact List.getElem?_eq_getElem _
    by_cases hsame : x = y
    · simp only [hsame, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte]
      step as ⟨ index1, hindex1 ⟩
      apply WP.spec_mono (ih index1 (by scalar_tac))
      intro r hr
      rw [hr]
      constructor
      · intro hall k hk
        by_cases hke : k = index.val
        · rw [hke, hxat, hyat, hsame]
        · exact hall k (by scalar_tac)
      · intro hall k hk
        exact hall k (by scalar_tac)
    · have hne : (x != y) = true := by simp [hsame]
      simp only [hne, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff]
      intro hall
      have := hall index.val (Nat.le_refl _)
      rw [hxat, hyat] at this
      exact hsame (Option.some.inj this)

/- Informal: two texts are the same exactly when their bytes are, whatever their lengths. -/
theorem exact_bytes_is_iff (own : ExactBytes) (other : Slice U8) :
    tls.exact_bytes.ExactBytes.is own other ⦃ r => r = true ↔ nats own.bytes = nats other ⦄ := by
  unfold tls.exact_bytes.ExactBytes.is
  rw [nats_eq_iff]
  by_cases hlen : own.bytes.length = other.length
  · have heq : Slice.len own.bytes = Slice.len other := by scalar_tac
    simp only [heq, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte]
    apply WP.spec_mono (exact_bytes_loop_spec own.bytes other hlen _ 0#usize rfl)
    intro r hr
    rw [hr]
    constructor
    · intro hall
      exact List.ext_getElem? fun k => hall k (Nat.zero_le _)
    · intro hsame k _
      rw [hsame]
  · have hne : (Slice.len own.bytes != Slice.len other) = true := by
      simp only [bne_iff_ne, ne_eq]
      intro h
      apply hlen
      scalar_tac
    simp only [hne, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff]
    intro hsame
    exact hlen (congrArg List.length hsame)

section Names

variable {N : Type} {texts : core.convert.AsRef N (Slice U8)} {view : N → Slice U8}

/-- The names as the peer verifier compares them. -/
def namesOf (view : N → Slice U8) (names : Slice N) : List (List Nat) := names.val.map (nats ∘ view)

/- Informal: induction on the names left; the loop finds one that is equal exactly when there is one. -/
theorem exact_bytes_is_among_loop_spec (hview : ∀ n, texts.as_ref n = ok (view n)) (own : Slice U8)
    (others : Slice N) :
    ∀ (n : Nat) (index : Usize), others.length - index.val = n →
      tls.exact_bytes.ExactBytes.is_among_loop texts own others index ⦃ r =>
        r = true ↔ nats own ∈ (namesOf view others).drop index.val ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn
    rw [tls.exact_bytes.ExactBytes.is_among_loop]
    have hnot : ¬ (index < Slice.len others) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff]
    rw [List.drop_eq_nil_of_le (by simp only [namesOf, List.length_map]; scalar_tac)]
    simp
  | succ m ih =>
    intro index hn
    rw [tls.exact_bytes.ExactBytes.is_among_loop]
    have hlt : index < Slice.len others := by scalar_tac
    have hbound : index.val < (namesOf view others).length := by
      simp only [namesOf, List.length_map]
      scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ entry, hentry ⟩
    simp only [hview]
    step with exact_bytes_is_iff as ⟨ found, hfound ⟩
    have hhead : (namesOf view others)[index.val] = nats (view entry) := by
      simp [namesOf, hentry]
    rw [List.drop_eq_getElem_cons hbound, hhead]
    split
    · rename_i h
      simp [hfound.mp h]
    · rename_i h
      have hne : nats own ≠ nats (view entry) := fun e => h (hfound.mpr e)
      step as ⟨ index1, hindex1 ⟩
      apply WP.spec_mono (ih index1 (by scalar_tac))
      intro r hr
      rw [hr, hindex1]
      simp [hne]

/- Informal: `Set.contains` on the names. -/
theorem exact_bytes_is_among_iff (hview : ∀ n, texts.as_ref n = ok (view n)) (own : ExactBytes) (others : Slice N) :
    tls.exact_bytes.ExactBytes.is_among texts own others ⦃ r =>
      r = true ↔ nats own.bytes ∈ namesOf view others ⦄ := by
  unfold tls.exact_bytes.ExactBytes.is_among
  apply WP.spec_mono (exact_bytes_is_among_loop_spec hview own.bytes others _ 0#usize rfl)
  intro r hr
  simpa using hr

/- Informal: induction on the own names left; the loop accepts exactly when one of them is a name of the peer. -/
theorem peer_subject_loop_spec (hview : ∀ n, texts.as_ref n = ok (view n)) (own peer : Slice N) :
    ∀ (n : Nat) (index : Usize), own.length - index.val = n →
      tls.peer_subject_verdict.PeerSubjectVerdict.of_loop texts own peer index ⦃ r =>
        (r = .Accepted ↔ Spec.Share ((namesOf view own).drop index.val) (namesOf view peer)) ∧
          r ≠ .NoCertificate ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn
    rw [tls.peer_subject_verdict.PeerSubjectVerdict.of_loop]
    have hnot : ¬ (index < Slice.len own) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, reduceCtorEq, false_iff, ne_eq, not_false_eq_true, and_true]
    rw [List.drop_eq_nil_of_le (by simp only [namesOf, List.length_map]; scalar_tac)]
    simp [Spec.Share]
  | succ m ih =>
    intro index hn
    rw [tls.peer_subject_verdict.PeerSubjectVerdict.of_loop]
    have hlt : index < Slice.len own := by scalar_tac
    have hbound : index.val < (namesOf view own).length := by
      simp only [namesOf, List.length_map]
      scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ entry, hentry ⟩
    simp only [hview, tls.exact_bytes.ExactBytes.new]
    step with exact_bytes_is_among_iff hview as ⟨ found, hfound ⟩
    have hhead : (namesOf view own)[index.val] = nats (view entry) := by
      simp [namesOf, hentry]
    rw [List.drop_eq_getElem_cons hbound, hhead]
    split
    · rename_i h
      simp only [WP.spec_ok, true_iff, ne_eq, reduceCtorEq, not_false_eq_true, and_true]
      exact ⟨_, List.mem_cons_self, hfound.mp h⟩
    · rename_i h
      have hnot : nats (view entry) ∉ namesOf view peer := fun e => h (hfound.mpr e)
      step as ⟨ index1, hindex1 ⟩
      apply WP.spec_mono (ih index1 (by scalar_tac))
      intro r hr
      refine ⟨hr.1.trans ?_, hr.2⟩
      rw [hindex1]
      simp only [Spec.Share, List.mem_cons, or_and_right, exists_or, exists_eq_left, hnot, false_or]

/- Informal: a peer is accepted exactly when it showed a certificate that shares a name with the own one. -/
theorem peer_subject_accepted_iff (hview : ∀ n, texts.as_ref n = ok (view n)) (own : Slice N)
    (peer : Option (Slice N)) :
    tls.peer_subject_verdict.PeerSubjectVerdict.of texts own peer ⦃ r =>
      r = .Accepted ↔ ∃ names, peer = some names ∧ Spec.Share (namesOf view own) (namesOf view names) ⦄ := by
  unfold tls.peer_subject_verdict.PeerSubjectVerdict.of
  cases peer with
  | none => simp
  | some names =>
    apply WP.spec_mono (peer_subject_loop_spec hview own names _ 0#usize rfl)
    intro r hr
    simpa using hr.1

/- Informal: the peer is told that it has no certificate exactly when it has none. -/
theorem peer_subject_no_certificate_iff (hview : ∀ n, texts.as_ref n = ok (view n)) (own : Slice N)
    (peer : Option (Slice N)) :
    tls.peer_subject_verdict.PeerSubjectVerdict.of texts own peer ⦃ r => r = .NoCertificate ↔ peer = none ⦄ := by
  unfold tls.peer_subject_verdict.PeerSubjectVerdict.of
  cases peer with
  | none => simp
  | some names =>
    apply WP.spec_mono (peer_subject_loop_spec hview own names _ 0#usize rfl)
    intro r hr
    simpa using hr.2

/- Informal: any other peer is refused, and for the reason that no name is shared. -/
theorem peer_subject_no_shared_name_iff (hview : ∀ n, texts.as_ref n = ok (view n)) (own : Slice N)
    (peer : Option (Slice N)) :
    tls.peer_subject_verdict.PeerSubjectVerdict.of texts own peer ⦃ r =>
      r = .NoSharedName ↔ ∃ names, peer = some names ∧ ¬ Spec.Share (namesOf view own) (namesOf view names) ⦄ := by
  unfold tls.peer_subject_verdict.PeerSubjectVerdict.of
  cases peer with
  | none => simp
  | some names =>
    apply WP.spec_mono (peer_subject_loop_spec hview own names _ 0#usize rfl)
    intro r hr
    have hshare : (r = .Accepted ↔ Spec.Share (namesOf view own) (namesOf view names)) := by simpa using hr.1
    simp only [Option.some.injEq, exists_eq_left', ← hshare]
    have := hr.2
    cases r <;> simp_all

end Names

end RemoteTls.Proofs
