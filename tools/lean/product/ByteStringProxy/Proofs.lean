import ByteStringProxy.Generated
import ByteStringProxy.Spec
/-
Proofs about the extracted decisions of `fraktor-actor-domain` on a serialized byte string.

Source: `crates/actor/kernel/specs/interface/byte_string_serialization_proxy_contract.qnt`, the helpers
`isKnown`, `fragmentsNamed`, `lengthAnswer`, `isRefused` and `identityOf` of the actions `read` and
`roundTrip`, and the invariants `onlyKnownIdentities`, `negativeLengthRefused`, `everyByteRestored`,
`onlyEmptyFirstRefused` and `endOnlyWhenBytesMiss`. Every theorem holds for every value of its machine
integers: each byte, negative and largest lengths and counts, and every `usize`.

Outline: the identities are a finite case split. A length that is not negative keeps its value in the
casts to `u32` and `usize`, so the comparison with the bytes that remain is the one over the integers.
The largest `i32` keeps its value as well, so a length that fits is written as itself.
-/

namespace ByteStringProxy.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain ByteStringProxy.Spec
open bytes.fragment_length_verdict bytes.fragment_verdict bytes.proxy_identity
open bytes.written_length_verdict

/-- The integer that a representation is written as. -/
def identityValue : ProxyIdentity → Int
  | .ByteString1 => 0
  | .ByteString1C => 1
  | .ByteStrings => 2
  | .ByteString2 => 3

/-- The answer of the contract that a verdict on a length stands for. -/
def answerFrom : FragmentLengthVerdict → Answer
  | .Complete _ => .reading
  | .Negative => .negativeLength
  | .EndOfStream => .endOfStream

/-- `onlyKnownIdentities`: a byte names a representation exactly when Pekko knows its signed value,
and the representation is the one with that value. -/
theorem from_byte_refines (byte : U8) :
    ProxyIdentity.from_byte byte
      ⦃ found => (found.isSome ↔ isKnown (signedByte byte.val)) ∧
        ∀ identity, found = some identity → identityValue identity = signedByte byte.val ⦄ := by
  unfold ProxyIdentity.from_byte
  split
  · have hByte : (0#8#uscalar : U8).val = 0 := rfl
    simp [WP.spec_ok, isKnown, signedByte, identityValue, hByte]
  · have hByte : (1#8#uscalar : U8).val = 1 := rfl
    simp [WP.spec_ok, isKnown, signedByte, identityValue, hByte]
  · have hByte : (2#8#uscalar : U8).val = 2 := rfl
    simp [WP.spec_ok, isKnown, signedByte, identityValue, hByte]
  · have hByte : (3#8#uscalar : U8).val = 3 := rfl
    simp [WP.spec_ok, isKnown, signedByte, identityValue, hByte]
  · rename_i h0 h1 h2 h3
    have n0 : byte.val ≠ 0 := fun h => h0 (UScalar.eq_of_val_eq h)
    have n1 : byte.val ≠ 1 := fun h => h1 (UScalar.eq_of_val_eq h)
    have n2 : byte.val ≠ 2 := fun h => h2 (UScalar.eq_of_val_eq h)
    have n3 : byte.val ≠ 3 := fun h => h3 (UScalar.eq_of_val_eq h)
    have hUnknown : ¬ isKnown (signedByte byte.val) := by
      unfold isKnown signedByte
      split <;> scalar_tac
    simp [WP.spec_ok, hUnknown]

/-- Each representation is written as its own identity and is read from it again. -/
theorem written_identity_is_read_back (identity : ProxyIdentity) :
    ∃ byte, ProxyIdentity.to_byte identity = ok byte ∧
      (byte.val : Int) = identityValue identity ∧
      ProxyIdentity.from_byte byte = ok (some identity) := by
  cases identity
  · exact ⟨0#u8, rfl, rfl, rfl⟩
  · exact ⟨1#u8, rfl, rfl, rfl⟩
  · exact ⟨2#u8, rfl, rfl, rfl⟩
  · exact ⟨3#u8, rfl, rfl, rfl⟩

/-- `fragmentsNamed`: the fixed number of fragments, or the number that was read, a negative one
included. -/
theorem fixed_count_refines (identity : ProxyIdentity) (count : I32) :
    ProxyIdentity.fixed_count identity
      ⦃ fixed => (fixed.getD count).val = fragmentsNamed (identityValue identity) count.val ⦄ := by
  cases identity <;> simp [ProxyIdentity.fixed_count, WP.spec_ok, fragmentsNamed, identityValue]

/-- `identityOf`: the representation that is written, for every number of fragments. -/
theorem of_fragments_refines (fragments : Usize) (isWholeArray : Bool) :
    ProxyIdentity.of_fragments fragments isWholeArray
      ⦃ identity => identityValue identity = identityOf fragments.val isWholeArray ⦄ := by
  unfold ProxyIdentity.of_fragments
  split
  · rename_i h
    simp [WP.spec_ok, identityOf, identityValue, h]
  · rename_i h
    cases isWholeArray <;> simp [WP.spec_ok, identityOf, identityValue, h]
  · rename_i h
    simp [WP.spec_ok, identityOf, identityValue, h]
  · rename_i h0 h1 h2
    have hMany : (fragments.val : Int) > 2 := by scalar_tac
    simp only [WP.spec_ok, identityOf, identityValue, hMany, ite_true]

/-- The reader of the written identity reads as many fragments as there are, and one empty fragment
for an empty byte string. -/
theorem written_identity_names_every_fragment (fragments : Usize) (isWholeArray : Bool) :
    ∃ identity, ProxyIdentity.of_fragments fragments isWholeArray = ok identity ∧
      fragmentsNamed (identityValue identity) fragments.val = max 1 (fragments.val : Int) := by
  have hRefines := of_fragments_refines fragments isWholeArray
  obtain ⟨identity, hIdentity⟩ :
      ∃ identity, ProxyIdentity.of_fragments fragments isWholeArray = ok identity := by
    unfold ProxyIdentity.of_fragments
    split
    · exact ⟨_, rfl⟩
    · cases isWholeArray <;> exact ⟨_, rfl⟩
    · exact ⟨_, rfl⟩
    · exact ⟨_, rfl⟩
  have hValue : identityValue identity = identityOf fragments.val isWholeArray := by
    simpa [hIdentity, WP.spec_ok] using hRefines
  refine ⟨identity, hIdentity, ?_⟩
  rw [hValue]
  unfold identityOf fragmentsNamed
  split
  · simp only [ite_true]
    scalar_tac
  · split
    · simp
      scalar_tac
    · split <;> simp <;> scalar_tac

/-- A signed integer that is not negative keeps its value as an unsigned one. -/
theorem unsigned_value (x : I32) (hx : 0 ≤ x.val) : ((⟨x.bv⟩ : U32).val : Int) = x.val := by
  change ((x.bv.toNat : Nat) : Int) = x.bv.toInt
  have hx' : 0 ≤ x.bv.toInt := hx
  rw [BitVec.toInt_eq_toNat_cond] at hx' ⊢
  split
  · rfl
  · rename_i h
    simp only [h, ite_false] at hx'
    have := x.bv.isLt
    scalar_tac

/-- An unsigned integer up to the largest `i32` keeps its value as a signed one. -/
theorem signed_value (x : U32) (hx : (x.val : Int) ≤ largestLength) :
    (⟨x.bv⟩ : I32).val = (x.val : Int) := by
  change x.bv.toInt = ((x.bv.toNat : Nat) : Int)
  have hx' : ((x.bv.toNat : Nat) : Int) ≤ 2147483647 := hx
  rw [BitVec.toInt_eq_toNat_cond]
  split
  · rfl
  · rename_i h
    scalar_tac

/-- `lengthAnswer`: the answer to every length, and a complete fragment has exactly that length. -/
theorem length_verdict_refines (length : I32) (remaining : Usize) :
    FragmentLengthVerdict.decide length remaining
      ⦃ verdict => answerFrom verdict = lengthAnswer length.val remaining.val ∧
        ∀ taken, verdict = .Complete taken → (taken.val : Int) = length.val ⦄ := by
  unfold FragmentLengthVerdict.decide
  split
  · have hNegative : length.val < 0 := by scalar_tac
    simp [WP.spec_ok, answerFrom, lengthAnswer, hNegative]
  · have hSigned : ¬ length.val < 0 := by scalar_tac
    have hValue := unsigned_value length (by scalar_tac)
    simp only [core.num.I32.cast_unsigned, lift, Aeneas.Std.bind_ok]
    have hCast := UScalar.cast_val_mod_pow_greater_numBits_eq .Usize (⟨length.bv⟩ : U32) (by simp)
    split
    · have hInside : ¬ length.val > (remaining.val : Int) := by scalar_tac
      refine WP.spec_ok _ |>.mpr ⟨by simp [answerFrom, lengthAnswer, hSigned, hInside], ?_⟩
      intro taken hTaken
      cases hTaken
      scalar_tac
    · have hPast : length.val > (remaining.val : Int) := by scalar_tac
      simp [WP.spec_ok, answerFrom, lengthAnswer, hSigned, hPast]

/-- `negativeLengthRefused`: a negative length is refused, however many bytes there are. -/
theorem negative_length_is_refused (length : I32) (remaining : Usize) :
    FragmentLengthVerdict.decide length remaining
      ⦃ verdict => verdict = .Negative ↔ length.val < 0 ⦄ := by
  apply WP.spec_mono (length_verdict_refines length remaining)
  rintro verdict ⟨hAnswer, -⟩
  unfold lengthAnswer at hAnswer
  by_cases hNegative : length.val < 0
  · simp only [hNegative, ite_true] at hAnswer
    cases verdict <;> simp [answerFrom, hNegative] at hAnswer ⊢
  · simp only [hNegative, ite_false] at hAnswer
    cases verdict with
    | Complete _ => simp [hNegative]
    | EndOfStream => simp [hNegative]
    | Negative =>
      by_cases hPast : length.val > (remaining.val : Int) <;> simp [answerFrom, hPast] at hAnswer

/-- `everyByteRestored`: bytes behind a complete fragment change nothing. -/
theorem left_over_bytes_change_nothing (length : I32) (remaining more : Usize) (taken : Usize)
    (hTaken : FragmentLengthVerdict.decide length remaining = ok (.Complete taken))
    (hMore : remaining.val ≤ more.val) :
    FragmentLengthVerdict.decide length more = ok (.Complete taken) := by
  unfold FragmentLengthVerdict.decide at hTaken ⊢
  split at hTaken
  · simp at hTaken
  · rename_i hSigned
    simp only [hSigned, ite_false]
    simp only [core.num.I32.cast_unsigned, lift, Aeneas.Std.bind_ok] at hTaken ⊢
    split at hTaken
    · have hInside : UScalar.cast .Usize (⟨length.bv⟩ : U32) ≤ more := by scalar_tac
      simp only [hInside, ite_true]
      exact hTaken
    · simp at hTaken

/-- `isRefused`: a fragment is refused exactly when it is the empty first one of three or more, and
kept exactly when it holds a byte. -/
theorem fragment_verdict_refines (count index : I32) (length : Usize) :
    FragmentVerdict.decide count index length
      ⦃ verdict => (verdict = .Refuse ↔ index.val = 0 ∧ isRefused count.val length.val) ∧
        (verdict = .Keep ↔ 0 < length.val) ⦄ := by
  unfold FragmentVerdict.decide isRefused
  split
  · have hBytes : 0 < length.val := by scalar_tac
    simp only [WP.spec_ok]
    refine ⟨⟨fun h => by simp at h, fun h => ?_⟩, by simp [hBytes]⟩
    scalar_tac
  · have hEmpty : length.val = 0 := by scalar_tac
    split
    · have hMany : count.val > 2 := by scalar_tac
      split
      · rename_i hFirst
        simp [WP.spec_ok, hFirst, hEmpty, hMany]
      · have hLater : index.val ≠ 0 := by scalar_tac
        simp [WP.spec_ok, hEmpty, hLater]
    · have hFew : ¬ count.val > 2 := by scalar_tac
      simp only [WP.spec_ok]
      refine ⟨⟨fun h => by simp at h, fun h => absurd h.2.1 hFew⟩, fun h => by simp at h, fun h => ?_⟩
      scalar_tac

/-- `onlyEmptyFirstRefused`: an empty fragment behind the first, or one of two at most, is left out. -/
theorem other_empty_fragment_is_left_out (count index : I32) (length : Usize)
    (hEmpty : length.val = 0) (hOther : index.val ≠ 0 ∨ count.val ≤ 2) :
    FragmentVerdict.decide count index length ⦃ verdict => verdict = .LeaveOut ⦄ := by
  apply WP.spec_mono (fragment_verdict_refines count index length)
  rintro verdict ⟨hRefuse, hKeep⟩
  cases verdict
  · have := hKeep.mp rfl
    scalar_tac
  · rfl
  · obtain ⟨hFirst, hMany, -⟩ := hRefuse.mp rfl
    rcases hOther with h | h
    · exact absurd hFirst h
    · scalar_tac

/-- A length is written as itself up to `LARGEST_LENGTH`, and is refused past it. -/
theorem written_length_refines (length : Usize) :
    WrittenLengthVerdict.decide length
      ⦃ verdict => (verdict = .Overflow ↔ largestLength < (length.val : Int)) ∧
        ∀ written, verdict = .Fits written → written.val = (length.val : Int) ⦄ := by
  unfold WrittenLengthVerdict.decide
  simp only [core.num.I32.cast_unsigned, core.num.U32.cast_signed, lift, Aeneas.Std.bind_ok]
  have hLargest : core.num.I32.MAX.val = largestLength := by
    simp [core.num.I32.MAX, I32.rMax, largestLength]
  have hMax := unsigned_value core.num.I32.MAX (by rw [hLargest]; simp [largestLength])
  have hMaxCast :=
    UScalar.cast_val_mod_pow_greater_numBits_eq .Usize (⟨core.num.I32.MAX.bv⟩ : U32) (by simp)
  split
  · have hFits : (length.val : Int) ≤ largestLength := by scalar_tac
    have hCast : (UScalar.cast .U32 length).val = length.val := by
      apply UScalar.cast_val_mod_pow_of_inBounds_eq
      unfold largestLength at hFits
      scalar_tac
    have hSigned := signed_value (UScalar.cast .U32 length) (by rw [hCast]; exact hFits)
    simp only [WP.spec_ok]
    refine ⟨⟨fun h => by simp at h, fun h => by scalar_tac⟩, ?_⟩
    intro written hWritten
    cases hWritten
    rw [hSigned, hCast]
  · have hPast : largestLength < (length.val : Int) := by scalar_tac
    simp [WP.spec_ok, hPast]

/-- Round trip of a fragment: a written length is read as itself whenever its bytes are there. -/
theorem written_length_is_read_back (length remaining : Usize) (written : I32)
    (hWritten : WrittenLengthVerdict.decide length = ok (.Fits written))
    (hThere : length.val ≤ remaining.val) :
    FragmentLengthVerdict.decide written remaining ⦃ verdict => verdict = .Complete length ⦄ := by
  have hValue : written.val = (length.val : Int) := by
    have h := written_length_refines length
    rw [hWritten] at h
    exact (WP.spec_ok _ |>.mp h).2 written rfl
  apply WP.spec_mono (length_verdict_refines written remaining)
  rintro verdict ⟨hAnswer, hTaken⟩
  have hSigned : ¬ written.val < 0 := by scalar_tac
  have hInside : ¬ written.val > (remaining.val : Int) := by scalar_tac
  simp only [lengthAnswer, hSigned, hInside, ite_false] at hAnswer
  cases verdict with
  | Complete taken =>
    have h := hTaken taken rfl
    congr 1
    scalar_tac
  | Negative => simp [answerFrom] at hAnswer
  | EndOfStream => simp [answerFrom] at hAnswer

end ByteStringProxy.Proofs
