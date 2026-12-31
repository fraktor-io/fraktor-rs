/-
Proofs about `crates/actor/domain/src/dns/tcp_frame/` against `Spec.lean`, which translates
`TcpDnsClient.scala` of Pekko v2.0.0. `after_refines` is `withPieces` of
`crates/actor/kernel/specs/interface/tcp_dns_client_contract.qnt` for bytes.

Every theorem holds for every length, for both bytes of a prefix, and for all bytes that have come. So no
operation panics.
-/
import DnsTcpFrame.Funs
import DnsTcpFrame.Spec

namespace DnsTcpFrame.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DnsTcpFrame.Spec
open dns.tcp_frame.frame_step dns.tcp_frame.length_prefix

/-- The unsigned values of the two bytes of a prefix, in the order of the wire. -/
def wire (prefix_ : LengthPrefix) : List Nat := [prefix_.high.val, prefix_.low.val]

/-- The prefix that the client reads from the bytes that have come. -/
def prefixOf : List U8 → Option LengthPrefix
  | high :: low :: _ => some { high, low }
  | _ => none

/-- What a step says about the bytes that have come: the ones that the response is read from, and the ones
that the client tells itself. -/
def outcome (data : List U8) : FrameStep → Option (List Nat × Option (List Nat))
  | .WaitForMore => none
  | .Answer => some ((data.drop 2).map (·.val), none)
  | .AnswerAndGoOn next => some ((data.drop 2).map (·.val), some ((data.drop next.val).map (·.val)))

private theorem byte_mask (n : Nat) : n &&& 0xFF = n % 256 := Nat.and_two_pow_sub_one_eq_mod n 8

private theorem byte_lt (b : U8) : b.val < 256 := by scalar_tac

/-- Two bytes make the number that has them as its digits. -/
theorem decode_digits (high low : U8) : decodeLength high.val low.val = high.val * 256 + low.val := by
  have hHigh := byte_lt high
  have hLow := byte_lt low
  have hOr : high.val <<< 8 ||| low.val = high.val * 256 + low.val := by
    rw [← Nat.shiftLeft_add_eq_or_of_lt (by simpa using hLow), Nat.shiftLeft_eq]
  unfold decodeLength
  rw [hOr, show (0xFFFF : Nat) = 2 ^ 16 - 1 from rfl, Nat.and_two_pow_sub_one_eq_mod]
  exact Nat.mod_eq_of_lt (by scalar_tac)

/- The two bytes of any length, also of one that is too great for them (`TcpDnsClient.scala:107-108`). -/
theorem of_length_refines (length : Usize) :
    LengthPrefix.of_length length ⦃ made => wire made = encodeLength length.val ⦄ := by
  unfold LengthPrefix.of_length
  step as ⟨quotient, hQuotient⟩
  step as ⟨high, hHigh⟩
  step as ⟨highByte, hHighByte⟩
  step as ⟨low, hLow⟩
  simp [lift, WP.spec_ok, wire, encodeLength, byte_mask, hHighByte, hHigh, hLow, hQuotient,
    Nat.shiftRight_eq_div_pow]

/- The length that any two bytes stand for (`TcpDnsClient.scala:110`). -/
theorem length_refines (prefix_ : LengthPrefix) :
    LengthPrefix.length prefix_ ⦃ length => length.val = decodeLength prefix_.high.val prefix_.low.val ⦄ := by
  have hHigh := byte_lt prefix_.high
  have hLow := byte_lt prefix_.low
  rw [decode_digits]
  unfold LengthPrefix.length
  simp only [lift, bind_ok]
  step as ⟨shifted, hShifted⟩
  step as ⟨sum, hSum⟩
  simp_all

/- Every length that two bytes can hold comes back, and a greater one loses its upper bits
   (`TcpDnsClientSpec.scala:32-38`). -/
theorem round_trip (length : Usize) :
    (do let made ← LengthPrefix.of_length length; LengthPrefix.length made)
      ⦃ read => read.val = length.val % 65536 ⦄ := by
  apply WP.spec_bind (of_length_refines length)
  intro made hMade
  apply WP.spec_mono (length_refines made)
  intro read hRead
  simp only [wire, encodeLength, byte_mask, List.cons.injEq, and_true] at hMade
  rw [hRead, decode_digits, hMade.1, hMade.2, Nat.shiftRight_eq_div_pow]
  scalar_tac

/- The bytes of a prefix are the two that it was made of, the larger one first
   (`TcpDnsClientSpec.scala:40-54`). -/
theorem bytes_refine (high low : U8) :
    (do let made ← LengthPrefix.new high low; LengthPrefix.bytes made) ⦃ bytes => bytes.val = [high, low] ⦄ := by
  simp [LengthPrefix.new, LengthPrefix.bytes, WP.spec_ok, Array.make]

/- For all bytes that have come, the client keeps them, reads the response behind the prefix, or also tells
   itself what follows it, as Pekko does (`TcpDnsClient.scala:65-82`). -/
theorem after_refines (data : List U8) (buffered : Usize) (hLength : data.length = buffered.val) :
    FrameStep.after buffered (prefixOf data)
      ⦃ step => outcome data step = received (data.map (·.val)) ⦄ := by
  rcases data with _ | ⟨high, _ | ⟨low, rest⟩⟩
  · simp [FrameStep.after, prefixOf, outcome, received, WP.spec_ok]
  · simp [FrameStep.after, prefixOf, outcome, received, WP.spec_ok]
  · simp only [List.length_cons] at hLength
    have hSize : LengthPrefix.SIZE.val = 2 := by simp [LengthPrefix.SIZE]
    have hHigh := byte_lt high
    have hLow := byte_lt low
    unfold FrameStep.after
    simp only [prefixOf]
    apply WP.spec_bind (length_refines _)
    intro length hRead
    have hDigits := decode_digits high low
    step as ⟨last, hLast⟩
    simp only [received, List.map_cons, List.length_map]
    split
    · have : rest.length < decodeLength high.val low.val := by scalar_tac
      simp [WP.spec_ok, outcome, this]
    · split
      · have hEqual : rest.length = decodeLength high.val low.val := by scalar_tac
        simp [WP.spec_ok, outcome, hEqual]
      · have hMore : decodeLength high.val low.val < rest.length := by scalar_tac
        have hDrop : last.val = decodeLength high.val low.val + 2 := by scalar_tac
        simp [WP.spec_ok, outcome, hMore, Nat.not_lt.mpr (Nat.le_of_lt hMore), hDrop]

/- What the client tells itself is shorter than what it had, so it comes to an end, and it is not empty
   (`TcpDnsClient.scala:78-80`). -/
theorem rest_is_shorter (buffered next : Usize) (found : Option LengthPrefix)
    (hStep : FrameStep.after buffered found = ok (.AnswerAndGoOn next)) :
    2 ≤ next.val ∧ next.val < buffered.val := by
  rcases found with _ | found
  · simp [FrameStep.after] at hStep
  · have hSize : LengthPrefix.SIZE.val = 2 := by simp [LengthPrefix.SIZE]
    have hSpec : FrameStep.after buffered (some found)
        ⦃ step => ∀ n, step = .AnswerAndGoOn n → 2 ≤ n.val ∧ n.val < buffered.val ⦄ := by
      have hHigh := byte_lt found.high
      have hLow := byte_lt found.low
      have hDigits := decode_digits found.high found.low
      unfold FrameStep.after
      apply WP.spec_bind (length_refines _)
      intro length hRead
      step as ⟨last, hLast⟩
      split
      · simp [WP.spec_ok]
      · split
        · simp [WP.spec_ok]
        · simp only [WP.spec_ok, FrameStep.AnswerAndGoOn.injEq]
          rintro n rfl
          constructor <;> scalar_tac
    rw [hStep] at hSpec
    simp only [WP.spec_ok] at hSpec
    exact hSpec next rfl

end DnsTcpFrame.Proofs
