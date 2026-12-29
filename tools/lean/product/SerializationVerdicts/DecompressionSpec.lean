import Mathlib.Logic.Function.Iterate

/-!
The rules of `crates/actor/kernel/specs/interface/decompression_contract.qnt` over lists of bytes. Lines are of
Pekko v2.0.0, `actor/src/main/scala/org/apache/pekko/serialization/Decompression.scala`. The format is that of
RFC 1952, which the `GZIPInputStream` of `:61` reads.
-/

namespace SerializationVerdicts.DecompressionSpec

/-- `exceeds`, the condition of `:69`. -/
def exceeds (max : Int) (total : Nat) : Prop := 0 ≤ max ∧ max < total

instance (max : Int) (total : Nat) : Decidable (exceeds max total) :=
  inferInstanceAs (Decidable (_ ∧ _))

/-- `counted`, the loop of `:66-77` over the sizes of its chunks. There is no total once one is too large. -/
def counted (max : Int) : Nat → List Nat → Option Nat
  | total, [] => some total
  | total, n :: rest => if exceeds max (total + n) then none else counted max (total + n) rest

/-- One bit of the CRC-32 of RFC 1952 section 8: division by its polynomial, lowest bit first. -/
def crcBit (register : Nat) : Nat :=
  if register % 2 = 1 then (register / 2) ^^^ 0xEDB88320 else register / 2

def crcByte (register byte : Nat) : Nat := crcBit^[8] (register ^^^ byte)

/-- The register after `bytes`, which starts with all of its 32 bits set. -/
def crcRegister (bytes : List Nat) : Nat := bytes.foldl crcByte 0xFFFFFFFF

/-- CRC-32 is the ones' complement of the register. -/
def crc32 (bytes : List Nat) : Nat := 0xFFFFFFFF - crcRegister bytes

/-- The least significant byte comes first (RFC 1952 section 2.1). -/
def littleEndian : List Nat → Nat
  | [] => 0
  | byte :: rest => byte + 256 * littleEndian rest

inductive Trailer where
  | valid
  | truncated
  | mismatch
  deriving DecidableEq

/-- `trailerOutcome` for the bytes behind the deflate data: CRC32 and then ISIZE, the length modulo `2 ^ 32`. -/
def trailer (bytes : List Nat) (checksum length : Nat) : Trailer :=
  if bytes.length < 4 then .truncated
  else if littleEndian (bytes.take 4) ≠ checksum then .mismatch
  else if bytes.length < 8 then .truncated
  else if littleEndian ((bytes.drop 4).take 4) ≠ length % 2 ^ 32 then .mismatch
  else .valid

inductive Header where
  | complete (length : Nat)
  | truncated
  | notGzip
  | unsupportedMethod
  | checksumMismatch
  deriving DecidableEq

/-- What is left behind FEXTRA: a length of two bytes, and as many bytes. -/
def afterExtra (present : Bool) (rest : List Nat) : Option (List Nat) :=
  if present then
    match rest with
    | low :: high :: rest =>
      if rest.length < littleEndian [low, high] then none else some (rest.drop (littleEndian [low, high]))
    | _ => none
  else some rest

/-- What is left behind FNAME or FCOMMENT: a text that a zero byte ends. -/
def afterText (present : Bool) (rest : List Nat) : Option (List Nat) :=
  if present then
    match rest.dropWhile (· ≠ 0) with
    | _ :: rest => some rest
    | [] => none
  else some rest

/-- The length of the header, whose last field is the lower half of the CRC-32 of all that comes before it. -/
def headerEnd (present : Bool) (bytes rest : List Nat) : Header :=
  let read := bytes.length - rest.length
  if present then
    match rest with
    | low :: high :: _ =>
      if littleEndian [low, high] = crc32 (bytes.take read) % 2 ^ 16 then .complete (read + 2)
      else .checksumMismatch
    | _ => .truncated
  else .complete read

/-- `headerOutcome` for the bytes at the start of a member (RFC 1952 section 2.3). FLG has the bits
FHCRC = 1, FEXTRA = 2, FNAME = 3 and FCOMMENT = 4; the others are ignored. -/
def header (bytes : List Nat) : Header :=
  match bytes with
  | id1 :: id2 :: rest =>
    if id1 = 0x1F ∧ id2 = 0x8B then
      match rest with
      | [] => .truncated
      | method :: rest =>
        if method = 8 then
          match rest with
          | flags :: _ :: _ :: _ :: _ :: _ :: _ :: rest =>
            match ((afterExtra (flags.testBit 2) rest).bind (afterText (flags.testBit 3))).bind
                (afterText (flags.testBit 4)) with
            | some rest => headerEnd (flags.testBit 1) bytes rest
            | none => .truncated
          | _ => .truncated
        else .unsupportedMethod
    else .notGzip
  | _ => .truncated

/-- `enteredRest` for the bytes behind a trailer. The fixed parts of a member alone take 18 bytes. -/
def following (bytes : List Nat) : Option Nat :=
  if bytes.length ≤ 18 then none
  else match header bytes with
    | .complete length => some length
    | _ => none

end SerializationVerdicts.DecompressionSpec
