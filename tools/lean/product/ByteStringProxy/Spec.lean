import Aeneas
/-
The decisions on a serialized byte string, translated from the Quint contract
`crates/actor/kernel/specs/interface/byte_string_serialization_proxy_contract.qnt`, which cites Pekko
v2.0.0 at each declaration. Every definition has the name it has there. Identities, lengths and counts
are integers here, so a negative one is itself and no sum wraps around.
-/

namespace ByteStringProxy.Spec

/-- What the bytes read so far answer. -/
inductive Answer where
  | reading
  | endOfStream
  | negativeLength
  deriving DecidableEq

/-- `isKnown`: the four identities of `util/ByteString.scala:2165-2172`. -/
def isKnown (identity : Int) : Prop :=
  identity = 0 ∨ identity = 1 ∨ identity = 2 ∨ identity = 3

/-- `fragmentsNamed`: how many fragments follow (`util/ByteString.scala:1049-1110`). -/
def fragmentsNamed (identity count : Int) : Int :=
  if identity = 2 then count else if identity = 3 then 2 else 1

/-- `lengthAnswer`: the answer to a length in front of a fragment (`util/ByteString.scala:172-177`). -/
def lengthAnswer (len remaining : Int) : Answer :=
  if len < 0 then .negativeLength else if len > remaining then .endOfStream else .reading

/-- `isRefused`: three or more fragments, the first of them empty (`util/ByteString.scala:1545-1546`). -/
def isRefused (number first : Int) : Prop := number > 2 ∧ first = 0

/-- `identityOf`: the identity that is written (`util/ByteString.scala:948-962`). -/
def identityOf (fragments : Int) (isWholeArray : Bool) : Int :=
  if fragments > 2 then 2
  else if fragments = 2 then 3
  else if fragments = 1 ∧ isWholeArray = false then 0
  else 1

/-- The `Byte` that Pekko reads where the kernel reads a `u8`. -/
def signedByte (byte : Nat) : Int := if byte < 128 then byte else (byte : Int) - 256

/-- `Int.MaxValue`, the constant `LARGEST_LENGTH`. -/
def largestLength : Int := 2147483647

end ByteStringProxy.Spec
