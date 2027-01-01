/-
What the judgments of `fraktor_remote_domain::tls` have to answer, stated without the extracted code.

| source | here |
|---|---|
| `shares` and `refuses` of `remote_peer_subject_verifier_contract.qnt`, `SessionVerifier.scala:59-78` | `Share` |
| `X509Readers.scala:33-36` over the type names of RFC 2253, 2.3, and the order of the values that Temurin 26.0.2 and 27 show | `typeNames`, `order`, `IsCommonName` |
| `CommonName` in `remote_peer_subject_verifier_contract.qnt`, `X509Readers.scala:32-36`, Unicode §3.4 D76 | `IsScalar`, `IsUniversalString`, `HasText` |
| X.690 (2021), 8.1.2, 8.1.3 and 10.1 | `number`, `IsLength`, `IsElement` |

Apache Pekko v2.0.0, `remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/`.
-/
import Mathlib.Data.List.Basic
import Mathlib.Data.List.Lex

namespace RemoteTls.Spec

/-- `mySubjectNames.exists(peerSubjectNames)` (`SessionVerifier.scala:67`): one name is in both sets. -/
def Share (own peer : List (List Nat)) : Prop := ∃ name, name ∈ own ∧ name ∈ peer

/-- The attribute types that have a name in RFC 2253, 2.3, by the content of their object identifiers in DER. -/
def typeNames : List (List Nat × String) :=
  [([0x55, 4, 3], "CN"), ([0x55, 4, 7], "L"), ([0x55, 4, 8], "ST"), ([0x55, 4, 10], "O"), ([0x55, 4, 11], "OU"),
    ([0x55, 4, 6], "C"), ([0x55, 4, 9], "STREET"),
    ([9, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, 25], "DC"),
    ([9, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, 1], "UID")]

/-- How the type sorts against `CN`. A type without a name is written in digits (RFC 2253, 2.3), and every digit
sorts before every letter. -/
def order (identifier : List Nat) : Ordering :=
  match typeNames.lookup identifier with
  | some name => compare name "CN"
  | none => .lt

/-- `getRdns.collectFirst { case attr if attr.getType == "CN" => attr.getValue }` on one relative distinguished name
(`X509Readers.scala:33-36`), over how the type of each attribute sorts against `CN` and the code units that its value
sorts by. `Rdn.getType` tells the type that sorts first. `Rdn.getValue` tells a value of this type: none of the others
is less in the lexicographic order of the code units, and those in front of it are greater. -/
def IsCommonName (attributes : List (Ordering × List Nat)) (place : Nat) : Prop :=
  (∀ entry ∈ attributes, entry.1 ≠ .lt) ∧
    ∃ key, attributes[place]? = some (.eq, key) ∧
      ∀ other value, attributes[other]? = some (.eq, value) → key ≤ value ∧ (other < place → key < value)

/-- A Unicode scalar value (Unicode Standard, §3.4, D76). -/
def IsScalar (n : Nat) : Prop := n < 0xD800 ∨ 0xE000 ≤ n ∧ n ≤ 0x10FFFF

/-- Each character of a UniversalString occupies four octets, most significant first (X.690, 8.23).
The empty string is valid. No partial character can contribute text. -/
def IsUniversalString : List (BitVec 8) → Prop
  | [] => True
  | a :: b :: c :: d :: rest => IsScalar (a ++ b ++ c ++ d).toNat ∧ IsUniversalString rest
  | _ => False

/-- The first CN contributes a name to `subjectNames` exactly for the text forms observed through
`X509Readers.scala:32-36`. UTF8String and BMPString allow replacement characters. -/
def HasText (tag : Nat) (bytes : List (BitVec 8)) : Prop :=
  tag ∈ [12, 19, 20, 22, 27, 30] ∨ tag = 28 ∧ IsUniversalString bytes

/-- The number that these digits spell in base 256, the most significant one first. -/
def number (digits : List Nat) : Nat := digits.foldl (fun value digit => value * 256 + digit) 0

/-- `octets` are the length octets of `length` in DER with at most four digits: the short form below 128
(X.690, 8.1.3.4), and else the long form (8.1.3.5) with the fewest octets (10.1). -/
def IsLength (octets : List Nat) (length : Nat) : Prop :=
  (length < 128 ∧ octets = [length]) ∨
    (128 ≤ length ∧ ∃ digits, octets = (128 + digits.length) :: digits ∧ digits.length ≤ 4 ∧
      digits.head? ≠ some 0 ∧ number digits = length)

/-- `bytes` start with an element of one identifier octet `tag` whose content is `bytes[start, stop)`.
A tag number of 31 announces more identifier octets (X.690, 8.1.2.4). -/
def IsElement (bytes : List Nat) (tag start stop : Nat) : Prop :=
  ∃ octets content rest, bytes = tag :: octets ++ content ++ rest ∧ tag % 32 ≠ 31 ∧
    IsLength octets content.length ∧ start = 1 + octets.length ∧ stop = start + content.length

end RemoteTls.Spec
