-- SPDX-License-Identifier: Apache-2.0
import Mathlib.Data.List.DropRight

/-! The texts that `include url()` takes, stated on lists of byte values without the extracted Rust.

`HOCON.md` "Include syntax" of config 1.4.9 leaves the text to `java.net.URL`. The rules here are those of
`crates/config/kernel/tests/config_include_test.rs` (`an_include_of_an_invalid_url_is_refused`). -/

namespace UrlSpec

/-- What a text is. The grammar of the address itself belongs to `core::net::Ipv6Addr`. -/
inductive Verdict where
  | refused
  | accepted
  | acceptedIfIpv6 (address : List Nat)

def blank (byte : Nat) : Bool := byte ≤ 32

/-- The text without the blanks around it. -/
def trim (text : List Nat) : List Nat := (text.dropWhile blank).rdropWhile blank

/-- What stands before and after the first `byte`. -/
def splitFirst (byte : Nat) : List Nat → Option (List Nat × List Nat)
  | [] => none
  | head :: tail =>
    if head = byte then some ([], tail)
    else (splitFirst byte tail).map fun parts => (head :: parts.1, parts.2)

/-- What stands after the last `byte`, or the whole text. -/
def afterLast (byte : Nat) (text : List Nat) : List Nat := text.rtakeWhile (· ≠ byte)

/-- What stands before the first `/!` of a reversed text, in the order of the text. -/
def beforeEntryReversed : List Nat → Option (List Nat)
  | [] => none
  | last :: before =>
    if last = 47 ∧ before.head? = some 33 then some before.tail.reverse
    else beforeEntryReversed before

/-- What stands before the last `!/`. -/
def beforeEntry (text : List Nat) : Option (List Nat) := beforeEntryReversed text.reverse

def lower (byte : Nat) : Nat := if 65 ≤ byte ∧ byte ≤ 90 then byte + 32 else byte

/-- Whether the text is `word` in any case. -/
def IsWord (word : String) (text : List Nat) : Prop :=
  text.map lower = word.toList.map Char.toNat

instance (word : String) (text : List Nat) : Decidable (IsWord word text) :=
  inferInstanceAs (Decidable (_ = _))

def value (digits : List Nat) : Nat := digits.foldl (fun sum digit => sum * 10 + (digit - 48)) 0

/-- One or more decimal digits with a value up to `max`. -/
def Number (digits : List Nat) (max : Nat) : Prop :=
  digits ≠ [] ∧ (∀ digit ∈ digits, 48 ≤ digit ∧ digit ≤ 57) ∧ value digits ≤ max

/-- Empty, or the text of an integer from -1 to 2^31 - 1 with an optional sign. -/
def Port (text : List Nat) : Prop :=
  text = [] ∨ Number text (2 ^ 31 - 1) ∨ (∃ digits, text = 43 :: digits ∧ Number digits (2 ^ 31 - 1)) ∨
    ∃ digits, text = 45 :: digits ∧ Number digits 1

/-- `/`, `?` or `#`, which end an authority. -/
def endsAuthority (byte : Nat) : Bool := byte = 47 ∨ byte = 63 ∨ byte = 35

open Classical in
/-- `[address%zone]:port` or `host:port`, where the port and its colon may be missing. -/
noncomputable def hostAndPort (text : List Nat) : Verdict :=
  if text.head? = some 91 then
    match splitFirst 93 text.tail with
    | none => .refused
    | some (address, after) =>
      if after = [] ∨ ∃ port, after = 58 :: port ∧ Port port then
        .acceptedIfIpv6 (address.takeWhile (· ≠ 37))
      else .refused
  else
    match splitFirst 58 text with
    | none => .accepted
    | some (_, port) => if Port port then .accepted else .refused

/-- What follows the protocol: without `//` there is no authority that could be wrong. -/
noncomputable def afterProtocol (text : List Nat) : Verdict :=
  if text.take 2 = [47, 47] then
    hostAndPort (afterLast 64 ((text.drop 2).takeWhile fun byte => !endsAuthority byte))
  else .accepted

/-- The text without one `url:` in front. -/
def withoutPrefix (text : List Nat) : List Nat :=
  match splitFirst 58 text with
  | none => text
  | some (first, rest) => if IsWord "url" first then rest else text

/-- The URL of the archive in `jar:<url>!/<entry>`. -/
def archive (text : List Nat) : Option (List Nat) :=
  match splitFirst 58 (withoutPrefix text) with
  | none => none
  | some (protocol, rest) => if IsWord "jar" protocol then beforeEntry rest else none

def HasAuthority (protocol : List Nat) : Prop :=
  ∃ word ∈ ["http", "https", "ftp", "file", "jrt", "jmod"], IsWord word protocol

open Classical in
/-- A URL that names no archive. -/
noncomputable def plain (text : List Nat) : Verdict :=
  match splitFirst 58 (withoutPrefix text) with
  | none => .refused
  | some (protocol, rest) =>
    if IsWord "mailto" protocol then if rest = [] then .refused else .accepted
    else if HasAuthority protocol then afterProtocol rest
    else .refused

theorem splitFirst_length {byte : Nat} {text first rest : List Nat}
    (h : splitFirst byte text = some (first, rest)) : rest.length < text.length := by
  induction text generalizing first with
  | nil => simp [splitFirst] at h
  | cons head tail ih =>
    simp only [splitFirst] at h
    split at h
    · simp_all
    · simp only [Option.map_eq_some_iff, Prod.mk.injEq] at h
      obtain ⟨⟨first', rest'⟩, h1, -, h3⟩ := h
      simp only at h3
      subst h3
      have := ih h1
      simp only [List.length_cons]
      exact Nat.lt_succ_of_lt this

theorem beforeEntryReversed_length {text found : List Nat}
    (h : beforeEntryReversed text = some found) : found.length ≤ text.length := by
  induction text with
  | nil => simp [beforeEntryReversed] at h
  | cons last before ih =>
    simp only [beforeEntryReversed] at h
    split at h
    · simp only [Option.some.injEq] at h
      subst h
      simp only [List.length_reverse, List.length_tail, List.length_cons]
      exact Nat.le_trans (Nat.sub_le _ _) (Nat.le_succ _)
    · exact Nat.le_succ_of_le (ih h)

theorem withoutPrefix_length (text : List Nat) : (withoutPrefix text).length ≤ text.length := by
  unfold withoutPrefix
  split
  · exact Nat.le_refl _
  · rename_i h
    split
    · exact Nat.le_of_lt (splitFirst_length h)
    · exact Nat.le_refl _

theorem archive_length {text inner : List Nat} (h : archive text = some inner) :
    inner.length < text.length := by
  unfold archive at h
  split at h
  · simp at h
  · rename_i hs
    split at h
    · have h1 := beforeEntryReversed_length h
      rw [List.length_reverse] at h1
      exact Nat.lt_of_le_of_lt h1 (Nat.lt_of_lt_of_le (splitFirst_length hs) (withoutPrefix_length text))
    · simp at h

/-- A URL without blanks around it. A `jar:` URL is as good as the URL of its archive. -/
noncomputable def url (text : List Nat) : Verdict :=
  match _h : archive text with
  | some inner => url inner
  | none => plain text
termination_by text.length
decreasing_by exact archive_length (by assumption)

/-- What a whole text is. -/
noncomputable def judge (text : List Nat) : Verdict := url (trim text)

end UrlSpec
