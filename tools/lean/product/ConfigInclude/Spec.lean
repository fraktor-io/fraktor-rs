-- SPDX-License-Identifier: Apache-2.0
import Mathlib.Data.List.DropRight

/-! The texts that `include url()` takes, stated on lists of byte values without the extracted Rust.

Lightbend `config` v1.4.9 reads the string in `url()` as a URL (`HOCON.md:926-928`), knows a valid URL by a
known protocol (`HOCON.md:1114-1115`), and refuses the include of an invalid one
(`ConfParserTest.scala:758-765`, `includeURLInvalid`).

The form of a URL comes from these public texts, cited at each rule:
- RFC 3986, section 3.2 (authority), 3.2.1 (user information), 3.2.2 (host), and 3.2.3 (port);
- the Javadoc of `java.net.URL` and `java.net.JarURLConnection` (Java SE 21);
- JEP 220, for the `jrt` scheme;
- RFC 3629, for the UTF-8 form of a character;
- RFC 4291, section 2.2, for the text of an IPv6 address, and RFC 4007, section 11.2, for its zone.

The Javadoc of `java.net.URL` calls the validation of a URL implementation dependent. A rule marked "observed" is
one that these texts do not settle. It states what `WireConfig.parseString` (`WireConfig.scala:81`) of Apache Pekko
v2.0.0 with `config` 1.4.9 answers, seen from outside on JDK 21, 25, and 26 (#3160). -/

namespace UrlSpec

/-- What a text is. -/
inductive Verdict where
  | refused
  | accepted

/-- Observed: the space and every control byte below it are blanks. -/
def blank (byte : Nat) : Bool := byte ≤ 32

/-- The text without the blanks around it. Observed: these blanks are not part of the URL. -/
def trim (text : List Nat) : List Nat := (text.dropWhile blank).rdropWhile blank

/-- What stands before and after the first `byte`. -/
def splitFirst (byte : Nat) : List Nat → Option (List Nat × List Nat)
  | [] => none
  | head :: tail =>
    if head = byte then some ([], tail)
    else (splitFirst byte tail).map fun parts => (head :: parts.1, parts.2)

/-- What stands before the first `#`. A fragment is no part of the resource (RFC 3986, section 3.5). Observed: a
`!/` in it names no entry of an archive. -/
def withoutFragment (text : List Nat) : List Nat := text.takeWhile (· ≠ 35)

/-- What stands before the first `/!` of a reversed text, in the order of the text. -/
def beforeEntryReversed : List Nat → Option (List Nat)
  | [] => none
  | last :: before =>
    if last = 47 ∧ before.head? = some 33 then some before.tail.reverse
    else beforeEntryReversed before

/-- What stands before the last `!/`. The Javadoc of `JarURLConnection` gives the form `jar:<url>!/{entry}`.
Observed: of several `!/` the last one is the delimiter. -/
def beforeEntry (text : List Nat) : Option (List Nat) := beforeEntryReversed text.reverse

def lower (byte : Nat) : Nat := if 65 ≤ byte ∧ byte ≤ 90 then byte + 32 else byte

/-- Whether the text is `word` in any case. -/
def IsWord (word : String) (text : List Nat) : Prop :=
  text.map lower = word.toList.map Char.toNat

instance (word : String) (text : List Nat) : Decidable (IsWord word text) :=
  inferInstanceAs (Decidable (_ = _))

/-- `10xxxxxx`, which every byte of a character after its first one is (RFC 3629, section 3). -/
def Continues (byte : Nat) : Prop := 128 ≤ byte ∧ byte ≤ 191

instance (byte : Nat) : Decidable (Continues byte) := inferInstanceAs (Decidable (_ ∧ _))

/-- The code point of the character of the Basic Multilingual Plane that starts with these bytes, and the number of
its bytes: `0xxxxxxx`, `110xxxxx 10xxxxxx`, or `1110xxxx 10xxxxxx 10xxxxxx`, where a longer form than needed is no
character (RFC 3629, section 3). A byte that starts no such character stands alone as the replacement character
U+FFFD, which no rule names. So does each byte of a character of another plane, because no rule names one. -/
def character (first second third : Nat) : Nat × Nat :=
  if first < 128 then (first, 1)
  else if 194 ≤ first ∧ first ≤ 223 ∧ Continues second then ((first - 192) * 64 + (second - 128), 2)
  else if 224 ≤ first ∧ first ≤ 239 ∧ Continues second ∧ Continues third ∧
      2048 ≤ (first - 224) * 4096 + (second - 128) * 64 + (third - 128) then
    ((first - 224) * 4096 + (second - 128) * 64 + (third - 128), 3)
  else (65533, 1)

/-- The code points of a text. The 0 in place of a missing byte continues no character. -/
def characters : List Nat → List Nat
  | [] => []
  | first :: rest =>
    let next := character first (rest.getD 0 0) (rest.getD 1 0)
    next.1 :: characters (rest.drop (next.2 - 1))
termination_by text => text.length
decreasing_by simp only [List.length_drop, List.length_cons]; exact Nat.lt_succ_of_le (Nat.sub_le _ _)

/-- Observed: the code points of the digit 0 in the 37 scripts of the Basic Multilingual Plane that have decimal
digits (Unicode general category `Nd`). The digits 1 to 9 follow each of them. -/
def zeros : List Nat :=
  [0x30, 0x660, 0x6f0, 0x7c0, 0x966, 0x9e6, 0xa66, 0xae6, 0xb66, 0xbe6, 0xc66, 0xce6, 0xd66, 0xde6, 0xe50, 0xed0,
    0xf20, 0x1040, 0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0, 0x1a80, 0x1a90, 0x1b50, 0x1bb0, 0x1c40, 0x1c50, 0xa620,
    0xa8d0, 0xa900, 0xa9d0, 0xa9f0, 0xaa50, 0xabf0, 0xff10]

/-- The value of a decimal digit. -/
def digit (code : Nat) : Option Nat :=
  (zeros.find? fun start => start ≤ code ∧ code ≤ start + 9).map (code - ·)

def value (digits : List Nat) : Nat :=
  digits.foldl (fun sum code => sum * 10 + (digit code).getD 0) 0

/-- One or more decimal digits with a value up to `max`. -/
def Number (text : List Nat) (max : Nat) : Prop :=
  text ≠ [] ∧ (∀ code ∈ characters text, (digit code).isSome) ∧ value (characters text) ≤ max

/-- Empty, or the text of an integer from -1 to 2^31 - 1 with an optional sign.

RFC 3986, section 3.2.3, has `port = *DIGIT`, so a port may be empty and may have leading zeros. The Javadoc of the
constructors of `java.net.URL` takes -1 for the default port, refuses every other negative number, and has the
port as an `int`, whose largest value is 2^31 - 1. Observed: the text of a URL may write that whole range, with a
sign `+` or `-` in front of the digits, and the digits may be those of any script. -/
def Port (text : List Nat) : Prop :=
  text = [] ∨ Number text (2 ^ 31 - 1) ∨ (∃ digits, text = 43 :: digits ∧ Number digits (2 ^ 31 - 1)) ∨
    ∃ digits, text = 45 :: digits ∧ Number digits 1

/-- `/`, `?` or `#`, which end an authority (RFC 3986, section 3.2). -/
def endsAuthority (byte : Nat) : Bool := byte = 47 ∨ byte = 63 ∨ byte = 35

/-- Observed: what no host without brackets has, which is a blank, a control character, one of these ASCII
delimiters, or one of the 17 characters that turn into a text with an ASCII delimiter under a compatibility
normalization. -/
def Delimiter (code : Nat) : Prop :=
  code ≤ 32 ∨ code = 127 ∨ code ∈ "\"<>:[\\]^`{|}".toList.map Char.toNat ∨
    code ∈ [0x2047, 0x2048, 0x2049, 0x2100, 0x2101, 0x2105, 0x2106, 0x2a74, 0xfe55, 0xfe56, 0xfe5f, 0xfe6b, 0xff03,
      0xff0f, 0xff1a, 0xff1f, 0xff20]

/-- The value of an ASCII digit of a base up to 16. RFC 4291, section 2.2, writes the digits above 9 as letters, and
RFC 4291, section 2.1, does not tell their case apart. -/
def figure (byte : Nat) : Option Nat :=
  if 48 ≤ byte ∧ byte ≤ 57 then some (byte - 48)
  else if 97 ≤ lower byte ∧ lower byte ≤ 102 then some (lower byte - 87)
  else none

/-- One or more ASCII digits of `base` with a value up to `max`. Leading zeros do not count. -/
def Numeral (base max : Nat) (text : List Nat) : Prop :=
  text ≠ [] ∧ (∀ byte ∈ text, ∃ value, figure byte = some value ∧ value < base) ∧
    text.foldl (fun sum byte => sum * base + (figure byte).getD 0) 0 ≤ max

/-- The hexadecimal value of 16 bits (RFC 4291, section 2.2, form 1). Observed: it may have more than four digits,
as long as the further ones are leading zeros. -/
def Group (text : List Nat) : Prop := Numeral 16 65535 text

/-- `count` decimal values of 8 bits with a dot between them. -/
def Octets : Nat → List Nat → Prop
  | 0, _ => False
  | 1, text => Numeral 10 255 text
  | count + 2, text => ∃ first rest, text = first ++ 46 :: rest ∧ Numeral 10 255 first ∧ Octets (count + 1) rest

/-- The `d.d.d.d` of RFC 4291, section 2.2, form 3. Observed: it has at most 15 characters, leading zeros included. -/
def Dotted (text : List Nat) : Prop := text.length ≤ 15 ∧ Octets 4 text

/-- Groups with a colon between them, which stand for `count` times 16 bits. A dotted part may be the last one if
`dotted` holds, and stands for two groups (RFC 4291, section 2.2, forms 1 and 3). -/
inductive Groups (dotted : Bool) : Nat → List Nat → Prop where
  | one (text : List Nat) : Group text → Groups dotted 1 text
  | octets (text : List Nat) : dotted = true → Dotted text → Groups dotted 2 text
  | more (count : Nat) (first rest : List Nat) :
      Group first → Groups dotted count rest → Groups dotted (count + 1) (first ++ 58 :: rest)

/-- What stands on one side of `::`, which may be nothing. -/
def Side (dotted : Bool) (count : Nat) (text : List Nat) : Prop :=
  (text = [] ∧ count = 0) ∨ Groups dotted count text

/-- An IPv6 address: eight groups, or one `::` in place of one or more groups of zeros (RFC 4291, section 2.2,
form 2). -/
def Address (text : List Nat) : Prop :=
  Groups true 8 text ∨ ∃ left right before after, text = left ++ 58 :: 58 :: right ∧
    Side false before left ∧ Side true after right ∧ before + after ≤ 7

/-- Neither a control byte nor a backslash. -/
def Plain (byte : Nat) : Prop := 32 ≤ byte ∧ byte ≠ 127 ∧ byte ≠ 92

/-- What follows the `%` of an address. Observed: it is not empty, and has no control byte, no backslash, and no `[`. -/
def Zone (text : List Nat) : Prop := text ≠ [] ∧ (∀ byte ∈ text, Plain byte) ∧ 91 ∉ text

/-- `address` or `address%zone` (RFC 4007, section 11.2). -/
def Literal (text : List Nat) : Prop :=
  match splitFirst 37 text with
  | none => Address text
  | some (address, zone) => Address address ∧ Zone zone

open Classical in
/-- `[address%zone]:port` or `host:port`, where the port and its colon may be missing (RFC 3986, sections 3.2.2 and
3.2.3). The Javadoc of `java.net.URL` adds the zone, which it calls a scope id. -/
noncomputable def hostAndPort (text : List Nat) : Verdict :=
  if text.head? = some 91 then
    match splitFirst 93 text.tail with
    | none => .refused
    | some (literal, after) =>
      if (after = [] ∨ ∃ port, after = 58 :: port ∧ Port port) ∧ Literal literal then .accepted
      else .refused
  else
    match splitFirst 58 text with
    | none => if ∃ code ∈ characters text, Delimiter code then .refused else .accepted
    | some (host, port) =>
      if ∃ code ∈ characters host, Delimiter code then .refused
      else if Port port then .accepted
      else .refused

open Classical in
/-- `user@host:port`, where the user information and its `@` may be missing (RFC 3986, section 3.2). Observed:
- the user information has no control byte, no backslash, and no bracket;
- an authority with several `@` names no host, so only a control byte or a backslash makes it wrong. -/
noncomputable def authority (text : List Nat) : Verdict :=
  match splitFirst 64 text with
  | none => hostAndPort text
  | some (user, host) =>
    if 64 ∈ host then
      if ∀ byte ∈ text, Plain byte then .accepted else .refused
    else if (∀ byte ∈ user, Plain byte) ∧ 91 ∉ user ∧ 93 ∉ user then hostAndPort host
    else .refused

/-- What follows the protocol: without `//` there is no authority that could be wrong (RFC 3986, section 3). -/
noncomputable def afterProtocol (text : List Nat) : Verdict :=
  if text.take 2 = [47, 47] then
    authority ((text.drop 2).takeWhile fun byte => !endsAuthority byte)
  else .accepted

/-- The text without one `url:` in front. Observed: this prefix may stand once before a URL, and before the URL of
an archive. -/
def withoutPrefix (text : List Nat) : List Nat :=
  match splitFirst 58 text with
  | none => text
  | some (first, rest) => if IsWord "url" first then rest else text

/-- The known protocols whose URL may have an authority. The Javadoc of `java.net.URL` guarantees `http`, `https`
and `file` (and `jar`, see `judge`), and JEP 220 defines `jrt`. Observed: `ftp` and `jmod` are known too, and no
further protocol is. -/
def HasAuthority (protocol : List Nat) : Prop :=
  ∃ word ∈ ["http", "https", "ftp", "file", "jrt", "jmod"], IsWord word protocol

/-- Unicode white space (`Zs`, `Zl`, `Zp`) without the no-break spaces U+00A0, U+2007 and U+202F, and the control
characters U+0009 to U+000D and U+001C to U+001F. -/
def WhiteSpace (code : Nat) : Prop :=
  (9 ≤ code ∧ code ≤ 13) ∨ (28 ≤ code ∧ code ≤ 32) ∨ code = 0x1680 ∨
    (0x2000 ≤ code ∧ code ≤ 0x200a ∧ code ≠ 0x2007) ∨ code ∈ [0x2028, 0x2029, 0x205f, 0x3000]

open Classical in
/-- A URL that names no archive, from its protocol and what follows the colon. The Javadoc of `java.net.URL` refuses
an unknown protocol. Observed: `mailto` is known, and needs a character other than white space after its colon. -/
noncomputable def known (protocol rest : List Nat) : Verdict :=
  if IsWord "mailto" protocol then
    if ∃ code ∈ characters rest, ¬ WhiteSpace code then .accepted else .refused
  else if HasAuthority protocol then afterProtocol rest
  else .refused

/-- The URL of an archive. A text without a protocol is refused (Javadoc of `java.net.URL`). Observed: it may have
blanks around it and one `url:` in front, and it is no `jar:` URL itself. -/
noncomputable def archive (text : List Nat) : Verdict :=
  match splitFirst 58 (withoutPrefix (trim text)) with
  | none => .refused
  | some (protocol, rest) => known protocol rest

/-- Whether neither a blank nor `url:` stands in front of the protocol. -/
def StartsWithProtocol (text : List Nat) : Prop :=
  text.dropWhile blank = text ∧ withoutPrefix (trim text) = trim text

open Classical in
/-- What a whole text is. A text without a protocol is refused, and `jar:<url>!/{entry}` is as good as `<url>`
(Javadoc of `java.net.URL` and `JarURLConnection`). Observed: a `jar:` URL whose protocol does not start the text is
taken when a fragment follows its colon at once, and refused in every other case. -/
noncomputable def judge (text : List Nat) : Verdict :=
  match splitFirst 58 (withoutPrefix (trim text)) with
  | none => .refused
  | some (protocol, rest) =>
    if IsWord "jar" protocol then
      if StartsWithProtocol text then
        match beforeEntry (withoutFragment rest) with
        | none => .refused
        | some url => archive url
      else if rest.head? = some 35 then .accepted
      else .refused
    else known protocol (withoutFragment rest)

end UrlSpec
