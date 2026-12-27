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
- `core::net::Ipv6Addr`, for the address between brackets.

The Javadoc of `java.net.URL` calls the validation of a URL implementation dependent. A rule marked "observed" is
one that these texts do not settle. It states what `WireConfig.parseString` (`WireConfig.scala:81`) of Apache Pekko
v2.0.0 with `config` 1.4.9 answers, seen from outside on JDK 21, 25, and 26. A rule marked "fraktor grammar" is not
settled either, and is still a definition of fraktor. #3160 tracks its compatibility. -/

namespace UrlSpec

/-- What a text is. RFC 3986, section 3.2.2, puts an IPv6 address between brackets. The grammar of the address
itself belongs to `core::net::Ipv6Addr`. -/
inductive Verdict where
  | refused
  | accepted
  | acceptedIfIpv6 (address : List Nat)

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

def value (digits : List Nat) : Nat := digits.foldl (fun sum digit => sum * 10 + (digit - 48)) 0

/-- One or more decimal digits with a value up to `max`. -/
def Number (digits : List Nat) (max : Nat) : Prop :=
  digits ≠ [] ∧ (∀ digit ∈ digits, 48 ≤ digit ∧ digit ≤ 57) ∧ value digits ≤ max

/-- Empty, or the text of an integer from -1 to 2^31 - 1 with an optional sign.

RFC 3986, section 3.2.3, has `port = *DIGIT`, so a port may be empty and may have leading zeros. The Javadoc of the
constructors of `java.net.URL` takes -1 for the default port, refuses every other negative number, and has the
port as an `int`, whose largest value is 2^31 - 1. Fraktor grammar: the text of a URL may write that whole range,
with a sign `+` or `-` in front of the digits. -/
def Port (text : List Nat) : Prop :=
  text = [] ∨ Number text (2 ^ 31 - 1) ∨ (∃ digits, text = 43 :: digits ∧ Number digits (2 ^ 31 - 1)) ∨
    ∃ digits, text = 45 :: digits ∧ Number digits 1

/-- `/`, `?` or `#`, which end an authority (RFC 3986, section 3.2). -/
def endsAuthority (byte : Nat) : Bool := byte = 47 ∨ byte = 63 ∨ byte = 35

open Classical in
/-- `[address%zone]:port` or `host:port`, where the port and its colon may be missing (RFC 3986, sections 3.2.2 and
3.2.3). The Javadoc of `java.net.URL` adds the zone, which it calls a scope id. Fraktor grammar: the text of the
zone and the characters of a host without brackets are not judged. -/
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

/-- Neither a control byte nor a backslash. -/
def Plain (byte : Nat) : Prop := 32 ≤ byte ∧ byte ≠ 127 ∧ byte ≠ 92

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

open Classical in
/-- A URL that names no archive, from its protocol and what follows the colon. The Javadoc of `java.net.URL` refuses
an unknown protocol. Observed: `mailto` is known. Fraktor grammar: it needs a text after its colon. -/
noncomputable def known (protocol rest : List Nat) : Verdict :=
  if IsWord "mailto" protocol then if rest = [] then .refused else .accepted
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
