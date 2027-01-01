import Aeneas
/-
How one name is resolved, translated from the Quint contract
`crates/actor/kernel/specs/interface/dns_resolution_contract.qnt`, which cites Pekko v2.0.0 at each
declaration. The lines below are those of `io/dns/internal/AsyncDnsResolver.scala`. The number of the
search domains and of the servers has no bound here.
-/

namespace DnsResolution.Spec

/-- A name that is asked for: the given one, or that name with a search domain (`:351`). -/
inductive Name where
  | given
  | withDomain (place : Nat)

/-- `namesToResolve`: the names in their order (`:350-364`). -/
def names (dots : Nat) (ndots : Int) (domains : Nat) : List Name :=
  let listed := (List.range domains).map Name.withDomain
  if (dots : Int) ≥ ndots then Name.given :: listed else listed ++ [Name.given]

/-- `Flight`: the places of the name and of the server that are asked, or how the resolution ended. -/
inductive Progress where
  | asking (place server : Nat)
  | resolved
  | failed

/-- `afterAnswer`: an empty answer goes on to the next name on the same server, and every other answer
ends the resolution (`:382-388`). -/
def afterAnswer (names : Nat) (isEmpty : Bool) : Progress → Progress
  | .asking place server =>
    if isEmpty ∧ place + 1 < names then .asking (place + 1) server else .resolved
  | .resolved => .resolved
  | .failed => .failed

/-- `afterFailure`: the next server is asked for the first name again (`:398-401`). -/
def afterFailure (servers : Nat) : Progress → Progress
  | .asking _ server => if server + 1 < servers then .asking 0 (server + 1) else .failed
  | .resolved => .resolved
  | .failed => .failed

/-- `Reply`: what is known of one of the two questions of an attempt (`:439-452`). -/
inductive Reply where
  | notAsked
  | pending
  | answered
  | failed

/-- `isSettled`: a question that is not asked counts as answered without records (`:442`, `:446`). -/
def isSettled (reply : Reply) : Prop := reply = .notAsked ∨ reply = .answered

/-- `flatMap` of the first question over the second one (`:448-452`): the first one decides alone when it
fails, and the second one counts only after the first one has an answer. -/
def fails (first second : Reply) : Prop := first = .failed ∨ isSettled first ∧ second = .failed

/-- Both questions have their answers (`:448-452`). -/
def hasAnswers (first second : Reply) : Prop := isSettled first ∧ isSettled second

/-- `resolve` or `repliedAtOnce`, retaining the exact bytes and scope of the record (`:104-119`). -/
inductive LiteralResult where
  | lookup
  | ipv4 (octets : List Nat)
  | ipv6 (octets : List Nat) (scope : Option Nat)
  | unknownHost
  | namedZone (octets : List Nat)

/-- `v4Field` and `v4Literal` (`:161-162`). A pattern mismatch goes to DNS. A match outside the
address range fails immediately. The decimal fields retain their order and value. -/
def v4Result (fields : List (Option Nat)) (extra whole : Bool) : LiteralResult :=
  match fields with
  | [some a, some b, some c, some d] =>
    if extra then .lookup
    else if whole ∧ max (max a b) (max c d) ≤ 255 then .ipv4 [a,b,c,d] else .unknownHost
  | _ => .lookup

/-- The optional `%.+` of the IPv6 pattern (`:164-166`), including the non-match for a bare percent. -/
inductive Scope where
  | absent
  | empty
  | named
  | number (id : Nat)

/-- `scopedLiteral` after decoding an optional decimal (`:104-119`). -/
def scopeOf (len : Nat) (decimal : Bool) (value : Option Nat) : Scope :=
  if len = 0 then .empty
  else match value with
  | some n => if decimal ∧ n < 2^31 then .number n else .named
  | none => .named

/-- `repliedAtOnce` and `scopedLiteral` (`:104-119`, `:164-175`). An address returned as IPv4
cannot carry an IPv6 scope. White space accepted by the pattern is not part of the address. -/
def v6Result (address mapped : Option (List Nat)) (scope : Scope) (suffixMatches whole : Bool) :
    LiteralResult :=
  match address, mapped, scope, suffixMatches, whole with
  | none, _, _, _, _ | _, _, .empty, _, _ | _, _, _, false, _ => .lookup
  | _, _, _, _, false => .unknownHost
  | _, some v4, .absent, _, _ => .ipv4 v4
  | _, some _, _, _, _ => .unknownHost
  | some bytes, none, .absent, _, _ => .ipv6 bytes none
  | some bytes, none, .number n, _, _ => .ipv6 bytes (some n)
  | some bytes, none, .named, _, _ => .namedZone bytes

/-- Unicode line terminators other than CR and LF in the address pattern (`:164-166`). -/
def unicodeBreak (c : Nat) : Prop := c = 0x85 ∨ c = 0x2028 ∨ c = 0x2029

/-- `Reach`: how far an address reaches, which is the "address type" of `Inet6Address`. -/
inductive Reach where
  | linkLocal
  | siteLocal
  | other
  deriving DecidableEq

/-- `reachOf` (`:104-119`), from the prefixes `fe80::/10` and `fec0::/10` of RFC 4291, section 2.4, and
RFC 3513, section 2.5.6. The first ten bits are the first octet and the upper two bits of the second. -/
def reachOf (first second : Nat) : Reach :=
  if first * 4 + second / 64 = 0xfe80 / 64 then .linkLocal
  else if first * 4 + second / 64 = 0xfec0 / 64 then .siteLocal
  else .other

/-- `takesScopeOf` (`:104-119`): an address that is local to a link or a site takes the scope id of an
interface only from an address of the same type. -/
def takesScopeOf (address ofInterface : Reach) : Prop := address = .other ∨ address = ofInterface

end DnsResolution.Spec
