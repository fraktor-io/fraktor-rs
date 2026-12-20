import HeavyQueueGuard
import Aeneas

/-!
The constructors, scope, host predicate and order from
`crates/fraktor-actor/specs/actor_address.qnt`. The byte fold resets at a dot,
and the list comparator implements the model's finite UTF-16 ranks for
arbitrary sequences of code units.
-/

namespace Address.Spec

open Aeneas.Std

def invalidFinalLabel (bytes : List U8) : Bool :=
  bytes.foldl (fun invalid byte =>
    if byte = ((46#8)#uscalar : U8) then false else invalid || byte == ((95#8)#uscalar : U8)) false

def validAuthority (userInfo : Option Str) (port : Option U16) : Bool :=
  userInfo.isSome == port.isSome

def isValidAuthorityAddress (host : List U8) (userInfo : Option Str) (port : Option U16) : Bool :=
  match userInfo, port with
  | none, none => true
  | some _, some _ => !invalidFinalLabel host
  | _, _ => false

def orderUnits : List U16 → List U16 → Ordering
  | [], [] => .eq
  | [], _ :: _ => .lt
  | _ :: _, [] => .gt
  | left :: ls, right :: rs =>
    if left.val = right.val then orderUnits ls rs else compare left.val right.val

def firstDifferent (protocol system host port : Ordering) : Ordering :=
  if protocol ≠ .eq then protocol
  else if system ≠ .eq then system
  else if host ≠ .eq then host
  else port

def compareOptionUnits : Option (List U16) → Option (List U16) → Ordering
  | none, none => .eq
  | none, some _ => .lt
  | some _, none => .gt
  | some left, some right => orderUnits left right

def compareOptionU16 : Option U16 → Option U16 → Ordering
  | none, none => .eq
  | none, some _ => .lt
  | some _, none => .gt
  | some left, some right => compare left.val right.val

def compareAddressKey
    (left right : List U16 × List U16 × Option (List U16) × Option U16) : Ordering :=
  firstDifferent
    (orderUnits left.1 right.1)
    (orderUnits left.2.1 right.2.1)
    (compareOptionUnits left.2.2.1 right.2.2.1)
    (compareOptionU16 left.2.2.2 right.2.2.2)

end Address.Spec
