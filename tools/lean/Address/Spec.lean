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

end Address.Spec
