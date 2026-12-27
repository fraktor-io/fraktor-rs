module
public import Aeneas
public import DistributedDataDomain.Types
@[expose] public section
open Aeneas Aeneas.Std Result

/-! Model of the one `alloc` item that the crate calls and Aeneas does not have, written from the Rust
documentation. -/

/-- `Vec::remove`: takes the element at `index` out and closes the gap. It panics if there is none. -/
def alloc.vec.Vec.remove {T : Type _} (_ : Type _) (v : alloc.vec.Vec T) (index : Std.Usize) :
    Result (T × alloc.vec.Vec T) :=
  match v.val[index.val]? with
  | some x => ok (x, .from (v.val.eraseIdx index.val)
      (Nat.le_trans (List.length_eraseIdx_le _ _) v.property))
  | none => fail .panic
