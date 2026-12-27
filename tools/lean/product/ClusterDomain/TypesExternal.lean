module
public import Aeneas
@[expose] public section
open Aeneas Aeneas.Std

/-- An `Arc` shares one value that nobody changes, so it stands for that value. -/
def alloc.rcs.arc.Arc (T : Type) : Type := T

/-- The elements of a `BTreeSet` in their order. No extracted function reads them. -/
def alloc.collections.btree.set.BTreeSet (T : Type) (_A : Type) : Type := List T
