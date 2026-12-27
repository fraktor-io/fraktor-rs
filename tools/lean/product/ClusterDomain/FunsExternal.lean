module
public import Aeneas
public import ClusterDomain.Types
@[expose] public section
open Aeneas Aeneas.Std Result

/-- `Arc::deref` gives the shared value. -/
def alloc.rcs.arc.Arc.Insts.CoreOpsDerefDeref.deref {T : Type} (_A : Type)
    (self : alloc.rcs.arc.Arc T) : Result T := ok self
