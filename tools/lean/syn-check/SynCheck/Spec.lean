import HeavyQueueGuard
import SynCheck.Judge
open Aeneas Aeneas.Std Result

/-! What lock-callback (a) means, stated on the small syntax without the rule's data or the
engine's loops: an assignment made while a guard is alive is dangerous when a field on the way
to its place, or a field the guard it writes through was taken through, is declared with a type
that holds a trait object, a generic bounded by a closure trait, or a closure bound. -/

namespace syn_check_judge.spec
open syn_check_judge replaced_drop

def ClosureTrait : Trait → Prop
  | .Fn | .FnMut | .FnOnce => True
  | .Other => False

/-- One of the generics `gs` named `n` is bounded by a closure trait. -/
def ClosureGeneric (gs : List Generic) (n : U32) : Prop :=
  ∃ g ∈ gs, g.«name» = n ∧ ∃ t ∈ g.bounds.val, ClosureTrait t

/-- A subterm of the type of the field `d` holds foreign code: a trait object, a closure bound, or
a name of a generic bounded by a closure trait, either in scope or a type parameter of the struct
that declares `d`. -/
def ForeignNode (cx : Context) (d : FieldDecl) : TyNode → Prop
  | .TraitObject => True
  | .Ident n => ClosureGeneric cx.generics.val n ∨ ClosureGeneric d.generics.val n
  | .Bound t => ClosureTrait t
  | .Other => False

/-- Some declaration of the field `f` refers to, in its owner when `f` names one, has a subterm
that holds code the caller does not own. -/
def HoldsForeign (cx : Context) (f : FieldRef) : Prop :=
  ∃ d ∈ cx.fields.val, d.«name» = f.«name» ∧ (∀ o, f.owner = some o → d.owner = o) ∧
    ∃ node ∈ d.ty.val, ForeignNode cx d node

/-- The bindings that write through a lock: a guard, a borrow into one, a section's place. -/
def GuardBinding : BindingKind → Prop
  | .Guard | .BorrowedGuard | .SectionPlace => True
  | .ClosureLiteral | .Value => False

/-- The place is a path under parentheses only: `slot = other.lock()` rebinds the guard. -/
def Bare (p : Place) : Prop :=
  (∀ s ∈ p.steps.val, s = .Paren ∨ s = .Group) ∧ p.root ≠ .Other

/-- A step that keeps the place inside the value the root names: every step but `-` and `!`. A
method call does by lifetime elision: `as_mut`, `get_mut` and `unwrap` borrow from the receiver
(#1607). -/
def PlaceStep : Step → Prop
  | .OtherUnary => False
  | _ => True

/-- Binding `j` is the last binding named `n`. -/
def Innermost (bs : List Binding) (n : U32) (j : Nat) : Prop :=
  ∃ h : j < bs.length, bs[j].«name» = some n ∧
    ∀ k (hk : k < bs.length), j < k → bs[k].«name» ≠ some n

/-- The place writes through binding `j`, which holds a guard. -/
def WritesThrough (cx : Context) (p : Place) (j : Nat) : Prop :=
  ¬ Bare p ∧ (∀ s ∈ p.steps.val, PlaceStep s) ∧
    ∃ n, p.root = .Ident n ∧ Innermost cx.bindings.val n j ∧
      ∃ h : j < cx.bindings.length, GuardBinding cx.bindings.val[j].kind

/-- The assignment drops the old value of a field named `f`, which holds foreign code, under a
guard. This is the rule's syntactic condition: the field is looked up by name, in its owner when the
place reads it right on `self` (#1608). It does not say that the value dropped at run time is that
field's: a field read on another receiver is looked up in every struct of the file. -/
def Dangerous (cx : Context) (a : Assign) (f : U32) : Prop :=
  a.live = true ∧ ∃ fr : FieldRef, fr.«name» = f ∧ HoldsForeign cx fr ∧
    (Step.Field fr ∈ a.place.steps.val ∨
      ∃ j, WritesThrough cx a.place j ∧ ∃ h : j < cx.bindings.length, fr ∈ cx.bindings.val[j].fields.val)

/-! The fixed forms: what the notes tell the author to write instead. -/

/-- The assignment moved out of the guard: the value is taken out and replaced after `drop`. -/
def MovedOut (a : Assign) : Prop := a.live = false

/-- The guard itself is rebound (`slot = other.event_sink.lock()`). -/
def Rebinds (a : Assign) : Prop := Bare a.place

/-- No field the assignment reaches is declared with foreign code, such as a field changed from
`Arc<dyn EventSink>` to a concrete type. -/
def OnlyOwnedFields (cx : Context) (a : Assign) : Prop :=
  (∀ f, Step.Field f ∈ a.place.steps.val → ¬ HoldsForeign cx f) ∧
    ∀ j, WritesThrough cx a.place j → ∀ (h : j < cx.bindings.length),
      ∀ f ∈ cx.bindings.val[j].fields.val, ¬ HoldsForeign cx f

/-- The place writes through a binding that holds no guard, by fields that hold no foreign code. -/
def ThroughPlainValue (cx : Context) (a : Assign) : Prop :=
  (∀ f, Step.Field f ∈ a.place.steps.val → ¬ HoldsForeign cx f) ∧
    ∀ n j, a.place.root = .Ident n → Innermost cx.bindings.val n j →
      ∀ (h : j < cx.bindings.length), ¬ GuardBinding cx.bindings.val[j].kind

def Fixed (cx : Context) (a : Assign) : Prop :=
  MovedOut a ∨ Rebinds a ∨ OnlyOwnedFields cx a ∨ ThroughPlainValue cx a

end syn_check_judge.spec
