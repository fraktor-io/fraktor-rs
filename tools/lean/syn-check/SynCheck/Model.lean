import HeavyQueueGuard
import SynCheck.Judge
open Aeneas Aeneas.Std Result

/-! What each function of the translated engine computes, written as plain functions on lists.
`Refine` proves that the engine computes these for every rule; `Properties` proves what they
mean for the rule `LOCK_CALLBACK`. -/

namespace syn_check_judge.model
open syn_check_judge replaced_drop

def sameTrait : Trait → Trait → Bool
  | .Fn, .Fn | .FnMut, .FnMut | .FnOnce, .FnOnce => true
  | _, _ => false

def sameKind : BindingKind → BindingKind → Bool
  | .Guard, .Guard | .BorrowedGuard, .BorrowedGuard | .ClosureLiteral, .ClosureLiteral
  | .SectionPlace, .SectionPlace | .Value, .Value => true
  | _, _ => false

def closure (rule : Rule) (t : Trait) : Bool := rule.closure_traits.val.any (sameTrait · t)

def guardKind (rule : Rule) (k : BindingKind) : Bool := rule.guard_kinds.val.any (sameKind · k)

def boundsHaveClosure (rule : Rule) (bs : List Trait) : Bool := bs.any (closure rule)

def genericMatches (rule : Rule) (n : U32) (g : Generic) : Bool :=
  decide (g.«name» = n) && boundsHaveClosure rule g.bounds.val

def genericIsClosure (rule : Rule) (gs : List Generic) (n : U32) : Bool :=
  gs.any (genericMatches rule n)

/-- `own` are the type parameters of the struct that declares the field. -/
def nodeIsForeign (rule : Rule) (cx : Context) (own : List Generic) : TyNode → Bool
  | .TraitObject => rule.trait_objects
  | .Ident n => genericIsClosure rule cx.generics.val n || genericIsClosure rule own n
  | .Bound t => closure rule t
  | .Other => false

def tyHoldsForeign (rule : Rule) (cx : Context) (own : List Generic) (ty : List TyNode) : Bool :=
  ty.any (nodeIsForeign rule cx own)

def ownerMatches (rule : Rule) (owner : Option U32) (declared : U32) : Bool :=
  match owner with
  | none => true
  | some o => !rule.match_owner || decide (o = declared)

def declMatches (rule : Rule) (cx : Context) (f : FieldRef) (d : FieldDecl) : Bool :=
  decide (d.«name» = f.«name») && ownerMatches rule f.owner d.owner &&
    tyHoldsForeign rule cx d.generics.val d.ty.val

def fieldHoldsForeign (rule : Rule) (cx : Context) (f : FieldRef) : Bool :=
  cx.fields.val.any (declMatches rule cx f)

def firstForeign (rule : Rule) (cx : Context) (fs : List FieldRef) : Option U32 :=
  (fs.find? (fieldHoldsForeign rule cx)).map (·.«name»)

def foreignStep (rule : Rule) (cx : Context) : Step → Option U32
  | .Field f => if fieldHoldsForeign rule cx f then some f.«name» else none
  | _ => none

def foreignOnTheWay (rule : Rule) (cx : Context) (steps : List Step) : Option U32 :=
  steps.findSome? (foreignStep rule cx)

def parenOrGroup : Step → Bool
  | .Paren | .Group => true
  | _ => false

def rootNotOther : Root → Bool
  | .Other => false
  | _ => true

def bare (p : Place) : Bool := p.steps.val.all parenOrGroup && rootNotOther p.root

def placeStep : Step → Bool
  | .OtherUnary => false
  | _ => true

instance : Inhabited Binding := ⟨{ «name» := none, kind := .Value, fields := alloc.vec.Vec.new FieldRef }⟩

/-- The last of the first `i` bindings named `n`. Callers pass `i ≤ bs.length` (the engine passes
the length itself); past the end, `bs[i]!` reads the default binding, which has no name. -/
def innermost (bs : List Binding) (n : U32) : Nat → Option Nat
  | 0 => none
  | i + 1 => if bs[i]!.«name» = some n then some i else innermost bs n i

def rootBinding (rule : Rule) (cx : Context) : Root → Option Nat
  | .Ident n =>
    match innermost cx.bindings.val n cx.bindings.length with
    | some b => if guardKind rule cx.bindings.val[b]!.kind then some b else none
    | none => none
  | _ => none

def writtenBinding (rule : Rule) (cx : Context) (p : Place) : Option Nat :=
  if bare p then none
  else if p.steps.val.all placeStep then rootBinding rule cx p.root
  else none

def foreignThroughGuard (rule : Rule) (cx : Context) (p : Place) : Option U32 :=
  match writtenBinding rule cx p with
  | none => none
  | some b => firstForeign rule cx cx.bindings.val[b]!.fields.val

def judge (rule : Rule) (cx : Context) (a : Assign) : Option U32 :=
  if rule.only_while_live && !a.live then none
  else match foreignOnTheWay rule cx a.place.steps.val with
    | some n => some n
    | none => if rule.through_bound_guards then foreignThroughGuard rule cx a.place else none

end syn_check_judge.model
