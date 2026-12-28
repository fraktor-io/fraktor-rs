/- The rules of the four contracts in `crates/distributed-data/kernel-domain/specs/interface/`, with the lines
of Apache Pekko v2.0.0 that each of them translates. Nothing here mentions how the crate stores a map. -/
import DistributedDataDomain.Types

namespace DistributedDataDomain.Spec

open Aeneas Aeneas.Std Result fraktor_distributed_data_kernel_domain
open version_vector.version_ordering

variable {K V N A : Type _}

deriving instance DecidableEq for VersionOrdering

/- `Ord` and `Clone` of the type parameters. Rust asks for a total order and for a copy that equals its
source in the documentation of the traits, not in the types. -/

structure LawfulOrd [LinearOrder K] (inst : core.cmp.Ord K) : Prop where
  cmp : ∀ a b, inst.cmp a b = ok (compare a b)

structure LawfulClone (inst : core.clone.Clone K) : Prop where
  clone : ∀ a, inst.clone a = ok a

/- A map as a function. `⊥` says that a key is missing, and it is below every value. -/

def lookup [DecidableEq K] : List (K × V) → K → WithBot V
  | [], _ => ⊥
  | (key, value) :: rest, k => if k = key then (value : WithBot V) else lookup rest k

/- An answer of a lookup in Rust, read the same way. -/
def read : Option V → WithBot V
  | none => ⊥
  | some value => (value : WithBot V)

/- What every `JoinMap` keeps: its keys rise, so none is there twice. -/
def Sorted [LT K] (l : List (K × V)) : Prop := l.Pairwise (fun a b => a.1 < b.1)

/- The number of keys of `b` that `a` does not have. A merge adds exactly these. -/
def missing [DecidableEq K] [DecidableEq V] (a b : List (K × V)) : Nat :=
  (b.filter (fun entry => decide (lookup a entry.1 = ⊥))).length

/- `VersionVector.compareTo` (`VersionVector.scala:203-233`, `:249-261`): the four outcomes over all nodes.
A node that only one vector has is above the missing one, whatever its number. -/
noncomputable def compareTo [LinearOrder V] (c1 c2 : N → WithBot V) : VersionOrdering :=
  open Classical in
  if ∀ i, c1 i = c2 i then .Same
  else if (∀ i, c1 i ≤ c2 i) ∧ ∃ j, c1 j < c2 j then .Before
  else if (∀ i, c1 i ≥ c2 i) ∧ ∃ j, c1 j > c2 j then .After
  else .Concurrent

/- The same relation, read from the other side. -/
def swapped : VersionOrdering → VersionOrdering
  | .After => .Before
  | .Before => .After
  | .Same => .Same
  | .Concurrent => .Concurrent

/- `getOrElse(node, Timestamp.Zero)` (`VersionVector.scala:88`, `:378`). -/
def orZero : WithBot I64 → I64
  | ⊥ => 0#i64
  | (version : I64) => version

/- `added` starts from the versions of one vector and updates it with every version of the other one that is
above what it has, or above 0 (`VersionVector.scala:313-316`, `:376-381`, `:384-387`). -/
def added (versions others : N → WithBot I64) : N → WithBot I64 := fun node =>
  match others node with
  | ⊥ => versions node
  | (time : I64) => if time > orZero (versions node) then (time : WithBot I64) else versions node

/- `VersionVector.merge` of two vectors with `size1` and `size2` nodes (`VersionVector.scala:307-319`,
`:370-390`). Two vectors with one node each keep both nodes without a look at their versions (`:309-311`).
A vector with one node looks at an empty one like at a larger one (`:312-317`), and a larger vector does not
(`:371`). -/
def mergeVersions (size1 size2 : Nat) (c1 c2 : N → WithBot I64) : N → WithBot I64 :=
  if size2 = 0 then (if size1 = 1 then added c2 c1 else c1)
  else if size1 = 0 then c2
  else if size2 > 1 then added c2 c1
  else if size1 > 1 then added c1 c2
  else fun node => max (c1 node) (c2 node)

/- A version that a counter hands out before it wraps (`VersionVector.scala:90`). -/
def Counted (c : N → WithBot I64) : Prop := ∀ node (version : I64), c node = version → 0 < version.val

/- A version that the first vector has alone, and that is not above 0. -/
def Lone (c1 c2 : N → WithBot I64) (node : N) : Prop :=
  c1 node ≠ ⊥ ∧ c2 node = ⊥ ∧ (orZero (c1 node)).val ≤ 0

/- `LWWRegister.merge` (`LWWRegister.scala:174-178`): the later write wins, and the lower node of two
writes at the same time. -/
def lwwMerge [LinearOrder N] (this that : lww_register.LwwRegister N A) : lww_register.LwwRegister N A :=
  if that.timestamp.val > this.timestamp.val then that
  else if that.timestamp.val < this.timestamp.val then this
  else if that.node < this.node then that
  else this

/- Two registers that `LWWRegister.merge` cannot tell apart, though their values differ. -/
def SameWriteOtherValue (a b : lww_register.LwwRegister N A) : Prop :=
  a.timestamp = b.timestamp ∧ a.node = b.node ∧ a.value ≠ b.value

/- Arithmetic of `Long` and `Int`, which wraps. -/
def wrap64 (n : Int) : Int := Int.bmod n (2 ^ 64)
def wrap32 (n : Int) : Int := Int.bmod n (2 ^ 32)

/- `defaultClock` and `reverseClock` (`LWWRegister.scala:33-47`). -/
def defaultClock (now current : Int) : Int := max now (wrap64 (current + 1))
def reverseClock (now current : Int) : Int := min (wrap64 (-now)) (wrap64 (current - 1))

/- `PruningState` with the seen addresses as a set (`PruningState.scala:28-40`). -/
inductive Pruning (N Address : Type _)
  | initialized (owner : N) (seen : Set Address)
  | performed (obsoleteTime : Int)

/- `PruningState.merge` (`PruningState.scala:48-60`), with the address of an owner as a function. -/
noncomputable def Pruning.merge [LinearOrder A] (address : N → A) : Pruning N A → Pruning N A → Pruning N A
  | .performed t1, .performed t2 => if t1 ≥ t2 then .performed t1 else .performed t2
  | .performed t, .initialized _ _ => .performed t
  | .initialized _ _, .performed t => .performed t
  | .initialized thisOwner thisSeen, .initialized thatOwner thatSeen =>
    open Classical in
    if thisOwner = thatOwner then .initialized thisOwner (thisSeen ∪ thatSeen)
    else if address thisOwner > address thatOwner then .initialized thatOwner thatSeen
    else .initialized thisOwner thisSeen

/- `addSeen` (`PruningState.scala:29-32`, `:37`). -/
noncomputable def Pruning.addSeen (address : N → A) (node : A) : Pruning N A → Pruning N A
  | .initialized owner seen =>
    open Classical in
    if node ∈ seen ∨ address owner = node then .initialized owner seen else .initialized owner (insert node seen)
  | .performed t => .performed t

/- Two unfinished prunings whose owners differ but have one address: a node and its restarted successor. -/
def Pruning.Rivals (address : N → A) : Pruning N A → Pruning N A → Prop
  | .initialized o1 _, .initialized o2 _ => o1 ≠ o2 ∧ address o1 = address o2
  | _, _ => False

/- `ReadWriteAggregator.calculateMajority` (`Replicator.scala:2622-2625`). -/
def calculateMajority (minCap numberOfNodes additional : Int) : Int :=
  min numberOfNodes (max (wrap32 (numberOfNodes.tdiv 2 + 1 + additional)) minCap)

end DistributedDataDomain.Spec
