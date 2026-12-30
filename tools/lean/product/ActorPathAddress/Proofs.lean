import RestartHistory.Funs
import ActorPathAddress.Spec

/-!
Proofs about `crates/actor/domain/src/actor/actor_path/actor_path_parts.rs` against `Spec.lean`, for
`formOf`, `ignoreStaysItself` and `mutantIgnoreIsReaddressed` of
`crates/actor-typed/kernel/specs/interface/typed_actor_ref_resolver_contract.qnt`.

The first part holds for every value of the parts, also for those that no path has. The second part
holds for every path. The parts of a path are its `Describes` relation, which leaves out the uid.
-/

namespace ActorPathAddress.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain ActorPathAddress.Spec

abbrev Parts := actor.actor_path.actor_path_parts.ActorPathParts
abbrev Decision := actor.actor_path.actor_path_address_decision.ActorPathAddressDecision

/-- The address of the parts. -/
def addressOf (parts : Parts) : Address :=
  { protocol := parts.protocol.val, system := parts.system.val,
    host := parts.host.map (fun host => host.val), port := parts.port }

/-- The parts are those of the path. -/
structure Describes (parts : Parts) (path : Path) : Prop where
  depth : parts.depth.val = path.depth
  lastName : parts.«name».val = path.lastName
  rootName : parts.root_name.val = path.rootName
  address : addressOf parts = path.address

/-- The parts equal those of the ignore path. -/
def IsIgnore (parts : Parts) : Prop :=
  parts.depth.val = ignorePath.depth ∧ parts.«name».val = ignorePath.lastName ∧
    parts.root_name.val = ignorePath.rootName ∧ addressOf parts = ignorePath.address

/-- The text that a decision stands for. -/
def textOf (write : Address → Text) (other : Address) (path : Path) : Decision → Text
  | .KeepOwnAddress => path.text write
  | .ReplaceAddress => path.textFrom (write other ++ path.rootName)

private theorem ignore_name : (toStr "ignore").val = ignorePath.lastName := by decide +kernel
private theorem ignore_root : (toStr "/").val = ignorePath.rootName := by decide +kernel
private theorem ignore_protocol : (toStr "fraktor").val = ignorePath.address.protocol := by decide +kernel
private theorem ignore_system : (toStr "local").val = ignorePath.address.system := by decide +kernel

/- Informal: the function compares the parts one after another, and the constants of the code are
the bytes of the specification. -/
theorem is_ignore_path_iff (parts : Parts) :
    ∃ answer, actor.actor_path.actor_path_parts.ActorPathParts.is_ignore_path parts = ok answer ∧
      (answer = true ↔ IsIgnore parts) := by
  have depth : (parts.depth = 1#usize) ↔ parts.depth.val = ignorePath.depth := by
    simp only [ignorePath, Path.depth]
    scalar_tac
  have address : addressOf parts = ignorePath.address ↔
      parts.protocol.val = ignorePath.address.protocol ∧
      parts.system.val = ignorePath.address.system ∧ parts.host = none ∧ parts.port = none := by
    obtain ⟨_, _, _, _, _, host, _⟩ := parts
    cases host <;> simp [addressOf, ignorePath, Path.address]
  unfold actor.actor_path.actor_path_parts.ActorPathParts.is_ignore_path
  simp only [actor.actor_path.actor_path_parts.ActorPathParts.ignore, bind_ok, Str.Insts.CoreCmpPartialEqStr.eq,
    ignore_name, ignore_root, ignore_protocol, ignore_system, IsIgnore, address, ← depth]
  by_cases h1 : parts.depth = 1#usize <;> by_cases h2 : parts.«name».val = ignorePath.lastName <;>
    by_cases h3 : parts.root_name.val = ignorePath.rootName <;>
    by_cases h4 : parts.protocol.val = ignorePath.address.protocol <;>
    by_cases h5 : parts.system.val = ignorePath.address.system <;>
    cases h6 : parts.host <;> cases h7 : parts.port <;>
    simp [h1, h2, h3, h4, h5, core.option.Option.is_none]

/- Informal: the decision keeps the address for the ignore path and for a host, and it never fails. -/
theorem keeps_own_address_iff (parts : Parts) :
    ∃ decision, actor.actor_path.actor_path_parts.ActorPathParts.address_decision parts = ok decision ∧
      (decision = .KeepOwnAddress ↔ IsIgnore parts ∨ parts.host.isSome) := by
  obtain ⟨answer, computed, meaning⟩ := is_ignore_path_iff parts
  cases answer <;> cases host : parts.host <;>
    simp_all [actor.actor_path.actor_path_parts.ActorPathParts.address_decision, core.option.Option.is_some]

/-- A path equals the ignore path exactly when its parts do. The uid is no part. -/
theorem same_as_ignore_iff (path : Path) :
    isIgnoreRefPath path = true ↔
      path.depth = ignorePath.depth ∧ path.lastName = ignorePath.lastName ∧
        path.rootName = ignorePath.rootName ∧ path.address = ignorePath.address := by
  cases path with
  | root address label => simp [isIgnoreRefPath, ignorePath, Path.same, Path.depth]
  | child parent label uid =>
    cases parent with
    | root address rootName =>
      simp only [isIgnoreRefPath, ignorePath, Path.same, Path.depth, Path.lastName, Path.rootName,
        Path.address, Bool.and_eq_true, decide_eq_true_eq]
      constructor
      · rintro ⟨h, ha, hr⟩
        exact ⟨trivial, h.symm, hr.symm, ha.symm⟩
      · rintro ⟨_, h, hr, ha⟩
        exact ⟨h.symm, ha.symm, hr.symm⟩
    | child parent' label' uid' =>
      simp [isIgnoreRefPath, ignorePath, Path.same, Path.depth]

/-- The extracted predicate is `IgnoreActorRef.isIgnoreRefPath` (`ActorRef.scala:531-532`). -/
theorem is_ignore_path_refines (parts : Parts) (path : Path) (h : Describes parts path) :
    actor.actor_path.actor_path_parts.ActorPathParts.is_ignore_path parts = ok (isIgnoreRefPath path) := by
  obtain ⟨answer, computed, meaning⟩ := is_ignore_path_iff parts
  have same : answer = true ↔ isIgnoreRefPath path = true := by
    rw [meaning, same_as_ignore_iff, IsIgnore, h.depth, h.lastName, h.rootName, h.address]
  rw [computed, Bool.eq_iff_iff.mpr same]

/-- Following the decision gives the text of `toStringWithAddress` (`ActorPath.scala:329-331,
415-424`), for every path, every given address and every way to write an address. -/
theorem address_decision_refines (write : Address → Text) (other : Address) (parts : Parts)
    (path : Path) (h : Describes parts path) :
    ∃ decision, actor.actor_path.actor_path_parts.ActorPathParts.address_decision parts = ok decision ∧
      textOf write other path decision = toStringWithAddress write other path := by
  have host : parts.host.isSome = path.address.host.isSome := by
    rw [← h.address, addressOf, Option.isSome_map]
  unfold actor.actor_path.actor_path_parts.ActorPathParts.address_decision
  rw [is_ignore_path_refines parts path h]
  cases ignored : isIgnoreRefPath path <;> cases present : path.address.host.isSome <;>
    simp [core.option.Option.is_some, host, ignored, present, textOf, toStringWithAddress,
      Path.rootTextWith, Path.text]

/-- `ignoreStaysItself`: the ignore path keeps its text, whatever its uid and the given address. -/
theorem ignore_stays_itself (write : Address → Text) (other : Address) (parts : Parts)
    (parent : Path) (label : Text) (uid otherUid : I32)
    (h : Describes parts (.child parent label uid))
    (ignored : isIgnoreRefPath (.child parent label otherUid) = true) :
    actor.actor_path.actor_path_parts.ActorPathParts.address_decision parts = ok .KeepOwnAddress ∧
      toStringWithAddress write other (.child parent label uid) =
        (Path.child parent label uid).text write := by
  have same : isIgnoreRefPath (.child parent label uid) = true := ignored
  constructor
  · simp [actor.actor_path.actor_path_parts.ActorPathParts.address_decision,
      is_ignore_path_refines parts _ h, same]
  · simp [toStringWithAddress, same]

/-- Refutes `mutantIgnoreIsReaddressed`: a rule that looks at the host alone gives the ignore path
another text. -/
theorem refutes_mutant_ignore_is_readdressed :
    ¬ ∀ (write : Address → Text) (other : Address) (path : Path),
      path.textFrom (Path.rootTextWith write other path.address path.rootName) =
        toStringWithAddress write other path := by
  intro rule
  have wrong := rule Address.protocol ⟨[], [], none, none⟩ ignorePath
  revert wrong
  decide

/-- Refutes the rule that knows the ignore path by its name alone. -/
theorem refutes_mutant_name_alone :
    ¬ ∀ path : Path, decide (path.lastName = ignorePath.lastName) = isIgnoreRefPath path := by
  intro rule
  have wrong := rule (.child ignorePath ignorePath.lastName 0#i32)
  revert wrong
  decide

end ActorPathAddress.Proofs
