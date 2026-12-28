/-
Proofs about the decisions of the remote deployer (`crates/remote/domain/src/remote_deployer/`,
#455) against `RemoteDeployer.Spec`. Every theorem covers all inputs.

| source | theorem |
|---|---|
| `outcomeOf` of `remote_deployer_contract.qnt` | `verdict_refines` |
| `remoteKeyDecidesFirst` | `remote_key_takes_precedence_over_target_nodes`, `unparseable_remote_key_always_errors` |
| `malformedNodesFailEveryRouter` | `malformed_target_node_fails_every_router` |
| `onlyPoolsGetTargetNodes` | `target_nodes_wraps_only_pools_never_groups_or_no_router` |
| `nestedPoolsAreRefused` | `nested_remote_router_always_rejected` |
| `RemoteActorRefProvider.scala:454-473` | `lookup_refines`, `lookup_remotes_strips_exact_triples_and_terminates` |
-/
import RemoteDeployer.Funs
import RemoteDeployer.Spec

namespace RemoteDeployer.Proofs

open Aeneas Aeneas.Std Result fraktor_remote_domain.remote_deployer

abbrev Verdict := deploy_parse_verdict.DeployParseVerdict
abbrev Fallback := router_fallback_verdict.RouterFallbackVerdict
abbrev Strip := remote_path_strip.RemotePathStrip

variable {Address : Type}

/-- What the deployer sees in the text of `remote`. -/
def nameOf (read : String → Option Address) (remote : String) : remote_node_name.RemoteNodeName :=
  if (read remote).isSome then .Address else if remote = "" then .Blank else .Unparseable

/-- What the deployer sees in the list of `target.nodes`. -/
def nodesOf (read : String → Option Address) (nodes : List String) : target_nodes.TargetNodes :=
  if Spec.anyMalformed read nodes then .Malformed
  else if nodes = [] then .Empty else .Addresses

/-- What the deployer sees in a router. -/
def shapeOf : Spec.Kind → router_shape.RouterShape
  | .noRouter => .NoRouter
  | .pool => .Pool
  | .other => .Other

/-- Abstraction from the extracted verdict to `Spec.Outcome`. -/
def absVerdict : Verdict → Spec.Outcome
  | .UseRemoteScope => .remoteScope
  | .RefuseNodeName => .unparseableNodeName
  | .RefuseTargetNodes => .malformedTargetNode
  | .WrapPool => .remotePool
  | .KeepLocal => .unchanged

/-- The verdict on a section as the configuration holds it. -/
def judge (read : String → Option Address) (remote : String) (nodes : List String)
    (router : Spec.Kind) : Result Verdict :=
  deploy_parse_verdict.DeployParseVerdict.of (nameOf read remote) (nodesOf read nodes) (shapeOf router)

/- Informal: the verdict is what `parseConfig` does, for every reader of addresses. -/
theorem verdict_refines (read : String → Option Address) (remote : String) (nodes : List String)
    (router : Spec.Kind) :
    ∃ verdict, judge read remote nodes router = ok verdict ∧
      absVerdict verdict = Spec.parse read remote nodes router := by
  unfold judge nameOf nodesOf Spec.parse
  cases (read remote).isSome <;> by_cases hBlank : remote = "" <;>
    cases Spec.anyMalformed read nodes <;> by_cases hEmpty : nodes = [] <;> cases router <;>
    simp [hBlank, hEmpty, deploy_parse_verdict.DeployParseVerdict.of, shapeOf, absVerdict]

/- Informal: an address in `remote` decides alone, whatever `target.nodes` and the router are. -/
theorem remote_key_takes_precedence_over_target_nodes (read : String → Option Address)
    (remote : String) (node : Address) (h : read remote = some node) (nodes : List String)
    (router : Spec.Kind) : judge read remote nodes router = ok .UseRemoteScope := by
  simp [judge, nameOf, h, deploy_parse_verdict.DeployParseVerdict.of]

/- Informal: a text in `remote` that is no address is always refused, and nothing else is refused so. -/
theorem unparseable_remote_key_always_errors (read : String → Option Address) (remote : String)
    (nodes : List String) (router : Spec.Kind) :
    judge read remote nodes router = ok .RefuseNodeName ↔ read remote = none ∧ remote ≠ "" := by
  unfold judge nameOf
  cases hRead : read remote <;> by_cases hBlank : remote = "" <;>
    cases nodesOf read nodes <;> cases shapeOf router <;>
    simp [hBlank, deploy_parse_verdict.DeployParseVerdict.of]

/- Informal: one item of `target.nodes` that is no address fails the section for every router. -/
theorem malformed_target_node_fails_every_router (read : String → Option Address)
    (hBlank : read "" = none) (nodes : List String) (node : String) (hIn : node ∈ nodes)
    (hNode : read node = none) (router : Spec.Kind) :
    judge read "" nodes router = ok .RefuseTargetNodes := by
  have hAny : Spec.anyMalformed read nodes = true :=
    List.any_eq_true.mpr ⟨node, hIn, by simp [hNode]⟩
  simp [judge, nameOf, nodesOf, hBlank, hAny, deploy_parse_verdict.DeployParseVerdict.of]

/- Informal: a router is wrapped exactly when it is a pool, `remote` is blank, and `target.nodes` has
items that are all addresses. -/
theorem target_nodes_wraps_only_pools_never_groups_or_no_router (read : String → Option Address)
    (remote : String) (nodes : List String) (router : Spec.Kind) :
    judge read remote nodes router = ok .WrapPool ↔
      read remote = none ∧ remote = "" ∧ nodes ≠ [] ∧ (∀ node ∈ nodes, (read node).isSome) ∧
        router = .pool := by
  have hAll : (∀ node ∈ nodes, (read node).isSome) ↔ Spec.anyMalformed read nodes = false := by
    simp [Spec.anyMalformed, Option.isSome_iff_ne_none]
  rw [hAll]
  unfold judge nameOf nodesOf
  cases hRead : read remote <;> by_cases hBlank : remote = "" <;>
    cases Spec.anyMalformed read nodes <;> by_cases hEmpty : nodes = [] <;> cases router <;>
    simp [hBlank, hEmpty, deploy_parse_verdict.DeployParseVerdict.of, shapeOf]

/- Informal: a remote pool is never layered over a remote pool around a remote pool, at any depth, and
is layered over every other router. -/
theorem nested_remote_router_always_rejected (other : Spec.Router) :
    router_fallback_verdict.RouterFallbackVerdict.of other.isRemote other.wrapsRemote =
        ok .RefuseNested ↔ ∃ inner, other = .remote (.remote inner) := by
  match other with
  | .plain => simp [Spec.Router.isRemote, router_fallback_verdict.RouterFallbackVerdict.of]
  | .remote .plain => simp [Spec.Router.isRemote, Spec.Router.wrapsRemote,
      router_fallback_verdict.RouterFallbackVerdict.of]
  | .remote (.remote inner) => simp [Spec.Router.isRemote, Spec.Router.wrapsRemote,
      router_fallback_verdict.RouterFallbackVerdict.of]

/-- What a path begins with. -/
def headOf : List String → path_head.PathHead
  | [] => .End
  | head :: _ =>
    if head = "remote" then .Remote else if head = "user" then .User
    else if head = "system" then .System else .Other

theorem hop_elements : remote_path_strip.RemotePathStrip.HOP_ELEMENTS.val = 3 := by
  simp [remote_path_strip.RemotePathStrip.HOP_ELEMENTS]

/-- The search that takes the extracted step until it ends. Lean accepts it because a hop makes the path
shorter. -/
def search (path : List String) (belowHop : Bool) : Result (Option (List String)) :=
  match path with
  | [] => do
    let _ ← remote_path_strip.RemotePathStrip.of (headOf []) belowHop
    ok none
  | head :: rest => do
    let step ← remote_path_strip.RemotePathStrip.of (headOf (head :: rest)) belowHop
    match step with
    | .LookUpBelow => ok (some rest)
    | .NoDeployment => ok none
    | .DropHop => search ((head :: rest).drop remote_path_strip.RemotePathStrip.HOP_ELEMENTS.val) true
  termination_by path.length
  decreasing_by
    rw [hop_elements]
    simp only [List.length_drop, List.length_cons]
    exact Nat.sub_lt (Nat.succ_pos _) (Nat.succ_pos _)

/- Informal: below a hop the search is `lookupRemotes`. -/
theorem search_below_hop (path : List String) :
    search path true = ok (Spec.lookupRemotes path) := by
  match path with
  | [] => rw [search, Spec.lookupRemotes]; simp [headOf, remote_path_strip.RemotePathStrip.of]
  | head :: rest =>
    rw [search, Spec.lookupRemotes]
    by_cases hRemote : head = "remote"
    · have ih := search_below_hop (rest.drop 2)
      simpa [headOf, hRemote, remote_path_strip.RemotePathStrip.of, hop_elements] using ih
    · by_cases hUser : head = "user"
      · simp [headOf, hUser, remote_path_strip.RemotePathStrip.of]
      · by_cases hSystem : head = "system" <;>
          simp [headOf, hRemote, hUser, hSystem, remote_path_strip.RemotePathStrip.of]
  termination_by path.length
  decreasing_by
    simp only [List.length_drop, List.length_cons]
    exact Nat.lt_succ_of_le (Nat.sub_le _ _)

/- Informal: the whole search is the lookup of `actorOf`, for every path. -/
theorem lookup_refines (path : List String) : search path false = ok (Spec.lookup path) := by
  match path with
  | [] => rw [search]; simp [headOf, remote_path_strip.RemotePathStrip.of, Spec.lookup]
  | head :: rest =>
    by_cases hRemote : head = "remote"
    · rw [search]
      simp [headOf, hRemote, remote_path_strip.RemotePathStrip.of, hop_elements, search_below_hop,
        Spec.lookup, Spec.lookupRemotes]
    · rw [search]
      by_cases hUser : head = "user"
      · simp [headOf, hUser, remote_path_strip.RemotePathStrip.of, Spec.lookup]
      · by_cases hSystem : head = "system" <;>
          simp [headOf, hRemote, hUser, hSystem, remote_path_strip.RemotePathStrip.of, Spec.lookup]

theorem lookup_remotes_of_hops (hops : List (String × String)) (rest : List String) :
    Spec.lookupRemotes (Spec.hops hops ++ rest) = Spec.lookupRemotes rest := by
  induction hops with
  | nil => simp [Spec.hops]
  | cons hop more ih =>
    rw [Spec.hops, List.cons_append, Spec.lookupRemotes]
    simpa using ih

/- Informal: any number of hops is dropped, three elements each, and what is behind `user` is looked up.
Behind a hop `system` has no deployment. -/
theorem lookup_remotes_strips_exact_triples_and_terminates (hops : List (String × String))
    (rest : List String) :
    search (Spec.hops hops ++ "user" :: rest) false = ok (some rest) ∧
      search (Spec.hops hops ++ "system" :: rest) false =
        ok (if hops = [] then some rest else none) := by
  rw [lookup_refines, lookup_refines]
  cases hops with
  | nil => simp [Spec.hops, Spec.lookup]
  | cons hop more =>
    have behind := lookup_remotes_of_hops (hop :: more)
    simp only [Spec.hops, List.cons_append] at behind ⊢
    simp [Spec.lookup, behind, Spec.lookupRemotes]

end RemoteDeployer.Proofs
