-- SPDX-License-Identifier: Apache-2.0
import CrateBoundary.Funs

/-! Proofs for the cluster family (#884). The statements come from the crate map and the diagram of
`docs/design/cluster-port-plan.md`, Section 2, and from the module dependencies in `build.sbt` of
Apache Pekko v2.0.0. `arrows` holds only the drawn edges. The proofs compare the extracted decision
with the paths of that graph, minus the edges that `Withheld` names. -/

open Aeneas Aeneas.Std Result
namespace crate_boundary_domain.cluster
open cluster_crate cluster_target cluster_source cluster_name cluster_verdict cluster_family
  dependency_kind

deriving instance DecidableEq for ClusterCrate
deriving instance DecidableEq for ClusterTarget
deriving instance DecidableEq for DependencyKind

/-- The drawn edges of Section 2. A bundle wires its kernel to the adaptors and to the bundles of the
layers below. The lines are those of Pekko's `build.sbt`. -/
def arrows : ClusterTarget → List ClusterTarget
  | .ActorKernel => [.ActorPort, .ActorKernelDomain]
  | .ActorTyped => [.ActorKernel]
  | .ActorBundle => [.ActorKernel]
  | .RemoteKernel => [.ActorKernel]
  | .RemoteBundle => [.RemoteKernel, .ActorBundle]
  -- `coordination` on `actor` (622-623)
  | .Cluster .Coordination => [.ActorKernel, .Cluster .CoordinationDomain]
  -- `cluster` on `remote` and `coordination` (160-163); config by the decision Q3 of the plan
  | .Cluster .ClusterKernel =>
    [.Cluster .ClusterDomain, .RemoteKernel, .Cluster .Coordination, .ConfigKernel]
  | .Cluster .ClusterBundle => [.Cluster .ClusterKernel, .RemoteBundle]
  -- `cluster-tools` on `cluster` and `coordination` (205-208)
  | .Cluster .ClusterTools => [.Cluster .ClusterKernel, .Cluster .Coordination]
  -- `distributed-data` on `cluster` (216-217)
  | .Cluster .DdataKernel =>
    [.Cluster .ClusterKernel, .Cluster .DdataDomain, .Cluster .DdataPort]
  | .Cluster .DdataAdaptorLmdb => [.Cluster .DdataPort]
  | .Cluster .DdataBundle =>
    [.Cluster .DdataKernel, .Cluster .DdataAdaptorLmdb, .Cluster .ClusterBundle]
  -- `cluster-typed` on `actor-typed`, `cluster`, `cluster-tools`, `distributed-data` (548-553)
  | .Cluster .ClusterTyped =>
    [.ActorTyped, .Cluster .ClusterKernel, .Cluster .ClusterTools, .Cluster .DdataKernel]
  -- `cluster-sharding` on `cluster`, `distributed-data`, `cluster-tools` (188-197)
  | .Cluster .ShardingKernel =>
    [.Cluster .ClusterKernel, .Cluster .DdataKernel, .Cluster .ClusterTools,
      .Cluster .ShardingDomain]
  | .Cluster .ShardingBundle =>
    [.Cluster .ShardingKernel, .Cluster .ClusterBundle, .Cluster .DdataBundle]
  -- `cluster-sharding-typed` on `cluster-typed` and `cluster-sharding` (567-573)
  | .Cluster .ShardingTyped => [.Cluster .ClusterTyped, .Cluster .ShardingKernel]
  | _ => []

/-- A path of at least one drawn edge. -/
inductive Reaches : ClusterTarget → ClusterTarget → Prop where
  | one {a b} : b ∈ arrows a → Reaches a b
  | more {a b c} : b ∈ arrows a → Reaches b c → Reaches a c

/-- The height of a crate in the diagram. -/
def height : ClusterTarget → Nat
  | .ActorKernel => 1
  | .ActorTyped | .ActorBundle | .RemoteKernel | .Cluster .Coordination => 2
  | .RemoteBundle | .Cluster .ClusterKernel => 3
  | .Cluster .DdataAdaptorLmdb => 1
  | .Cluster .ClusterBundle | .Cluster .ClusterTools | .Cluster .DdataKernel => 4
  | .Cluster .DdataBundle | .Cluster .ClusterTyped | .Cluster .ShardingKernel => 5
  | .Cluster .ShardingBundle | .Cluster .ShardingTyped => 6
  | _ => 0

theorem arrow_lowers : ∀ a, ∀ b ∈ arrows a, height b < height a := by
  intro a
  cases a with
  | Cluster c => cases c <;> decide
  | _ => decide

/-- The diagram has no cycle: every path goes down. -/
theorem reaches_lowers {a b : ClusterTarget} (h : Reaches a b) : height b < height a := by
  induction h with
  | one h => exact arrow_lowers _ _ h
  | more h _ ih => exact Nat.lt_trans ih (arrow_lowers _ _ h)

/-- The crates on the paths of at most `n` edges. -/
def within : Nat → ClusterTarget → List ClusterTarget
  | 0, _ => []
  | n + 1, a => arrows a ++ (arrows a).flatMap (within n)

theorem reaches_of_within : ∀ n a b, b ∈ within n a → Reaches a b := by
  intro n
  induction n with
  | zero => intro a b h; cases h
  | succ n ih =>
    intro a b h
    rcases List.mem_append.mp h with h | h
    · exact .one h
    · obtain ⟨ c, hc, hb ⟩ := List.mem_flatMap.mp h
      exact .more hc (ih c b hb)

theorem within_of_reaches {a b : ClusterTarget} (h : Reaches a b) :
    ∀ n, height a ≤ n → b ∈ within n a := by
  induction h with
  | one h =>
    intro n hn
    have low := arrow_lowers _ _ h
    cases n with
    | zero => exact absurd (Nat.lt_of_lt_of_le low hn) (Nat.not_lt_zero _)
    | succ n => exact List.mem_append.mpr (.inl h)
  | more h _ ih =>
    intro n hn
    have low := Nat.lt_of_lt_of_le (arrow_lowers _ _ h) hn
    cases n with
    | zero => exact absurd low (Nat.not_lt_zero _)
    | succ n =>
      exact List.mem_append.mpr
        (.inr (List.mem_flatMap.mpr ⟨ _, h, ih n (Nat.le_of_lt_succ low) ⟩))

/-- No path is longer than the greatest height, so the paths can be enumerated. -/
theorem reaches_iff (a b : ClusterTarget) : Reaches a b ↔ b ∈ within 6 a := by
  refine ⟨ fun h => within_of_reaches h 6 ?_, reaches_of_within 6 a b ⟩
  cases a with
  | Cluster c => cases c <;> decide
  | _ => decide

instance (a b : ClusterTarget) : Decidable (Reaches a b) :=
  decidable_of_iff _ (reaches_iff a b).symm

/-- The crates that wire a kernel to its adaptors. -/
def Bundle (c : ClusterCrate) : Prop := c = .ClusterBundle ∨ c = .DdataBundle ∨ c = .ShardingBundle

/-- The domain and port crates, which are translated to Lean or have no dependencies by design. -/
def Pure (c : ClusterCrate) : Prop :=
  c = .CoordinationDomain ∨ c = .ClusterDomain ∨ c = .DdataDomain ∨ c = .ShardingDomain ∨
    c = .DdataPort

instance (c : ClusterCrate) : Decidable (Bundle c) :=
  inferInstanceAs (Decidable (_ ∨ _))
instance (c : ClusterCrate) : Decidable (Pure c) :=
  inferInstanceAs (Decidable (_ ∨ _))

/-- The paths of the diagram that a crate must not shorten to a direct dependency. -/
def Withheld (c : ClusterCrate) (t : ClusterTarget) : Prop :=
  -- Only the cluster kernel and the bundles may use config (Q3).
  (t = .ConfigKernel ∧ c ≠ .ClusterKernel ∧ ¬ Bundle c) ∨
  -- The judgments of a lease belong to the lease API, which applies them.
  (t = .Cluster .CoordinationDomain ∧ c ≠ .Coordination) ∨
  -- The port of the durable store belongs to distributed data.
  (t = .Cluster .DdataPort ∧ c ≠ .DdataKernel ∧ c ≠ .DdataAdaptorLmdb ∧ c ≠ .DdataBundle) ∨
  -- A bundle names no domain crate, and of the actor layer only the kernel and the bundle.
  (Bundle c ∧ t ∈ [.ActorPort, .ActorKernelDomain, .Cluster .ClusterDomain, .Cluster .DdataDomain,
    .Cluster .ShardingDomain]) ∨
  -- The upper bundles get the actor host, remoting and the leases from the cluster bundle.
  ((c = .DdataBundle ∨ c = .ShardingBundle) ∧
    t ∈ [.ActorBundle, .RemoteKernel, .RemoteBundle, .Cluster .Coordination]) ∨
  -- The sharding bundle gets the durable store from the bundle of distributed data.
  (c = .ShardingBundle ∧ t = .Cluster .DdataAdaptorLmdb) ∨
  -- Distributed data takes no lease, and typed sharding takes leases and remoting from the crates below.
  (c = .DdataKernel ∧ t = .Cluster .Coordination) ∨
  (c = .ShardingTyped ∧ (t = .Cluster .Coordination ∨ t = .RemoteKernel))

instance (c : ClusterCrate) (t : ClusterTarget) : Decidable (Withheld c t) :=
  inferInstanceAs (Decidable (_ ∨ _))

/-- What a crate of the family may depend on inside the repository. -/
def Permitted (c : ClusterCrate) (t : ClusterTarget) : Prop :=
  Reaches (.Cluster c) t ∧ ¬ Withheld c t

instance (c : ClusterCrate) (t : ClusterTarget) : Decidable (Permitted c t) :=
  inferInstanceAs (Decidable (_ ∧ _))

/-- A crate from outside the repository, `parking_lot` excepted. -/
def FromOutside (t : ClusterTarget) : Prop := t = .LoggingFacade ∨ t = .OtherExternal

/-- Registration: the source of a package is a function of its name for every combination of facts, and
a name of the family without a registered crate is reported, never let through as another package. -/
theorem registration_spec (n : ClusterName) :
    source_of n ⦃ s =>
      (∀ c, s = .Registered c ↔ n.registered = some c) ∧
      (s = .Unregistered ↔ n.registered = none ∧ n.in_family = true) ∧
      (s = .Persistence ↔
        n.registered = none ∧ n.in_family = false ∧ n.in_persistence = true) ∧
      (s = .Outside ↔
        n.registered = none ∧ n.in_family = false ∧ n.in_persistence = false) ⦄ := by
  obtain ⟨ r, f, p ⟩ := n
  cases r <;> cases f <;> cases p <;> simp [source_of]

/-- The table of the directions is the diagram without the withheld paths. -/
theorem directs_to_spec (c : ClusterCrate) (t : ClusterTarget) :
    directs_to c t = ok (if Permitted c t then true else false) := by
  cases t with
  | Cluster d =>
    cases c <;> cases d <;> split <;> rename_i p <;>
      first | rfl | exact absurd p (by decide +kernel)
  | _ =>
    cases c <;> split <;> rename_i p <;>
      first | rfl | exact absurd p (by decide +kernel)

theorem unnamed_not_permitted (c : ClusterCrate) :
    ¬ Permitted c .ParkingLot ∧ ¬ Permitted c .OtherLocal := by
  cases c <;> decide +kernel

/-- Dependency direction, for every registered crate, every target in the repository, `parking_lot`,
and every kind: a dependency passes exactly when the diagram has a path to it that is not withheld,
and every other one is reported. -/
theorem direction_spec (c : ClusterCrate) (t : ClusterTarget) (k : DependencyKind)
    (h : ¬ FromOutside t) :
    edge_verdict (.Registered c) t k = ok (if Permitted c t then .Allowed else .WrongDirection) := by
  cases t with
  | LoggingFacade => exact absurd (.inl rfl) h
  | OtherExternal => exact absurd (.inr rfl) h
  | ParkingLot => simp [edge_verdict, outbound_verdict, (unnamed_not_permitted c).1]
  | OtherLocal => simp [edge_verdict, outbound_verdict, (unnamed_not_permitted c).2]
  | _ =>
    simp only [edge_verdict, outbound_verdict, directs_to_spec, bind_ok]
    split <;> simp

/-- An allowed dependency inside the repository is a path of the diagram that is not withheld. -/
theorem allowed_iff_permitted (c : ClusterCrate) (t : ClusterTarget) (k : DependencyKind)
    (h : ¬ FromOutside t) : edge_verdict (.Registered c) t k = ok .Allowed ↔ Permitted c t := by
  rw [direction_spec c t k h]
  split <;> simp [*]

/-- Crates from outside the repository: none in a domain or port crate, only for the tests of the LMDB
adaptor, any in a bundle, and everywhere else any but a logging facade. -/
theorem external_spec (c : ClusterCrate) (t : ClusterTarget) (k : DependencyKind)
    (h : FromOutside t) :
    (Pure c → edge_verdict (.Registered c) t k = ok .WrongDirection) ∧
    (c = .DdataAdaptorLmdb →
      edge_verdict (.Registered c) t k = ok (if k = .Dev then .Allowed else .UnapprovedExternal)) ∧
    (Bundle c → edge_verdict (.Registered c) t k = ok .Allowed) ∧
    (¬ Pure c → c ≠ .DdataAdaptorLmdb → ¬ Bundle c →
      edge_verdict (.Registered c) t k =
        ok (if t = .LoggingFacade then .FacadeInKernel else .Allowed)) := by
  rcases h with rfl | rfl <;> cases c <;> cases k <;>
    simp [Pure, Bundle, edge_verdict, outbound_verdict, external_verdict]

/-- A domain or port crate depends on nothing, of any kind and on any crate. -/
theorem pure_crates_take_nothing (c : ClusterCrate) (t : ClusterTarget) (k : DependencyKind)
    (h : Pure c) : edge_verdict (.Registered c) t k = ok .WrongDirection := by
  by_cases o : FromOutside t
  · exact (external_spec c t k o).1 h
  · have none : ¬ Permitted c t := by
      intro p
      rcases h with rfl | rfl | rfl | rfl | rfl <;> cases p.1 <;> contradiction
    simp [direction_spec c t k o, none]

/-- No crate depends on `parking_lot`, and none on a repository crate that the plan does not name. -/
theorem unnamed_crates_rejected (c : ClusterCrate) (k : DependencyKind) :
    edge_verdict (.Registered c) .ParkingLot k = ok .WrongDirection ∧
      edge_verdict (.Registered c) .OtherLocal k = ok .WrongDirection := by
  simp [edge_verdict, outbound_verdict]

theorem arrows_permitted (c : ClusterCrate) : ∀ t ∈ arrows (.Cluster c), Permitted c t := by
  cases c <;> decide +kernel

/-- An edge drawn in the diagram is allowed. -/
theorem arrows_allowed (c : ClusterCrate) (t : ClusterTarget) (k : DependencyKind)
    (h : t ∈ arrows (.Cluster c)) : edge_verdict (.Registered c) t k = ok .Allowed := by
  refine (allowed_iff_permitted c t k ?_).mpr (arrows_permitted c t h)
  rintro (rfl | rfl) <;> revert h <;> cases c <;> decide

/-- An allowed dependency between two cluster crates goes down in the diagram, so the family cannot get
a cycle. -/
theorem allowed_lowers (c d : ClusterCrate) (k : DependencyKind)
    (h : edge_verdict (.Registered c) (.Cluster d) k = ok .Allowed) :
    height (.Cluster d) < height (.Cluster c) :=
  reaches_lowers ((allowed_iff_permitted c _ k (by simp [FromOutside])).mp h).1

/-- Only a bundle depends on a bundle. -/
theorem bundles_named_by_bundles (c d : ClusterCrate) (k : DependencyKind) (hd : Bundle d)
    (h : edge_verdict (.Registered c) (.Cluster d) k = ok .Allowed) : Bundle c := by
  have p := (allowed_iff_permitted c _ k (by simp [FromOutside])).mp h
  revert p
  rcases hd with rfl | rfl | rfl <;> cases c <;> decide +kernel

/-- Only the cluster kernel and the bundles reach the config kernel (Q3). -/
theorem config_kernel_users (c : ClusterCrate) (k : DependencyKind) :
    edge_verdict (.Registered c) .ConfigKernel k = ok .Allowed ↔ c = .ClusterKernel ∨ Bundle c := by
  rw [allowed_iff_permitted c _ k (by simp [FromOutside])]
  cases c <;> decide +kernel

/-- The edges into the family from outside: a persistence crate reaches no cluster crate, and any other
package reaches no domain crate. All other edges are left to the other tables. -/
theorem inbound_spec (s : ClusterSource) (t : ClusterTarget) (k : DependencyKind)
    (h : ∀ c, s ≠ .Registered c) :
    edge_verdict s t k ⦃ v =>
      (v = .Allowed ∨ v = .WrongDirection) ∧
      (v = .WrongDirection ↔ ∃ d, t = .Cluster d ∧
        (s = .Persistence ∨ d = .CoordinationDomain ∨ d = .ClusterDomain ∨ d = .DdataDomain ∨
          d = .ShardingDomain)) ⦄ := by
  cases s with
  | Registered c => exact absurd rfl (h c)
  | _ =>
    cases t with
    | Cluster d => cases d <;> simp [edge_verdict]
    | _ => simp [edge_verdict]

end crate_boundary_domain.cluster
