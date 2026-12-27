/- The rules of `crates/cluster-sharding/domain/specs/interface/shard_allocation_contract.qnt`,
`coordinator_state_contract.qnt` and `entity_state_table_contract.qnt`, with the lines of Apache Pekko
v2.0.0 that each of them translates. -/
import ClusterShardingDomain.Types

namespace ClusterShardingDomain.Spec

open Aeneas.Std fraktor_cluster_sharding_domain
open allocation.host_status allocation.rebalance_member allocation.rebalance_round
open coordinator.coordinator_state coordinator.region_shards coordinator.coordinator_domain_event
open entity.entity_state

deriving instance DecidableEq for HostStatus

/-- `LeavingClusterStatuses` (`ClusterShardAllocationMixin.scala:42`). -/
def leaving : List HostStatus := [.Leaving, .Exiting, .Down]

/-- `JoiningCluster` (`ClusterShardAllocationMixin.scala:41`). -/
def joining : List HostStatus := [.Joining, .WeaklyUp]

/-- `ShardSuitabilityOrdering.compare` (`ClusterShardAllocationMixin.scala:47-62`). `versions` is the
comparison of the two versions, in the order of the arguments. -/
def suitability (x y : HostStatus) (versions : Ordering) (shardsX shardsY : Nat) : Ordering :=
  if x ≠ y then compare (decide (x ∈ leaving)) (decide (y ∈ leaving))
  else versions.swap.then (compare shardsX shardsY)

/-- The step of `regionEntries.min(ordering)`: the earlier entry stays unless it is greater
(`AbstractLeastShardAllocationStrategy.scala:80-84`). -/
def better {α : Type} (order : α → α → Ordering) (best entry : α) : α :=
  if order best entry = .gt then entry else best

/-- `regionEntries.min(ordering)`, without a result for no region. -/
def least {α : Type} (order : α → α → Ordering) : List α → Option α
  | [] => none
  | entry :: entries => some (entries.foldl (better order) entry)

/-- A member of the own data centre that is unreachable, joining or weakly up
(`ClusterShardAllocationMixin.scala:88-93`). -/
def blocks (m : RebalanceMember) : Prop :=
  m.same_data_center = true ∧ (m.unreachable = true ∨ m.status ∈ joining)

/-- `isAGoodTimeToRebalance` (`ClusterShardAllocationMixin.scala:77-97`). -/
def goodTime {V : Type} (versions : List V) (order : V → V → Ordering) (members : List RebalanceMember) : Prop :=
  ∃ first, versions.head? = some first ∧ (∀ v ∈ versions, order v first = .eq) ∧ ∀ m ∈ members, ¬ blocks m

/-- `limit` (`LeastShardAllocationStrategy.scala:63-64`). -/
def limit (round : RebalanceRound) : Nat := max 1 (min round.relative_share.val round.absolute_limit.val)

/-- The number of shards of the deprecated strategy (`ShardCoordinator.scala:352-358`). -/
def deprecatedCount (threshold simultaneous most fewest inProgress : Nat) : Nat :=
  min (min (most - fewest - threshold) threshold) (simultaneous - inProgress)

/-- The names of the states of an entity (`Shard.scala:198-287`). -/
inductive Kind where
  | noState | rememberedButNotCreated | rememberingStart | rememberingStop | active | passivating | waitingForRestart
  deriving DecidableEq

/-- The name of a state. -/
def kind {A : Type} : EntityState A → Kind
  | .NoState => .noState
  | .RememberedButNotCreated => .rememberedButNotCreated
  | .RememberingStart _ => .rememberingStart
  | .RememberingStop => .rememberingStop
  | .Active _ => .active
  | .Passivating _ => .passivating
  | .WaitingForRestart => .waitingForRestart

/-- The table of transitions of `EntityState` (`Shard.scala:198-287`). -/
def successors (remember : Bool) : Kind → List Kind
  | .noState => .rememberingStart :: if remember then [.rememberedButNotCreated] else [.active]
  | .rememberedButNotCreated => [.active, .rememberingStop]
  | .rememberingStart => [.active, .rememberingStart]
  | .rememberingStop => [.noState]
  | .active => .passivating :: .waitingForRestart :: if remember then [] else [.noState]
  | .passivating => .rememberingStop :: if remember then [] else [.noState]
  | .waitingForRestart => [.rememberingStart, .active]

/-- What holds in every state of the coordinator (`ShardCoordinator.scala:491-561`): a region is
registered once, a shard has one home, a shard without a home is in no region, and without remembered
entities no such shard is kept. -/
structure Consistent {R S : Type} (s : CoordinatorState R S) : Prop where
  regionsUnique : s.regions.val.Pairwise fun a b => a.region ≠ b.region
  homesUnique : s.regions.val.Pairwise fun a b => ∀ x ∈ a.shards.val, x ∉ b.shards.val
  homeless : ∀ x ∈ s.unallocated_shards.val, ∀ a ∈ s.regions.val, x ∉ a.shards.val
  forgotten : s.remember_entities = false → s.unallocated_shards.val = []

/-- Every collection has room for one more element of the number type of Rust. -/
structure Fits {R S : Type} (s : CoordinatorState R S) : Prop where
  regions : s.regions.val.length < Usize.max
  proxies : s.region_proxies.val.length < Usize.max
  shards : s.unallocated_shards.val.length + (s.regions.val.map fun a => a.shards.val.length).sum < Usize.max

/-- The `require` of each event (`ShardCoordinator.scala:524-560`). -/
def Requires {R S : Type} (s : CoordinatorState R S) : CoordinatorDomainEvent R S → Prop
  | .ShardRegionRegistered r => ∀ a ∈ s.regions.val, a.region ≠ r
  | .ShardRegionProxyRegistered r => r ∉ s.region_proxies.val
  | .ShardRegionTerminated r => ∃ a ∈ s.regions.val, a.region = r
  | .ShardRegionProxyTerminated r => r ∈ s.region_proxies.val
  | .ShardHomeAllocated x r => (∃ a ∈ s.regions.val, a.region = r) ∧ ∀ a ∈ s.regions.val, x ∉ a.shards.val
  | .ShardHomeDeallocated x => ∃ a ∈ s.regions.val, x ∈ a.shards.val
  | .ShardCoordinatorInitialized => True

/-- What each event leaves behind (`ShardCoordinator.scala:524-560`). -/
def Effect {R S : Type} (s s' : CoordinatorState R S) : CoordinatorDomainEvent R S → Prop
  | .ShardRegionRegistered r => ∃ a, s'.regions.val = s.regions.val ++ [a] ∧ a.region = r ∧ a.shards.val = []
  | .ShardRegionProxyRegistered r => s'.region_proxies.val = s.region_proxies.val ++ [r]
  | .ShardRegionTerminated r =>
      (∀ a, a ∈ s'.regions.val ↔ a ∈ s.regions.val ∧ a.region ≠ r) ∧
      ∀ x, x ∈ s'.unallocated_shards.val ↔ x ∈ s.unallocated_shards.val ∨
        (s.remember_entities = true ∧ ∃ a ∈ s.regions.val, a.region = r ∧ x ∈ a.shards.val)
  | .ShardRegionProxyTerminated r => ∀ p, p ∈ s'.region_proxies.val ↔ p ∈ s.region_proxies.val ∧ p ≠ r
  | .ShardHomeAllocated x r =>
      (∃ a ∈ s'.regions.val, a.region = r ∧ x ∈ a.shards.val) ∧ x ∉ s'.unallocated_shards.val
  | .ShardHomeDeallocated x =>
      (∀ a ∈ s'.regions.val, x ∉ a.shards.val) ∧ (s.remember_entities = true → x ∈ s'.unallocated_shards.val)
  | .ShardCoordinatorInitialized => s' = s

end ClusterShardingDomain.Spec
