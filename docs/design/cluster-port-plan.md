# Cluster Porting Plan: Crates, State Owners, Verification, and Phases (#884)

English | [日本語](cluster-port-plan.ja.md)

- Status: Design approved on 2026-12-23. On 2026-12-27 the owner approved the start of the implementation for the parts that do not need the remote layer (lane A in section 9). The same day the owner approved all seven items of section 9.8. The kernel slices wait for #2804 and for the approval of the design in sections 9.3 to 9.7.
- Source: the text of #884. Sections 1 to 9 have the same numbers here and there. The design was revised on 2026-12-24 so that the execution model also follows Pekko: sections 3.1 and 3.2 and the conditions for a phase design in section 9 are new, and sections 2, 4, 5.1 and 6.4 to 6.6 changed with them. The same day the owner approved Pekko HTTP as a reference (D7) and LMDB as a dependency (D8), and a review corrected sections 2, 3.1, 3.2, 4, 6.4 and 9. On 2026-12-27 section 9 was rewritten around three milestones and got the design tables for the first one, the owner made four decisions (Q1 to Q4), and sections 2, 3, 4, 6.1, 8 and 10 were brought up to date.
- Related: #886 (Persistence). Pekko's `cluster-sharding` module depends on `persistence`.
- Evidence: statements about the behavior of Pekko and Pekko Management come from reading the code. None of them has been run.

Versions and paths:

- fraktor-rs paths and lines refer to `main` at `bd6ceba03`. In section 9, and where a text says so, they refer to `5c40a3f9aa` (2026-12-27).
- Pekko paths and lines refer to v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`).
- Pekko paths are shortened. `cluster/X.scala` and a bare `X.scala` mean the main source file with that name in the module being described. `cluster-sharding.md` and `cluster-sharding-concepts.md` are in `docs/src/main/paradox/typed/`, and `rolling-updates.md` is in `docs/src/main/paradox/additional/`.
- Apache Pekko Management paths and lines refer to its v2.0.0 (`6835c9e7f3ca43d4929e13ab80f098fdf8ebdb4a`), a separate repository. They start with `mgmt:` and give the file name only. `mgmt:<module>/reference.conf` is `<module>/src/main/resources/reference.conf`. Of two files with the same name, the one in `scaladsl` or `rolling-update-kubernetes` is meant.

## Summary

1. **Scope.** Port the cluster modules of Pekko v2.0.0, from membership to sharding, and add cluster management that follows Pekko Management v2.0.0 (section 1). Virtual actors are deferred (D1). Clusters that also contain Pekko nodes are not supported (D4).
2. **Crates.** They follow Pekko's modules and dependencies. There is no `fraktor-cluster-port` at first, and the cluster kernel may use the config parser (Q3). Each module is ported classic first, and its typed API is a crate on top (section 2).
3. **State and execution.** Each state belongs to one actor, as in Pekko (section 3). The actors start in the same places and run on the same dispatchers and schedulers as in Pekko (section 3.1). What cannot be built as in Pekko needs an approval first (section 3.2).
4. **Sharding.** The first release has the option to run the coordinator on its own nodes (section 5) and the support for rolling updates (section 6.4). Section 7 states what sharding guarantees and where that ends.
5. **Verification.** Section 8 gives each claim a place: Lean, Quint, a replay on the real path, or a multi-node test. Contracts and internal steps are separate models.
6. **Order.** Cluster on several nodes (M1), classic sharding (M2), typed sharding (M3), each with only the parts of the other modules that it needs. Remembered entities come right after M3 (Q2). Section 9 lists what must exist first, the slices, and the complete design tables of M1.

## 1. Goal and scope

Port the cluster modules of Apache Pekko v2.0.0, and add one part that is not in Pekko core:

1. **Pekko v2.0.0 cluster modules.** Membership, downing, singleton, publish-subscribe, distributed data, sharding, and their typed APIs.
2. **Cluster management.** Bootstrap, HTTP endpoints for health checks and cluster state, and the Kubernetes parts. These follow Apache Pekko Management v2.0.0, a separate Apache-2.0 project (D6).

All members of a cluster are fraktor nodes. A cluster that also has Apache Pekko nodes on the JVM is not supported (D4).

Virtual actors (actors addressed by identity and activated on demand, often called grains) are not in this scope. Offering them next to sharding would make users face a hard choice at the very start, and placement without a coordinator would need a handover protocol of its own. This is reconsidered when a real use appears that Cluster Sharding cannot serve. See D1 and the [appendix](#appendix-virtual-actors-deferred).

`fraktor-edge` (#2062) is a separate proposal. An edge node is not a cluster member in this design, and no `fraktor-edge-*` crate depends on a cluster crate or the reverse.

### Workspace rules that apply

- Crate names have no `-rs` suffix.
- A `*-domain` crate is `no_std`, has no dependencies, and has Lean 4 proofs.
- A `*-port` crate is `no_std` and has no dependencies.
- A `*-kernel` crate is `no_std` with `alloc`, has no logging facade, and runs no user callback while it holds a lock.
- Code that opens sockets, DNS clients and Kubernetes clients live only in `*-adaptor-*` crates.

## 2. Crate map, aligned with Pekko modules

A module is ported classic first. Its typed API is a separate crate on top, as in Pekko. Crate names are provisional.

| Pekko module | Pekko dependencies (`build.sbt`) | fraktor crates | Contents |
|---|---|---|---|
| `coordination` | actor (622-623) | `fraktor-coordination`, and `fraktor-coordination-kernel-domain` for its pure judgments | `Lease`, used by the lease downing strategy, singleton and sharding |
| `discovery` | actor (615-616) | `fraktor-discovery` | `ServiceDiscovery` with the config, aggregate and DNS methods |
| `cluster` | remote, coordination (160-163) | `fraktor-cluster-kernel-domain`, `-kernel`, and the bundle `fraktor-cluster` | Membership, gossip, reachability, failure detection, downing, `ClusterActorRefProvider`, `ClusterRemoteWatcher`, cluster-aware routers, `JoinConfigCompatChecker`, multiple data centers |
| `cluster-tools` | cluster, coordination (205-208) | `fraktor-cluster-tools` | Singleton, distributed publish-subscribe, cluster client |
| `distributed-data` | cluster (216-217) | `fraktor-distributed-data-kernel-domain`, `-port`, `-kernel`, an adaptor for the durable store, and the bundle | `Replicator`, the CRDTs and the durable store |
| `cluster-typed` | actor-typed, cluster, cluster-tools, distributed-data (548-553) | `fraktor-cluster-typed` | Typed `Cluster`, typed singleton, `ClusterReceptionist`, typed distributed data |
| `cluster-sharding` | cluster, distributed-data, persistence, cluster-tools (188-197) | `fraktor-cluster-sharding-kernel-domain`, `-kernel`, and the bundle | Coordinator, regions, shards, allocation, passivation, remembered entities, coordinator placement (5), rolling update support (6.4) |
| `cluster-sharding-typed` | cluster-typed, cluster-sharding, optional persistence-typed (567-573) | `fraktor-cluster-sharding-typed` | `ClusterSharding`, `EntityRef`, `ShardedDaemonProcess`, reliable delivery over sharding |
| `cluster-metrics` | cluster (175-177) | Not planned in the first roadmap | No other module above depends on it |
| `pki` | actor, for one annotation only (419-421) | `fraktor-pki` | Reads PEM data (`pki/.../PEMDecoder.scala:67`) and private keys in PKCS#1 or PKCS#8 form (`pki/.../DERPrivateKeyLoader.scala:47`). It does not exist in fraktor yet |
| Pekko Management: `management` | pekko-stream, pekko-http, and none of the cluster modules (`mgmt:project/Dependencies.scala:81-89`) | `fraktor-cluster-management-core` | The HTTP server, route providers, health checks (6.6) |
| Pekko Management: `management-pki` | pekko-pki, and none of the cluster modules (`mgmt:project/Dependencies.scala:91-93`) | `fraktor-cluster-management-pki` | TLS for clients: it trusts the certificates in a PEM file and enforces a minimum TLS version (`mgmt:PemManagersProvider.scala:165-202`) |
| Pekko Management: `management-cluster-bootstrap` | `management`, `management-pki`, cluster, discovery, pekko-http-core (`mgmt:project/Dependencies.scala:132-140`, `mgmt:build.sbt:157-168`) | `fraktor-cluster-management-bootstrap` | Bootstrap (6.6) |
| Pekko Management: `management-cluster-http` | `management`, cluster, cluster-sharding, pekko-http-core (`mgmt:project/Dependencies.scala:121-130`, `mgmt:build.sbt:145-155`) | `fraktor-cluster-management-http` | HTTP endpoints for the cluster and its shards, readiness check for the membership (6.6) |
| Pekko Management: `rolling-update-kubernetes` | `management-pki`, cluster, pekko-http (`mgmt:project/Dependencies.scala:142-149`, `mgmt:build.sbt:178-188`) | `fraktor-cluster-management-rolling-update` | `app-version` from Kubernetes, pod deletion cost (6.6) |
| Pekko Management: `discovery-kubernetes-api` | discovery, `management-pki`, pekko-stream, pekko-http (`mgmt:project/Dependencies.scala:57-63`, `mgmt:build.sbt:85-91`) | `fraktor-discovery-adaptor-kubernetes` | The Kubernetes method of `ServiceDiscovery` (6.5). It does not depend on the cluster |

The management crates follow the modules of Pekko Management one to one. A program that needs only health checks does not depend on the cluster, and only `fraktor-cluster-management-http` depends on sharding. HTTP comes from the crates of #2694, a port of Apache Pekko HTTP v2.0.1 on the streams of fraktor (D7): `fraktor-http-core` for pekko-http-core, `fraktor-http` for pekko-http, and `fraktor-http-adaptor-tokio` for sockets and TLS. That issue decides their names and their split. The code that talks to Kubernetes goes into adaptor crates (section 1), and a management crate is split for that where needed.

The LMDB store of distributed data is a crate of its own, provisionally `fraktor-distributed-data-adaptor-lmdb`. It is the only crate that depends on LMDB directly (D8). The bundle `fraktor-distributed-data` wires it like any other adaptor, so a program that uses the bundle also gets LMDB. Pekko is the same: its `distributed-data` module depends on `lmdbjava` (`project/Dependencies.scala:297`), and the LMDB store is the default (`distributed-data/src/main/resources/reference.conf:115`). The store does not run by default, because `durable.keys` is empty (`:98`) and the `Replicator` starts the store actor only if there are durable keys (`Replicator.scala:1334-1347`). Sharding sets `shard-*` for its own `Replicator` (`cluster-sharding/src/main/resources/reference.conf:406`), but uses it only with remembered entities (`ClusterSharding.scala:745-748`).

**No `fraktor-cluster-port` at first.** The cluster needs random numbers and a wall clock from its host, and `ExecutionHost` has both (`random_u64` and `wall_clock_millis`, `crates/actor/port/src/execution_host.rs:134`, `:139`). The monotonic time comes from `Clock` (`crates/actor/port/src/clock.rs:33`). `DowningProvider` cannot be in a port crate: it returns `Props` (`DowningProvider.scala:55-77`), and a port crate has no dependencies. The crate is created only when the cluster needs something from the operating system that no existing port offers. `fraktor-distributed-data-port` comes together with the durable store. It handles only keys as `Arc<str>` and bytes, so that it has no dependencies either.

The other modules of Pekko Management are not planned: the Kubernetes lease, log levels, and discovery through Consul or AWS.

### Dependency direction

A bundle wires a kernel to its adaptors. A kernel depends on other kernels, never on a bundle. `crates/persistence` and `crates/remote` already follow this direction.

```mermaid
flowchart TD
  AK["fraktor-actor-kernel"]
  AT["fraktor-actor-typed"]
  RK["fraktor-remote-kernel"]
  CFG["fraktor-config-kernel"]
  CO["fraktor-coordination"]
  COD["fraktor-coordination-kernel-domain"]
  DI["fraktor-discovery"]
  CK["fraktor-cluster-kernel"]
  CD["fraktor-cluster-kernel-domain"]
  CT["fraktor-cluster-tools"]
  DD["fraktor-distributed-data-kernel"]
  DDD["fraktor-distributed-data-kernel-domain"]
  DDP["fraktor-distributed-data-port"]
  CTY["fraktor-cluster-typed"]
  SK["fraktor-cluster-sharding-kernel"]
  SD["fraktor-cluster-sharding-kernel-domain"]
  STY["fraktor-cluster-sharding-typed"]
  ST["fraktor-stream-kernel"]
  HC["fraktor-http-core"]
  HT["fraktor-http"]
  PKI["fraktor-pki"]
  MC["fraktor-cluster-management-core"]
  MP["fraktor-cluster-management-pki"]
  MB["fraktor-cluster-management-bootstrap"]
  MH["fraktor-cluster-management-http"]
  MR["fraktor-cluster-management-rolling-update"]
  DK["fraktor-discovery-adaptor-kubernetes"]

  RK --> AK
  CO --> AK
  CO --> COD
  DI --> AK
  CK --> CD
  CK --> RK
  CK --> CO
  CK --> CFG
  CT --> CK
  CT --> CO
  DD --> CK
  DD --> DDD
  DD --> DDP
  CTY --> AT
  CTY --> CK
  CTY --> CT
  CTY --> DD
  SK --> CK
  SK --> DD
  SK --> CT
  SK --> SD
  STY --> CTY
  STY --> SK
  ST --> AK
  HC --> ST
  HT --> HC
  MC --> ST
  MC --> HT
  MP --> PKI
  MB --> MC
  MB --> MP
  MB --> CK
  MB --> DI
  MB --> HC
  MH --> MC
  MH --> CK
  MH --> SK
  MH --> HC
  MR --> MP
  MR --> CK
  MR --> HT
  DK --> DI
  DK --> MP
  DK --> ST
  DK --> HT
```

`fraktor-cluster-sharding-kernel` does not depend on persistence yet, although Pekko's module does. Only `state-store-mode = persistence` and the event-sourced store for remembered entities need it, and the change that adds one of them adds the dependency (section 9.2).

Two checks enforce this. They know the crates before they exist, so the first pull request with one of them is already checked:

- **Config boundary.** `xtask crate-boundary` (`tools/xtask/xtask/src/crate_boundary.rs`) lists the bundles of cluster, distributed data and sharding, which may use the config crates behind their `config` feature. Of the kernels of the cluster family, only `fraktor-cluster-kernel` may depend on a config crate, and only on `fraktor-config-kernel` as a normal dependency (Q3). The rule is proven in Lean and replayed against `tools/xtask/specs/crate_boundary.qnt`.
- **Direction.** `tools/xtask/crate-boundary-domain/src/cluster_family.rs` decides which crates are registered and what each of them may depend on. `scripts/check_crate_dependencies.py` asks it through `xtask cluster-boundary`. `tools/lean/tooling/CrateBoundary/ClusterFamily.lean` proves that a dependency passes exactly when the diagram above, completed with the edges of the bundles, has a path to it, except for the paths that `Withheld` names there. A crate whose name belongs to the family but is not registered, such as `fraktor-cluster-port`, fails. The crates of management and of discovery are registered when they are added.

## 3. State owners

Each state below belongs to one actor. Other actors read it through messages or published events. The owners and their names are Pekko's. Where these actors start and what they run on is in section 3.1.

| State | Owning actor | What changes it | How others read it |
|---|---|---|---|
| Gossip, membership, reachability, vector clock | `ClusterCoreDaemon` (`cluster/ClusterDaemon.scala:341`), under `ClusterDaemon` (`:220`) and `ClusterCoreSupervisor` (`:288`) | Join, leave and down commands; received gossip; failure detector ticks; `QuarantinedEvent` (`:624`) | `CurrentClusterState` (`ClusterEvent.scala:105`) and `ClusterDomainEvent` (`:76`) |
| Cluster state for synchronous reads (`Cluster.state`, `selfMember`, `Cluster.scala:257-262`) | A read view with one writer. Its listener actor replaces an immutable snapshot as a whole (`ClusterReadView.scala:51-162`) | `ClusterDomainEvent`s | Anyone reads the snapshot. It can be older than the state of the core daemon, as in Pekko |
| Event subscribers and the last published state | `ClusterDomainEventPublisher` (`ClusterEvent.scala:654`) | New gossip from the core daemon | Subscription. `ReachabilityChanged` (`:429`) is internal to the cluster module |
| Heartbeats to monitored nodes | `ClusterHeartbeatSender` (`ClusterHeartbeat.scala:107`) and receiver (`:42`) | Timer, membership events | Failure detector registry (`Cluster.scala:129-134`) |
| Downing strategy and its stability deadline | `SplitBrainResolver` (`sbr/SplitBrainResolver.scala:107`) | Cluster events, `ThisActorSystemQuarantinedEvent` (`:123-127`), tick timer (`:181-183`) | It tells the cluster which nodes to down |
| Watched remote nodes | `ClusterRemoteWatcher` (`ClusterRemoteWatcher.scala:70`) | Member events and heartbeats | `AddressTerminated`, then `Terminated` at each watcher |
| Which node runs a singleton | `ClusterSingletonManager` (`cluster-tools/.../ClusterSingletonManager.scala:503`), one per node | Oldest member changes, handover messages | `ClusterSingletonProxy` |
| Topic registry | `DistributedPubSubMediator` (`cluster-tools/.../DistributedPubSubMediator.scala:556`) | Subscribe messages, registry gossip | Publish and send messages |
| Replicated data | `Replicator` (`distributed-data/.../Replicator.scala:1282`) | Updates, gossip, pruning after removal | Get and subscribe messages |
| Shard-to-region map | `ShardCoordinator` (`cluster-sharding/.../ShardCoordinator.scala:707`), one per entity type, run as a cluster singleton (`ClusterSharding.scala:834-838`) on the nodes described in section 5 | Region registration, allocation, rebalance, termination | `ShardRegion` caches the home of each shard |
| Messages waiting for a shard | `ShardRegion` (`ShardRegion.scala:618`) | Unknown shard home, handoff | Not readable |
| Entities of one shard | `Shard` (`Shard.scala:432`) | Entity start, passivation, termination, handoff | Entity messages through the region |
| Bootstrap: contact points, seed nodes they report, whether a decision is running | `BootstrapCoordinator` (`mgmt:BootstrapCoordinator.scala:141`, `:165-168`), one per node (`mgmt:ClusterBootstrap.scala:111-112`) | Discovery results, answers to its probes, a timer | Not readable. It sends the cluster a join command and stops (`mgmt:BootstrapCoordinator.scala:283-308`) |
| Members by age, for the pod deletion cost | `PodDeletionCostAnnotator` (`mgmt:PodDeletionCostAnnotator.scala:53`), one per node | `MemberUp` and `MemberRemoved` events (`:68-84`) | It writes the cost of its own pod to Kubernetes |

Pekko Management keeps no health results: each request runs the checks again (`mgmt:HealthChecksImpl.scala:204-231`). The sharding check keeps two values of its own: whether registration was seen, and when it first saw this member up (`ClusterShardingHealthCheck.scala:81-99`).

A pure domain function computes a decision. The actor that owns the state applies it. The only membership outside an actor is the immutable snapshot of the read view, which one actor replaces as a whole.

Pekko also shares a few values outside actors, and fraktor keeps the same ones with the same writers: the failure detector registries of the `Cluster` extension (`Cluster.scala:129-144`), and the references to started regions and proxies in the `ClusterSharding` extension (`ClusterSharding.scala:189-190`).

### 3.1 Where the actors run

fraktor uses Pekko's execution model, not only its state owners. In this section, *internal* is `pekko.actor.internal-dispatcher` and *default* is `pekko.actor.default-dispatcher`. Three rules decide the dispatcher of an actor:

- A child runs on its parent's dispatcher only where Pekko's code passes that dispatcher on.
- Some `Props` name a dispatcher, from a setting or as a fixed value.
- An actor whose `Props` name none runs on *default*, even if it is a system actor or a child of an actor on *internal* (`actor/.../actor/Props.scala:159-162`, `actor/.../actor/ActorRefProvider.scala:703-715`).

These actors start as system actors, under `/system`:

| System actor | Dispatcher | Its children |
|---|---|---|
| `ClusterDaemon` (`Cluster.scala:208-212`) | `pekko.cluster.use-dispatcher`, *internal* by default (`cluster/src/main/resources/reference.conf:161`) | On the same one: supervisor, core daemon, publisher and heartbeat receiver (`ClusterDaemon.scala:254-262`, `:299-306`), heartbeat senders (`:592-596`), the actor that leaves the cluster at a coordinated shutdown (`:273-274`), and seed node processes (`:756-762`). On *default*: the downing actor of Pekko (see below), and the actors that run the callbacks for "member up" and "member removed" (`:269-272`) |
| Listener of the read view (`ClusterReadView.scala:69-162`) | The same setting | None |
| Subscriptions and manager of the typed `Cluster`: `clusterStateSubscriptions` and `clusterCommandManager` (`cluster-typed/.../internal/AdaptedClusterImpl.scala:173-186`). The manager starts when it is first used | *default*, because their `Props` are empty | None. If they fail, the subscriptions resume and keep their state (`:175-176`), and the manager restarts (`:182-183`) |
| `ClusterRemoteWatcher`, started by the provider (`ClusterActorRefProvider.scala:68-74`) | *internal*, fixed (`ClusterRemoteWatcher.scala:51`) | None |
| `DistributedPubSubMediator` (`DistributedPubSubMediator.scala:952-959`) | `pekko.cluster.pub-sub.use-dispatcher`, *internal* by default (`cluster-tools/src/main/resources/reference.conf:39`) | On *default*: topics and groups (`:917`, `:449`) |
| Receptionist of the cluster client (`ClusterClient.scala:643-655`) | `pekko.cluster.client.receptionist.use-dispatcher`, *internal* by default (`cluster-tools/src/main/resources/reference.conf:77`) | On *default*: response tunnels (`:1028`) |
| Manager and proxy of a typed singleton (`AdaptedClusterSingletonImpl.scala:61-76`, `:86-89`). In the classic API the user starts both | *internal*, fixed (`ClusterSingletonManager.scala:187`, `ClusterSingletonProxy.scala:146`). There is no setting for it | On the same one: the manager's buffer of changes of the oldest member (`ClusterSingletonManager.scala:643`). The singleton runs on the dispatcher of its own `Props` (`:922`) |
| `Replicator` (`DistributedData.scala:64`), and the typed adapter in front of it (`ddata/typed/scaladsl/DistributedData.scala:112-118`) | `pekko.cluster.distributed-data.use-dispatcher`, *internal* by default (`distributed-data/src/main/resources/reference.conf:41`) | On the same one: read and write aggregators (`Replicator.scala:1660`, `:1769`, `:1892`). On a thread of its own: the durable store (see below) |
| Typed receptionist (`internal/receptionist/ReceptionistImpl.scala:46-49`) | *internal*, fixed | In a cluster, a `Replicator` of its own (`ClusterReceptionist.scala:203`). It runs on `pekko.cluster.typed.receptionist.distributed-data.use-dispatcher`, which has the value of the setting for distributed data unless it is changed (`ClusterReceptionistSettings.scala:50`, `cluster-typed/src/main/resources/reference.conf:32`) |
| `ClusterShardingGuardian` (`ClusterSharding.scala:192-197`) | `pekko.cluster.sharding.use-dispatcher`, *internal* by default (`cluster-sharding/src/main/resources/reference.conf:421`) | On the same one: the singleton manager of each coordinator (`ClusterSharding.scala:834-838`), regions and proxies (`:858-870`, `:892-902`), and shards below them (`ShardRegion.scala:1350-1364`). A `Replicator` per role, on the dispatcher of its own settings (`ClusterSharding.scala:751-764`). The rest is below |
| Helpers of typed sharding (`ClusterShardingImpl.scala:204-206`, `:313`, `ReplicatedShardingExtensionImpl.scala:80-82`) and the state actor of external allocation (`ExternalShardAllocationStrategy.scala:147-151`) | *default* | None |
| `SD-DNS`, the resolver of DNS discovery unless the system uses `async-dns` (`DnsServiceDiscovery.scala:88-96`) | `pekko.io.dns.dispatcher`, *internal* by default (`actor/.../io/Dns.scala:107-115`, `actor/src/main/resources/reference.conf:1196`) | On the same one: one resolver (`discovery/src/main/resources/reference.conf:7-17`). On *default*: the router above it (`actor/.../routing/RoundRobin.scala:87`) and a client for each name server (`actor/.../io/dns/internal/AsyncDnsManager.scala:78-84`) |
| `BootstrapCoordinator` (`mgmt:ClusterBootstrap.scala:111-112`) and `PodDeletionCostAnnotator` (`mgmt:PodDeletionCost.scala:70`) | *default* (`mgmt:BootstrapCoordinator.scala:55-56`, `mgmt:PodDeletionCostAnnotator.scala:220`) | On *default*: one probing actor per contact point (`mgmt:BootstrapCoordinator.scala:404-405`) |

- **Downing actor.** It runs on *default*, although the code of Pekko means something else. The core daemon wants to give a downing actor without a dispatcher the one of its parent, and tests `props.dispatcher` for the empty string (`ClusterDaemon.scala:458-462`). That method returns the name of *default* in place of the empty string (`actor/.../actor/Props.scala:159-162`), so the test is never true. `SplitBrainResolver.props` names no dispatcher (`sbr/SplitBrainResolver.scala:50-51`). fraktor does what the code of Pekko does, not what it means. Only the answers of the lease are handled on *internal* (`:188-189`, `:379`, `:640`). A downing actor whose `Props` name a dispatcher runs there.
- **Actors of the user.** Entities and singletons run on the dispatcher that the user's `Props` name, and otherwise on *default*. The settings above do not apply to them (`Shard.scala:1178`, `cluster-sharding/src/main/resources/reference.conf:417-421`).
- **Sharding actors on *default*.** The `Props` of the shard coordinator and of the backoff supervisor above it name no dispatcher (`ShardCoordinator.scala:69`, `:83-90`, `ClusterSharding.scala:819-829`), so both run on *default*, although the singleton manager above them runs on *internal*. The rebalance workers follow the coordinator (`ShardCoordinator.scala:1372-1379`). The stores for remembered entities (`Shard.scala:461`, `ShardCoordinator.scala:1612`), the actors that start those entities (`ShardRegion.scala:686`, `RememberEntityStarter.scala:94`) and the one that stops entities at handoff (`Shard.scala:914`) run on *default* too.
- **Reliable delivery over sharding.** The controllers that Pekko starts for a producer, for a consumer and for the durable queue run on the dispatcher of their parent (`ShardingProducerControllerImpl.scala:252`, `:348-351`, `ShardingConsumerControllerImpl.scala:104-107`). The parent is an actor of the user or an entity. The consumer of the user inside an entity runs on *default* (`ShardingConsumerControllerImpl.scala:39`).
- **Cluster-aware routers.** The user starts them. The router actor subscribes to the cluster events itself (`ClusterRouterConfig.scala:548-551`) and runs on the dispatcher of the local router that it wraps, *default* unless that names another (`:391`, `actor/.../routing/RoundRobin.scala:87`). A pool starts its routees on other nodes (`:425-434`). They run on the dispatcher of their `Props`. If that is *default* and the pool uses a dispatcher of its own, they run on that one (`:343-349`, `actor/.../routing/RouterConfig.scala:217-224`).
- **Durable store.** Distributed data that must survive a restart is written by one actor, a child of the `Replicator`. It runs on `pinned-store`, a dispatcher that gives it a thread of its own (`Replicator.scala:1338-1345`, `distributed-data/src/main/resources/reference.conf:117-122`). The blocking writes therefore never hold up the *internal* dispatcher.
- **Mailboxes.** The supervisors of the cluster, the core daemon, the publisher and the listener of the read view require an unbounded mailbox (`ClusterDaemon.scala:222`, `:290`, `:343`, `ClusterEvent.scala:656`, `ClusterReadView.scala:71`).
- **Scheduler of the cluster.** The `Cluster` extension starts a scheduler of its own if the tick of the system scheduler is longer than `pekko.cluster.scheduler.tick-duration`, and closes it at shutdown (`Cluster.scala:168-205`, `:498-519`). The defaults are 10 ms and 33 ms, so by default it uses the system scheduler (`actor/src/main/resources/reference.conf:948`, `cluster/src/main/resources/reference.conf:277-284`). Only the core daemon (`ClusterDaemon.scala:429-451`, `:1319-1320`), the heartbeat senders (`ClusterHeartbeat.scala:141-146`, `:227`, `CrossDcClusterHeartbeat.scala:87`, `:184`) and the first seed node process (`SeedNodeProcess.scala:216`) use this scheduler.
- **All other timers** use the system scheduler. Timers of an actor always do (`actor/.../actor/dungeon/TimerSchedulerImpl.scala:100-104`). This includes the split brain resolver and the remote watcher.
- **Waits that block.** The `Cluster` extension waits for its core daemon while it is created (`Cluster.scala:217-230`). `start` and `startProxy` of sharding wait for the region (`ClusterSharding.scala:304-313`, `:563`). These wait up to `pekko.actor.creation-timeout`. The join decider of Pekko Management waits for the contact point of its own node, at most once and up to 30 seconds (`mgmt:SelfAwareJoinDecider.scala:55`, `:79-94`, `mgmt:ClusterBootstrap.scala:159`). It is called inside the `BootstrapCoordinator` (`mgmt:BootstrapCoordinator.scala:433`), so it would hold a thread of *default*. In the normal order it does not wait, because the coordinator starts its work only after that contact point is known (`mgmt:ClusterBootstrap.scala:112-116`). When a thread of the default executor waits, Pekko tells the pool, which can then start another thread (`actor/.../dispatch/ThreadPoolBuilder.scala:224-231`). The fork-join executor of fraktor can do the same since #2715, but a kernel cannot reach it yet (section 4).
- **Management.** Routes and health checks are not actors of Pekko Management. The health checks run as futures on *default* (`mgmt:HealthChecksImpl.scala:47`, `:204-231`). The sharding check handles the answers of the regions on *internal* (`ClusterShardingHealthCheck.scala:79`, `:101-131`). The Kubernetes modules read their token and certificate files on `pekko.actor.default-blocking-io-dispatcher` (`mgmt:KubernetesApiImpl.scala:441-456`, `mgmt:KubernetesApiServiceDiscovery.scala:178-193`). The routes run inside Pekko HTTP. #2694 records on what they run (6.6).

### 3.2 Pekko first

This order applies to every phase and to every part of this design. The decisions D1, D2, D4, D6, D7, D8 and Q1 to Q3 are approved and stay as they are.

1. **Build it as Pekko does.** This covers the behavior, the execution model and the structure: system actors, state owners, dispatchers, schedulers, plugins, timeouts, and how asynchronous results come back. Work to be done or the size of a change is not a reason to differ.
2. **Only a mechanism that exists solely on the JVM or in Scala gets a Rust equivalent.** The design names the Pekko lines, says why the mechanism is specific to the JVM or Scala, and describes the equivalent.
3. **Anything else that cannot be built as in Pekko needs the approval of the project owner before it is implemented.** The design does not choose a replacement. It lists the Pekko lines, the ways that were tried to build it as in Pekko, and the concrete reason why each of them fails.

The mechanisms of step 2 known so far:

| Mechanism in Pekko | Why it is specific to the JVM | Equivalent in Rust |
|---|---|---|
| Creating a plugin from a class name in the configuration: downing provider (`DowningProvider.scala:32-40`), join checkers (`JoinConfigCompatChecker.scala:150-157`), lease (`coordination/.../scaladsl/LeaseProvider.scala:104-117`), discovery method (`Discovery.scala:77-91`), durable store (`Replicator.scala:1342`), custom store for remembered entities (`CustomStateStoreModeProvider.scala:41-46`), typed receptionist of the cluster (`internal/receptionist/ReceptionistImpl.scala:31-42`), scheduler (`Cluster.scala:183-187`), failure detectors (`Cluster.scala:129-144`, `remote/.../FailureDetectorRegistry.scala:78-90`), DNS provider (`actor/.../io/Dns.scala:103`, `:152`), and in Pekko Management the join decider (`mgmt:ClusterBootstrap.scala:167-179`), route providers (`mgmt:PekkoManagement.scala:249-282`) and health checks (`mgmt:HealthChecksImpl.scala:109-130`) | It is reflection. Rust cannot find a type by its name at run time | The plugins and their configuration keys stay. The program registers each implementation under a name, and the key selects it. An unknown name is an error where Pekko fails to load the class |
| JMX (`Cluster.scala:236-241`, `ClusterJmx.scala:148-150`) | JMX is the management interface of the JVM | No MBean. Section 9.7 lists each attribute and operation of the MBean and where fraktor offers it |
| `ForkJoinPool.managedBlock`, which tells the pool that one of its threads waits (`actor/.../dispatch/ThreadPoolBuilder.scala:224-231`) | It is part of the Java class library. The Rust standard library has no such pool | `blocking()` tells the executor of fraktor that a thread waits, and the executor can start another one (section 4) |
| TLS through `javax.net.ssl` (`mgmt:PemManagersProvider.scala:30`, `:165-202`), with the key types of `java.security` (`pki/.../DERPrivateKeyLoader.scala:47`) | Both are part of the Java class library. The Rust standard library has neither | `rustls`, as in #2694, behind the same settings. `fraktor-pki` reads the PEM data and the keys, and `fraktor-cluster-management-pki` makes the TLS configuration from them (license: section 9) |

## 4. Impact on existing layers

The cluster needs changes in the existing layers, including the actor layer. These connection points exist or are missing on `main`:

| Connection point | State on `main` | Work |
|---|---|---|
| `CoordinatedShutdown` phases | Present | None |
| Extensions, failure detector registry, serialization | Present | None |
| Dispatchers and system actors | Present: *internal*, *default* and the blocking I/O dispatcher (`crates/actor/kernel/src/kernel/dispatch/dispatchers.rs:51-59`), dispatchers with a thread per actor, and `system_actor_of` (`crates/actor/kernel/src/kernel/actor/actor_system/guardians.rs:118`) | None |
| A second scheduler (3.1) | The scheduler reports its rate (`crates/actor/kernel/src/kernel/actor/scheduler/scheduler_trait.rs:129`), but only the start of a system can start its thread (`crates/actor/kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:762`) | C5 (section 9): let the `Cluster` extension start and close one. No issue yet |
| A thread of the pool that waits (3.1) | Present for std since #2715: `blocking()` tells the fork-join executor, which can start another thread (`crates/actor/adaptor-std/src/thread_pool/managed_blocking.rs:41` at `5c40a3f9aa`). A kernel cannot call an adaptor. It has only the signals of `ExecutionHost`, whose wait has no deadline and does not tell the pool | Before C5: item 6 in 9.8. No issue yet |
| Results of futures that an actor sends to itself | Present since #2684: a piped future is polled on the dispatcher that the caller names, which is normally the one of its actor (`crates/actor/kernel/src/kernel/pattern/pipe.rs` at `5c40a3f9aa`). The core daemon uses its own dispatcher (`ClusterDaemon.scala:426`, `:814`). The split brain resolver runs on *default* but names *internal* for this (`sbr/SplitBrainResolver.scala:379-388`, `:640-644`) | None |
| Provider selection | `ProviderSelection` is a value that no production code reads (`crates/actor/kernel/src/kernel/actor/provider_selection.rs:53`) | #2500, a sub-issue of #453: replaceable actor creation |
| Artery over TCP and TLS | Parts of the stream exist, but no bundle starts the transport, and handshake, encoder and decoder, delivery of system messages and the control junction are not stages yet. Two nodes cannot talk | #2802, then #2804 |
| Remote serializers | Present in most parts | #2803 and #445 close the rest |
| Deployment scope | `Scope` is an open trait (`crates/actor/kernel/src/kernel/actor/deploy/scope.rs`), and `RemoteScope` has the manifest `RS` (`crates/remote/kernel/src/kernel/remote_deployer/remote_scope.rs`). No provider acts on it yet | #2501, a sub-issue of #445: done. #455: act on it |
| Typed receptionist | The typed system starts the local one, unless a `ReceptionistSetup` replaces it (`Receptionist::create`) | #2502: `ReceptionistSetup`, the override that Pekko documents for tests. Choosing `ClusterReceptionist` by provider (`internal/receptionist/ReceptionistImpl.scala:27-51`) and access to the receptionist messages are part of T3 (section 9) |
| `AddressTerminated` | The actor kernel subscribes each watcher of a remote actor and ends its watches when the address is published (`ActorSystem::publish_address_terminated`). Nothing publishes it yet | #2804: the remote watcher that publishes it |
| Remote watcher | Decision logic and fan-out exist (`crates/remote/kernel/src/kernel/remote_watcher/remote_death_watch.rs:142-196`), but no actor runs them | #2804. The draft #3267 adds the actor |
| Quarantine events | `ThisActorSystemQuarantinedEvent` is returned or passed to a closure (`crates/remote/kernel/src/kernel/quarantine/inbound_quarantined_handler.rs:51-70`), and nothing publishes it on the event stream. Pekko's `QuarantinedEvent`, for a peer this system quarantines, does not exist | #453 publishes the first event ([comment](https://github.com/fraktor-io/fraktor-rs/issues/453#issuecomment-7978025006)). #453 also publishes the second ([comment](https://github.com/fraktor-io/fraktor-rs/issues/453#issuecomment-7985566060)). The split brain resolver subscribes to the first event and the cluster daemon to the second |
| Remote node identity | `UniqueAddress` has `u64` uid and no order (`crates/remote/kernel/src/kernel/control/unique_address.rs:28-31`) | The cluster reuses this type and adds an order (see 6.1) |
| Multi-node tests | No harness yet | #459 |

## 5. Coordinator placement

Each entity type has one `ShardCoordinator`, a cluster singleton. It decides where shards live. Messages do not pass through it once a region knows the home of a shard (`cluster-sharding-concepts.md:16-20`).

By default it runs on the oldest node that can host shards, so a rolling update of the application also moves it:

- If nodes are replaced from oldest to newest, it can move several times. If the oldest node is replaced last, it moves once (`rolling-updates.md:78-86`).
- There is a short time without a coordinator during each move (`ClusterSingletonManager.scala:469-472`). Shards with a known location keep working. Messages for other shards wait in the region's bounded buffer.
- If the node of the coordinator crashes, a new one starts only after that node has been removed from the cluster (`cluster-sharding-concepts.md:95-99`).

### 5.1 Coordinator on its own nodes

The first sharding release includes Pekko's separate coordinator role as an option. It is off by default, and it adds a risk that the default placement does not have: **if all dedicated nodes stop at once, a shard can run twice** (see the limits below).

With the option on, the coordinator moves only when a node with the coordinator role is replaced or lost, not when nodes that only host shards are replaced.

These are Pekko's keys. fraktor keeps their names and defaults and changes only the root, from `pekko` to `fraktor` ([config-hocon-architecture.md](config-hocon-architecture.md), section 8).

```hocon
pekko.cluster.sharding {
  role = "shard"
  coordinator-singleton-role-override = off
  coordinator-singleton.role = "coordinator"
}
```

The default stays as in Pekko: `coordinator-singleton-role-override = on`, which gives the coordinator the role of the shards (`cluster-sharding/src/main/resources/reference.conf:364-376`). What Pekko v2.0.0 does when it is `off`:

| Question | Answer in the code | Consequence |
|---|---|---|
| Which node hosts what? | Shards need `role`. The coordinator needs `coordinator-singleton.role`. An empty role matches every node (`ClusterShardingSettings.scala:928-940`) | Both roles must be set. With an empty `role`, the dedicated nodes host shards too |
| Must sharding be started on the dedicated nodes? | Yes, for every entity type. On a node with only the coordinator role, the classic `start` starts the coordinator singleton and a proxy. With neither role it starts only a proxy (`ClusterSharding.scala:321-332`, `:796-840`). `startProxy` alone starts no coordinator (`:550-569`) | The dedicated nodes run the application's sharding registration. A new entity type or a changed allocation strategy must be deployed there too |
| How does a region find the coordinator? | It takes the members with the coordinator role, oldest first, and sends its registration to the coordinator's path on the oldest member that is `Up` and on every older member that is not `Up`. It repeats this until it gets an answer (`ShardRegion.scala:723-763`) | No extra lookup service. A proxy started with `startProxy` reads the roles from the configuration (`ClusterSharding.scala:561`), so they belong in the configuration and must be equal on all nodes |
| Which nodes replicate the coordinator's state? | Only the nodes with the coordinator role (`ClusterSharding.scala:810`, `:739-764`). The comment in `reference.conf:397-398` says the shard role, which holds only when both roles are equal | See the limits below |
| Which nodes replicate remembered entities in distributed data? | All nodes of the data center when the two roles differ (`ClusterSharding.scala:781-785`) | Shard nodes still hold them. Nodes with neither role are counted as replicas too, but `start` creates no replicator there, so they cannot answer. Mixing such nodes with remembered entities has to be tested |

Limits to state in the documentation:

- **More than one dedicated node, and never all stopped at once.** The coordinator's state in distributed data is only in the memory of these nodes (`cluster-sharding.md:590-592`). If all of them stop at once while shard nodes keep running, the next coordinator starts with an empty state (`ShardCoordinator.scala:1656-1659`). A region does not report its running shards when it registers (`:780-797`), and a shard that the coordinator does not know is allocated again (`:819-828`, `:1112-1126`). A shard that is still running can then start on a second region, which breaks the guarantee in section 7. The first region fails only if it is later told the new home (`ShardRegion.scala:1044-1052`), so the duplicate can stay unnoticed. With the default placement the shard nodes hold the state, so it is lost only when they have all stopped too.
- **Replace dedicated nodes one at a time.** A replicator does not hand over its data when its node leaves. It only marks the node as exiting (`Replicator.scala:2464-2466`). Whether a fast replacement of all dedicated nodes can lose the state has to be tested. How many nodes to use is a trade-off with the next point.
- **With the default settings, a small group needs every node.** Reads and writes ask for a majority plus 5 and plus 3 nodes, and at least 5 (`reference.conf:385-405`, `Replicator.scala:2622-2625`). Every write therefore needs all replicas in a group of up to 8 nodes, and every read in a group of up to 12. If one dedicated node crashes, new shard placements can wait until it is removed from the cluster. The same rule applies to the default placement in a small cluster. With dedicated nodes the group stays small even when the cluster grows. The effect must be measured before a number of nodes or other values are recommended.
- **The roles cannot change in a rolling update.** The name of each replicator contains the role, so with distributed data a change needs a full cluster restart (`cluster-sharding.md:598-602`, `rolling-updates.md:123-126`). This is the main reason to support the setting from the first release.
- **It does not remove all waiting.** Shards on a replaced node still have to be handed off. Dedicated nodes are cluster members, so they count in downing decisions.

These limits come from reading the code. They have not been run.

**Typed API.** In Pekko v2.0.0, typed `init` on a node without the shard role calls the classic `startProxy` (`cluster-sharding-typed/.../internal/ClusterShardingImpl.scala:196-241`), which starts no coordinator. This comes from reading the code. It has not been run, and no typed spec covers it. fraktor does the same: typed `init` starts no coordinator on a node without the shard role. The documentation then gives these required steps:

1. On the shard nodes, call typed `init` for each entity type.
2. On the dedicated nodes, call the classic `start` for each entity type, with the name of its `EntityTypeKey` and the same roles. Calling only typed `init` there leaves the entity type without a coordinator.
3. Pass the allocation strategy to the classic `start` on the dedicated nodes. The coordinator uses the strategy it was started with, so one passed only to typed `init` on the shard nodes has no effect. The `app-version` rules in 6.4 apply only if this strategy is one that has them.

### 5.2 Considered, not chosen

- **Coordinator outside the cluster.** Pekko has no such mode. Two systems would then judge which nodes are alive, and they can disagree.
- **One coordinator per range of shards.** Pekko has no such mode. The total number of moves stays the same, and balancing load across ranges gets harder. Reconsider it if measurements show that waiting is still a problem with dedicated nodes.

## 6. Core types

These sketches show ownership and shape. They are not final signatures.

### 6.1 Cluster domain

`Address` stays in the actor domain and `UniqueAddress` in the remote kernel. A zero-dependency domain crate therefore cannot name them, and a hash of the address must not replace them. Pekko orders members by address, then uid. That order decides the leader. The address alone breaks ties for age. Functions are generic over an ordered node key, and the kernel supplies the real address.

```rust
/// The nine states of Pekko v2.0.0 (`cluster/Member.scala:243-251`).
/// No `Ord`: transitions are not linear, and the merge priority is not declaration order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MemberStatus {
  Joining, WeaklyUp, Up, Leaving, Exiting, Down, Removed, PreparingForShutdown, ReadyForShutdown,
}

impl MemberStatus {
  /// `Member.scala:301-311`.
  pub fn can_become(self, next: Self) -> bool;
}

/// `N` is the node key. It is ordered by address, then uid, as in Pekko (`Member.scala:352-356`).
/// The key also gives the address order without the uid, which `is_older_than` needs.
pub struct Member<N> {
  node: N,
  status: MemberStatus,
  up_number: Option<UpNumber>, // Pekko uses `Int.MaxValue` for "not up yet" (`Member.scala:121`).
  roles: Roles,                // Includes the data center role.
  app_version: AppVersion,
}

impl<N: NodeKey> Member<N> { // `NodeKey: Ord + Clone`, plus the address order.
  /// `Member.scala:83-91`. A node that is not up yet is younger than every node that is.
  /// Members of different data centers cannot be compared.
  pub fn is_older_than(&self, other: &Self) -> Result<bool, DifferentDataCenters>;
  /// `Member.scala:205-225`.
  pub fn highest_priority(a: Self, b: Self) -> Self;
}

/// `MembershipState.scala:179-195`. The node itself counts as reachable.
pub fn leader_of<N: NodeKey>(members: &Members<N>, reachability: &Reachability<N>, self_node: &N, dc: &DataCenter) -> Option<N>;
```

Pekko's member order compares host and port only and assumes that protocol and system name are equal (`Member.scala:132-138`). The order of fraktor's `Address` compares protocol, system, host and port (`crates/actor/kernel-domain/src/actor/address.rs:134-147`). The kernel key must define the Pekko order and not derive it.

`uid` is `u64` in fraktor's remote layer and a signed `Long` in Pekko. The remote layer keeps its type. The node key of the cluster compares the uid as a signed 64-bit value, so the order is Pekko's (`Member.scala:352-356`) and the ported `MemberOrderingSpec.scala:93-101` holds without change. The same order decides which value `LWWRegister` keeps when two timestamps are equal (`ddata/LWWRegister.scala:174-178`).

**Changing a value.** `Gossip`, `Reachability`, `VectorClock` and the CRDTs are immutable in Pekko: an operation returns a new value, and an unchanged operation returns the same one. In fraktor their operations take `&mut self` and change the value in place, as in the rest of the workspace (#3162). What can be observed stays the same. A gossip that has been published or sent is a value of its own, which later changes do not touch. An operation that Pekko answers with the same instance reports "unchanged", because the core daemon decides with it whether to publish. The Lean laws of a merge are stated about values, so they do not depend on this choice.

**Names.** Role, data center, entity id and shard id are cloned with nearly every message. They are `Arc<str>`, and manifests of serializers are borrowed (`Cow<'static, str>`), as in the other layers (#3172). A domain crate names them through a type parameter where it has no `alloc`.

### 6.2 Cluster state for other modules

There is no snapshot type for the topology (`ClusterTopologySnapshot`) and no hash of it (`topology_hash`). Modules read `CurrentClusterState` and `ClusterDomainEvent`, as in Pekko. Two equal `u64` hashes do not prove two equal member sets, so a hash cannot carry a uniqueness guarantee.

### 6.3 Split brain resolver

Pekko has eight decisions (`cluster/sbr/DowningStrategy.scala:35-64`):

```rust
pub enum DowningDecision {
  DownReachable,
  DownUnreachable,
  DownAll,
  DownIndirectlyConnected,
  ReverseDownIndirectlyConnected,
  DownSelfQuarantinedByRemote,
  AcquireLeaseAndDownUnreachable { acquire_delay: Duration },
  AcquireLeaseAndDownIndirectlyConnected { acquire_delay: Duration },
}
```

- Waiting is not a decision. The resolver waits until the stable-after deadline passes (`SplitBrainResolver.scala:192-198`, `:308-330`), and then asks the strategy.
- The strategy needs members with status and roles, the individual reachability records, and the nodes that have seen the current gossip (`DowningStrategy.scala:83`, `:230-263`). A set of unreachable nodes is not enough to find indirectly connected nodes.
- The lease strategies need `Lease` from `fraktor-coordination`.

### 6.4 Sharding

Names and arguments follow Pekko. A strategy is an object that the user makes and passes to `start`, in fraktor as an `Arc<dyn ShardAllocationStrategy>`. Allocation and rebalance are asynchronous (`ShardCoordinator.scala:142-172`).

```rust
pub trait ShardAllocationStrategy: Send + Sync + 'static {
  /// Called before any other call, each time a coordinator starts (`ShardCoordinator.scala:756-765`).
  fn start(&self, _system: &WeakActorSystem) {}
  /// `ShardCoordinator.scala:155-158`.
  fn allocate_shard(&self, requester: &ActorRef, shard: &ShardId, current: &ShardAllocations) -> StrategyFuture<ActorRef>;
  /// `ShardCoordinator.scala:169-171`.
  fn rebalance(&self, current: &ShardAllocations, in_progress: &BTreeSet<ShardId>) -> StrategyFuture<BTreeSet<ShardId>>;
}

/// Borrows nothing from the strategy or the arguments, like a Scala `Future`.
pub type StrategyFuture<T> = Pin<Box<dyn Future<Output = Result<T, AllocationError>> + Send>>;
```

**`start` is in the same trait.** Pekko has two more traits for it, the public `StartableAllocationStrategy` and the internal `ActorSystemDependentAllocationStrategy` (`ShardCoordinator.scala:180-206`), and the coordinator tests at run time which one an object has. A Rust trait object cannot be turned into another trait at run time, so one trait has a `start` that does nothing by default. It gets a `WeakActorSystem`, the handle that an actor has (`crates/actor/kernel/src/kernel/actor/actor_context.rs:203`).

**Results.** The coordinator calls the strategy from its own message handling (`ShardCoordinator.scala:824-849`, `:865-885`).

- A result that is ready and is not a failure is used at once.
- Any other result returns to the coordinator as a message. A failed allocation is logged and tried again on a later request. A failed rebalance counts as an empty set, and nothing is logged.
- The next call can come before the previous result is ready, so the future borrows nothing. The least-shard strategies also ask themselves again from the future, 50 ms later, while they do not see the members of the regions yet (`internal/AbstractLeastShardAllocationStrategy.scala:69-73`). For that they need only their handles to the system and the cluster (`:53-54`), so the future holds copies of these.
- A Rust future makes progress only when it is polled. The coordinator polls it once in place, where Pekko looks at `Future.value`. If it is not ready, the coordinator submits it to its own dispatcher, where Pekko runs these callbacks (`:745`). It is polled there, and the result goes to the coordinator as a message. A wake only submits the future to that dispatcher again. It does not poll the future itself, because it may hold a lock that the poll needs. `pipe_to_self` will work in the same way: the owner decided on 2026-12-24 that each future goes directly to the dispatcher of the actor that asked for it (#2684).

**Who holds the strategy.** As in Pekko, the `Props` of the coordinator and the coordinator share the strategy by reference (`ShardCoordinator.scala:83-90`).

- A coordinator that is started again on the same node uses the same object with its state, after a restart and after a stop. Each coordinator calls `start` on it again.
- The same object can be passed to more than one `start`. Whether that makes sense is up to the strategy. The consistent hashing strategy needs an object of its own for each entity type (`ConsistentHashingShardAllocationStrategy.scala:52-53`).

**State of a strategy.** The trait of Pekko says nothing about concurrent calls (`ShardCoordinator.scala:142-172`), and a strategy keeps its own state: the consistent hashing strategy has its cluster and its hash ring in plain fields (`ConsistentHashingShardAllocationStrategy.scala:63-68`, `:153-161`), and the least-shard strategies have their handles in `@volatile` fields (`internal/AbstractLeastShardAllocationStrategy.scala:53-54`). In Rust, an object that the `Props` share must be `Send + Sync` (`crates/actor/kernel/src/kernel/actor/props.rs:45`), and its methods take `&self`. A strategy with state therefore guards it inside:

- The strategies of fraktor use a lock from the port, as the stream kernel does (`crates/stream/kernel/src/kernel/sync/lock_cell.rs:29-32`, `:49-51`).
- They hold it only for a computation of their own. They do not hold it across an `await`, while they write to the log, or while they call code of the user.
- With one coordinator there is no contention, because it calls the strategy from one message at a time.

The design of M2 decides the details.

The typed API follows `cluster-sharding-typed/.../scaladsl/ClusterSharding.scala`: `init` (`:189`) and `entity_ref_for` (`:204`, `:219`).

**Rolling updates.** The first sharding release includes these four, together with the coordinator placement in section 5. They are not added later:

- **Placement by `app-version`.** This belongs to the allocation strategy, not to the coordinator. Only the least-shard strategies and the consistent hashing strategy use `ClusterShardAllocationMixin` (`internal/AbstractLeastShardAllocationStrategy.scala:51`, `ConsistentHashingShardAllocationStrategy.scala:60`). The least-shard strategies place a new shard on the smallest region in this comparison (`internal/ClusterShardAllocationMixin.scala:46-62`): if the statuses of the two members differ, one that is not `Leaving`, `Exiting` or `Down` comes before one that is, and nothing else is compared. If the statuses are equal, the higher `app-version` comes first. If the versions are equal too, the region with fewer shards comes first. The consistent hashing strategy places by hash (`ConsistentHashingShardAllocationStrategy.scala:83-95`). The external strategy and a strategy written by the user get neither this nor the next rule. `app-version` is part of `Member`, so phase 1 already carries it. It has a default of `0.0.0`, and the feature does nothing until each release raises it.
- **No rebalance during an update.** The same strategies stop rebalancing while regions run different versions, and while a member of the same data center is unreachable or joining (`internal/ClusterShardAllocationMixin.scala:77-97`).
- **Graceful leave and handoff.** `CoordinatedShutdown` first hands off the shards of the region, then leaves the cluster, then hands over the singletons (`ShardRegion.scala:670-680`, `ShardCoordinator.scala:930-948`, `actor/src/main/resources/reference.conf:1402-1422`). The coordinator is then normally still there to place those shards again. The phases exist in the actor kernel already.
- **Readiness.** Pekko core has `ClusterShardingHealthCheck` (`ClusterShardingHealthCheck.scala:64-134`, `cluster-sharding/src/main/resources/reference.conf:447-469`). It passes once the listed entity types have registered with the coordinator, and from then on always. It also passes when `disabled-after` (10 seconds) is over, so that a new entity type cannot block an update. Pekko recommends it for rolling updates (`rolling-updates.md:69-71`). The check is part of the sharding port. Serving it over HTTP belongs to management (6.6).

Remembered entities go through `RememberEntitiesProvider` (`cluster-sharding/.../internal/RememberEntitiesStore.scala:28-45`). Pekko already has this seam, so no new `StateStorePort` is drawn here.

### 6.5 Discovery

`fraktor-discovery` is independent of the cluster. `lookup` takes a `Lookup` (service name, port name, protocol) and a timeout, and is asynchronous (`discovery/ServiceDiscovery.scala:147`, `:305`). The DNS method uses `IO(Dns)` if the resolver of the system is `async-dns`. Otherwise, which is the default, it starts an asynchronous resolver of its own as the system actor `SD-DNS` (`DnsServiceDiscovery.scala:88-96`, `actor/.../io/Dns.scala:96-117`). DNS is planned in #64 and [io-dns-port-plan.md](io-dns-port-plan.md).

The Kubernetes method comes from Pekko Management. It asks the Kubernetes API for the pods that match a label, `app=<service name>` by default (`mgmt:discovery-kubernetes-api/reference.conf:41`). It returns pods that are `Running` and not being deleted, and it does not look at their readiness (`mgmt:KubernetesApiServiceDiscovery.scala:70-81`). Bootstrap needs this, because a node is ready only after it has joined. The default lists the pods on every lookup. A watch mode is an option (`mgmt:discovery-kubernetes-api/reference.conf:55-64`).

### 6.6 Management

These points are from the code of Pekko Management v2.0.0. fraktor follows Pekko Management. Where it cannot, section 3.2 applies: the project owner approves the difference before it is implemented.

**Bootstrap.** Each node looks up contact points through `ServiceDiscovery` and asks each one over HTTP for the cluster members it knows (`GET /bootstrap/seed-nodes`, `mgmt:HttpClusterBootstrapRoutes.scala:40-64`). Then it decides (`mgmt:LowestAddressJoinDecider.scala:40-115`):

1. If any contact point reports members, join them. Nothing else is checked.
2. Otherwise keep probing until enough contact points have answered (`required-contact-point-nr`, 2 by default), the list has not changed for `stable-margin` (5 seconds), and every contact point has answered (`contact-with-all-contact-points`, on by default).
3. Then the contact point with the lowest address forms a new cluster, if that is this node and `new-cluster-enabled` is on. All others keep probing until they see it.

- With `contact-with-all-contact-points = false`, the lowest address is taken only from the contact points that answered (`:159-163`). Two nodes can then each see themselves as the lowest and form two clusters.
- `new-cluster-enabled` is on by default. Pekko Management recommends turning it off after the first start, so that a restart during a network partition cannot form a second cluster (`mgmt:management-cluster-bootstrap/reference.conf:16-23`).
- Bootstrap does not run if seed nodes are configured (`mgmt:ClusterBootstrap.scala:100-107`).
- A node takes seed nodes from any contact point that answers, and bootstrap stops once it has told the cluster to join (`mgmt:BootstrapCoordinator.scala:283-308`). If a Pekko system and a fraktor system share a service name, a node can get stuck trying to join the other system. The documentation therefore says to give them different service names for discovery.

**Health checks.** There are three endpoints: `/startup`, `/ready` and `/alive` (`mgmt:management/reference.conf:80-88`). Each runs its checks in parallel and answers 200, or 500 if one fails or takes too long (`mgmt:HealthCheckRoutes.scala:41-66`).

- The cluster adds one readiness check: this node is `Up` or `WeaklyUp` (`mgmt:management-cluster-http/reference.conf:18-36`). The sharding check from 6.4 is the second. Pekko core registers it for Pekko Management already (`cluster-sharding/src/main/resources/reference.conf:473-476`).
- The limit for one check is 1 second. The sharding check may wait 5 seconds for its answer (`cluster-sharding/src/main/resources/reference.conf:455-457`), so with the defaults the shorter limit decides.

**HTTP endpoints.** One server carries all routes, on port 7626 by default. Only routes that read are on by default (`route-providers-read-only`, `mgmt:management/reference.conf:72`). Routes that make a node join, leave or go down exist only when this is off (`mgmt:ClusterHttpManagementRouteProvider.scala:47-52`). There is no authentication by default, only a warning in the log (`mgmt:PekkoManagement.scala:197-203`). Pekko Management runs its server and its clients on Pekko HTTP (`mgmt:PekkoManagement.scala:164-172`, `mgmt:HttpContactPointBootstrap.scala:172`). fraktor does the same on the crates of #2694, which port Pekko HTTP (D7). The management crates and `fraktor-discovery-adaptor-kubernetes` have no HTTP code of their own and use no other HTTP library. They need phases 1 to 3 of #2694: the model and the wire format, the server and the client, and the first routes with the connection pool.

**`app-version` from Kubernetes.** The node reads its own pod, finds the ReplicaSet that owns it, and takes that ReplicaSet's `deployment.kubernetes.io/revision` annotation (`mgmt:KubernetesApiImpl.scala:338-372`). The cluster waits for this value before it joins (`mgmt:AppVersionRevision.scala:58-59`, `ClusterDaemon.scala:792-817`).

- If the value cannot be read, the node does not join (`ClusterDaemon.scala:801-803`).
- A pod without an owning ReplicaSet, such as one from a StatefulSet, has no such value (`mgmt:KubernetesApiImpl.scala:342-347`).

**Pod deletion cost.** When Kubernetes reduces a ReplicaSet, it removes pods with a low cost first. Each node writes the cost of its own pod: 10000 for the oldest member of the cluster, 100 less for each next one, and 0 beyond the three oldest (`mgmt:CostStrategy.scala:34-44`, `mgmt:PodDeletionCostAnnotator.scala:144-178`, `mgmt:rolling-update-kubernetes/reference.conf:42-50`). The oldest node, which runs the singletons by default, is then removed late.

- Age is counted over all members, not per role. Dedicated coordinator nodes (5.1) get a cost only if they are among the oldest three of the whole cluster.
- Members of different data centers cannot be compared by age (`Member.scala:83-87`), and the actor does not filter them. How it behaves with several data centers has to be tested.

## 7. What sharding guarantees

One coordinator decides the home of each shard, so an entity normally runs in one place. The limits belong in the documentation of the port:

- **Two clusters, two entities.** If downing leaves two separate clusters after a partition, each side starts its own entities (`cluster-sharding.md:49-51`).
- **Lost node.** Its shards start elsewhere after the node is removed from the cluster and the configured margin has passed. The margin (`down-removal-margin`) applies only when it is not zero, the termination came from `AddressTerminated`, and the region was still alive (`ShardCoordinator.scala:1131-1138`). It protects only if the losing side of a partition really shuts down.
- **Lost coordinator state.** With dedicated coordinator nodes, stopping all of them at once loses the shard map while shards still run (5.1). A shard can then start on a second region, and its entities with it.
- **"One at a time" is not "exactly once".** A retried request can run twice.

## 8. Verification plan

Each Lean statement comes from a named Quint invariant. Every slice brings its models, its replay and its proofs in the same pull request.

- **Two kinds of model.** The table gives one name per subject, and the names are provisional. A name `x.qnt` stands for up to two files in the crate that owns the behavior: the public contract `specs/interface/x_contract.qnt`, written from Pekko's specs alone, and the internal steps `specs/impl/x_impl.qnt` or `specs/boundary/x_boundary.qnt`, which are tied to that contract ([Spec kinds](spec-kind.md)). They are separate from the start and use `spec-version: 0.2.0`.
- **Replay.** New replays are registered only with `"mode": "quint-connect"`. They run on the real path and have negative controls that name the divergence.

| Subject | What is claimed | Where | Quint model |
|---|---|---|---|
| Vector clock | Merge is commutative, associative and idempotent | Lean | `gossip.qnt` |
| Member status | `can_become` equals the transition table in the model, copied from `Member.scala:301-311`; laws of `highest_priority` | Lean. Not "monotonic": transitions are not linear | `membership.qnt` |
| Reachability | Merge laws of the records | Lean | `reachability.qnt` |
| Reachability and gossip spread | All nodes agree once the network is stable and messages arrive | Quint only, under those conditions | `gossip.qnt` |
| Leader | `leader_of` returns a member of the given data center that is not `Down` and is reachable or the node itself. It prefers the leader statuses (`MembershipState.scala:179-195`) | Lean. Two nodes with different views can each see another leader | `membership.qnt` |
| Age order | `is_older_than` is a strict order on the members of one data center, one member per address | Lean | `membership.qnt` |
| Downing | Each strategy keeps the invariants of the model. Agreement with Pekko is checked by the ported specs, not proven | Lean and Quint | `split_brain_resolver.qnt` |
| Downing, both sides | At most one side survives, only under each strategy's stated conditions | Quint | `split_brain_resolver.qnt` |
| Allocation | One rebalance round respects the configured limits | Lean | `shard_allocation.qnt` |
| Allocation over time | Allocations become balanced when members do not change | Quint | `shard_allocation.qnt` |
| Handoff | No duplicate delivery, order kept per sender. Loss only on listed paths | Quint and replay | `shard_handoff.qnt` |
| Placement during an update | The comparison of two regions as written in `ClusterShardAllocationMixin.scala:46-62`, including the case of different statuses. It is not a consistent order for three regions, so the model also fixes which region is chosen then. No rebalance while versions differ | Lean | `shard_allocation.qnt` |
| Graceful leave | A region's shards are handed off before its node leaves, and at most one coordinator runs at a time, given a graceful leave | Quint and replay | `shard_handoff.qnt` |
| Where sharding runs | A node hosts shards or a coordinator only if it has the matching role, for every combination of the settings in 5.1 | Lean for the decision. `ClusterShardingCoordinatorRoleSpec` is ported as a multi-node test | `coordinator_placement.qnt` |
| Typed sharding with dedicated coordinator nodes | With the classic `start` on the dedicated nodes and typed `init` on the shard nodes, messages reach typed entities, all shards are on the shard nodes, and a new coordinator takes over when the dedicated node that runs it leaves. With only typed `init` on the dedicated nodes, no coordinator starts | New multi-node test, because Pekko has no typed spec for this combination | None |
| Remembered entities | Entity state table (`Shard.scala:141-287`). An invalid transition throws only with `fail-on-invalid-entity-state-transition = on`. By default it is logged and the entity still moves to the new state | Lean | `remember_entities.qnt` |
| Remembered entities, order of store and start | A remembered entity starts only after the store confirms it | Quint | `remember_entities.qnt` |
| Bootstrap decision | The three steps in 6.6, in that order, for every combination of the settings | Lean | `bootstrap.qnt` |
| Bootstrap, several nodes | At most one node forms a new cluster **if** all nodes see the same contact points until the cluster has formed, all contact points must answer, and each contact point matches one node. A negative control turns `contact-with-all-contact-points` off and must find two clusters | Quint and replay | `bootstrap.qnt` |
| Pod deletion cost, several data centers | What the actor does when members of more than one data center are up (6.6) | New multi-node test | None |
| Pod deletion cost | Among the members that get a cost, an older one gets a higher cost | Lean | `pod_deletion_cost.qnt` |

**Rolling update comparison.** A multi-node test replaces the nodes in turn under steady load and records two numbers: how long messages wait, and how many times an entity is active twice. It compares settings of sharding with each other:

| Setting | Values |
|---|---|
| Coordinator nodes | Dedicated nodes (5.1), or the default |
| Order | The node that runs the coordinator is replaced last, or first |
| Leaving | Graceful, or stopped without a graceful leave |

- With dedicated nodes, one more run replaces only the shard nodes. This is the usual application update. In the other runs the dedicated nodes are replaced too, because the order has no meaning otherwise.
- The number of nodes that host shards, the load and the failure detection settings are the same in every run.
- One more run stops all dedicated nodes at the same time while the shard nodes keep running. Another replaces them one after another without a pause. Both record the number of duplicates and whether the first region noticed, and the documentation states the result.
- Expected duplicates are zero in every run that stops one node at a time and waits until the cluster has settled. Waiting times are reported and compared, not used as a pass limit in CI, because they depend on the machine.
- No claim about how much dedicated nodes help is made before this has been measured.

Claims that this design does not make, because they do not hold:

- **"No dual survival" without conditions.** The conditions differ by strategy. `static-quorum` needs the member count to stay at or below `quorum-size * 2 - 1`, and downs everything when it sees more (`DowningStrategy.scala:379-391`). A side that has not seen the extra members does not notice. `keep-majority` handles membership changes that coincide with a partition by downing the side that may be a minority, and that can stop the whole cluster (`docs/src/main/paradox/split-brain-resolver.md:186-193`).
- **"No loss" in handoff.** Pekko drops messages when the buffer is full (`ShardRegion.scala:1225-1234`) and drops buffered messages of a shard at handoff to keep order (`:882-892`). Both go to dead letters.
- **"Unique owner for equal `topology_hash`" and "at most one active instance per `GrainId`".** See 6.2 and the [appendix](#appendix-virtual-actors-deferred).

Multi-node tests need the harness of #459. The multi-JVM specs of the cluster modules are not in `ledger/nodes.yaml` yet, so adding them is part of phase 1. The modules in the crate map from `cluster` to `cluster-sharding-typed` have 183 files named `*Spec` or `*Test` under `src/test`, and 128 specs under `src/multi-jvm`.

## 9. Roadmap

The order follows Pekko's module dependencies, but takes only what the next milestone needs. The first goal is typed sharding on several nodes. Paths of fraktor in this section refer to `main` at `5c40a3f9aa`.

The implementation starts in two lanes (Q1):

- **Lane A** does not need the remote layer: `fraktor-coordination` and the domain crates of cluster, distributed data and sharding (C0 to C3, S2, S4). It starts now.
- **Lane B** is everything in a kernel, from C4 on. It waits for #2804 and for the approval of sections 9.3 to 9.7 by the project owner. The items of section 9.8 are approved (Q4).

### 9.1 Prerequisites

| Needed part | Tracked by | Needed for |
|---|---|---|
| Replaceable actor creation (provider selection) | #2500 | #2804 |
| Rest of the Artery TCP/TLS stream: handshake, encoder and decoder, delivery of system messages and control junction as stream stages, and the wiring in the bundle | #2802 | #2804. Without it no two nodes can talk |
| Remote serializers | #2803, #445. Almost complete | #2804 |
| `AddressTerminated` on the actor side | #2503 | #2804, `ClusterRemoteWatcher` (C5) |
| Remote provider, `RemoteActorRef`, remote watcher actor | #2804 and the rest of #453 | C4 and every later slice of the kernel |
| `ThisActorSystemQuarantinedEvent` and `QuarantinedEvent` on the event stream | #453 | Downing (C9) and core daemon (C6) |
| Multi-node harness | #459, after #2804 | Completion of M1 (C10) |
| A scheduler that an extension can start and close (section 4) | No issue yet. Suggested title: "Let an extension start and close its own scheduler" | C5 |
| A wait in the kernel with a deadline that also tells the pool (item 6 in 9.8) | No issue yet | C5 |
| `ReceptionistSetup` (override of the typed receptionist) | #2502 | Tests in M3. The cluster receptionist itself is chosen by provider in T3 |
| Remote deployment and `RemoteScope` | #2501 (done: the scope and its wire format), #455 | Cluster-aware routers, after M1 |
| Persistence as actors | #886, #2587 | Only `state-store-mode = persistence` and the event-sourced store for remembered entities, after M3 |
| A rule that permits the public Kubernetes API documentation as a reference | No issue yet | `fraktor-discovery-adaptor-kubernetes`, and the Kubernetes parts of management |
| The HTTP crates (6.6, D7) | Phases 1 to 3 of #2694 | The management crates and `fraktor-discovery-adaptor-kubernetes` |

The management crates need three more things:

- `fraktor-pki`, the port of Pekko's `pki`. It has no issue yet.
- ISC in `deny.toml`. `rustls` can be used under Apache-2.0, but it always depends on `rustls-webpki`, which is under ISC only. The owner approved `rustls` and the ISC license on 2026-12-23. The first pull request that implements TLS with `rustls` adds it. If another license that `deny.toml` does not list turns up, for example in a cryptography crate, it is not added without the approval of the project owner.
- Pekko Management as a known source in the tools that check where a file comes from (`tools/license-headers/`). They know only Pekko today, and there is no issue yet.

The rule that permits Apache Pekko HTTP v2.0.1 as a reference (D7) goes into section 9 of `docs/guides/porting-and-design.md` with #2694. The entry for LMDB in `deny.toml` and the text of its license (D8) come with the pull request that adds the crate for it, after M3.

Some issues were listed as prerequisites of the first phases, but are not:

| Issue | Needed for | Evidence |
|---|---|---|
| #948 to #952 (typed persistence, query) | No milestone | The default store of the coordinator is distributed data (`cluster-sharding/src/main/resources/reference.conf:263-267`). The persistent one is classic (`ShardCoordinator.scala:1426`). Typed sharding depends on persistence-typed only optionally (`build.sbt`, 567-573) |
| #455, #2501 | Cluster-aware routers only | `ClusterDeployer` handles routers and `ClusterScope` (`ClusterActorRefProvider.scala:95-156`). The actors of sharding use `Deploy.local` (`ShardRegion.scala:75`, `:99`, `Shard.scala:126`, `ShardCoordinator.scala:90`, `ClusterSharding.scala:829`) |
| #2502 | Tests of M3 | It replaces the receptionist in tests |
| #886, #2587 | The store that uses persistence | As in the first row |

#2684 (polling a future on the dispatcher of the actor that asked) is closed and no longer in the way.

```mermaid
flowchart TD
  I2500["#2500 provider"]
  I2503["#2503 AddressTerminated"]
  I2802["#2802 Artery stream"]
  I2803["#2803 / #445 serializers"]
  I2804["#2804 / #453 remote provider, watcher, quarantine events"]
  I459["#459 multi-node harness"]
  I2502["#2502 ReceptionistSetup"]
  I2501["#2501 deploy scope"]
  I455["#455 remote deployment"]
  A["Lane A: C0 to C3, S2, S4"]
  OK["Owner approves 9.3 to 9.7"]
  B["Lane B: C4 to C9"]
  M1["M1 cluster"]
  M2["M2 classic sharding"]
  M3["M3 typed sharding"]
  RE["Remembered entities, LMDB"]
  R["Cluster-aware routers"]

  I2500 --> I2804
  I2503 --> I2804
  I2802 --> I2804
  I2803 --> I2804
  I2804 --> I459
  I2804 --> B
  A --> OK
  OK --> B
  B --> M1
  I459 --> M1
  M1 --> M2
  M2 --> M3
  I2502 --> M3
  M3 --> RE
  I2501 --> I455
  I455 --> R
  M1 --> R
```

The longest path is #2500 and the rest of #2802, then #2804, #459, M1, M2 and M3.

### 9.2 Milestones

Sections 2 to 8 speak of phases. They map to the milestones like this: phase 1 is M1, phase 2 and the classic part of phase 4 are M2, phase 3 and the typed part of phase 4 are M3.

Every slice starts with the ported specs of Pekko, seen failing. Its contract is written from Pekko's specs only, and the replay runs on the real path and has a negative control (section 8). Every actor runs as in 9.3. No lock or shared state takes the place of an actor. A slice is split into issues of at most 8 points.

**M1: cluster on several nodes**

| Slice | Contents | Crate | Pekko v2.0.0 | Lane |
|---|---|---|---|---|
| C0 | This document, the tables in 9.3 to 9.8, the dependency checks | `tools/xtask`, `scripts` | The sources named in 9.3 to 9.7 | A |
| C1 | `Lease`, `LeaseProvider` | `fraktor-coordination`, `fraktor-coordination-kernel-domain` | `coordination/.../scaladsl/Lease.scala:21-63`, `coordination/.../scaladsl/LeaseProvider.scala:43-120` | A |
| C2 | `Member`, `VectorClock`, `Reachability`, `Gossip`, convergence, leader | `fraktor-cluster-kernel-domain` | `Member.scala:83-92`, `:205-251`, `:301-311`, `:352-356`, `VectorClock.scala:126-202`, `Reachability.scala:132-219`, `Gossip.scala:179-281`, `MembershipState.scala:67-96`, `:179-195` | A |
| C3 | Decisions of the downing strategies | `fraktor-cluster-kernel-domain` | `sbr/DowningStrategy.scala:34-65`, `:225-265`, `:371-392` | A |
| C4 | Settings, messages, serializer, comparison of settings at a join | `fraktor-cluster-kernel` | `JoinConfigCompatChecker.scala:30-171`, `JoinConfigCompatCheckCluster.scala:35-56`, `protobuf/ClusterMessageSerializer.scala:103-104`, `:267-288` | B |
| C5 | `Cluster` extension, provider, remote watcher | `fraktor-cluster-kernel` | `Cluster.scala:93-99`, `:129-144`, `:168-232`, `ClusterActorRefProvider.scala:52-87`, `ClusterRemoteWatcher.scala:40-222` | B |
| C6 | Seed nodes, join, welcome, gossip, leader, leave, down | `fraktor-cluster-kernel` | `SeedNodeProcess.scala:95-337`, `ClusterDaemon.scala:308-316`, `:499-635`, `:661-1089`, `:1144-1409` | B |
| C7 | Heartbeats and failure detection | domain and kernel | `ClusterHeartbeat.scala:42-59`, `:107-260` | B |
| C8 | Events, read view, leave at a coordinated shutdown | `fraktor-cluster-kernel` | `ClusterEvent.scala:654-751`, `ClusterReadView.scala:51-162`, `CoordinatedShutdownLeave.scala:36-79` | B |
| C9 | Downing actor and `DowningProvider` | kernel and bundle | `sbr/SplitBrainResolver.scala:107-200`, `:302-400`, `DowningProvider.scala:55-85` | B |
| C10 | Multi-node tests: `JoinSeedNodeSpec`, `ConvergenceSpec`, `LeaderElectionSpec`, `NodeLeavingAndExitingSpec`, `ClusterDeathWatchSpec`, `RestartNodeSpec`, the specs of the split brain resolver | bundle | `cluster/src/multi-jvm` | B |

M1 is complete when three or more nodes become `Up` through a seed node, and the membership converges as in Pekko's specs after a leave, a crash and a partition.

**M2: classic sharding**

| Slice | Contents | Crate | Pekko v2.0.0 | Lane |
|---|---|---|---|---|
| S1 | Singleton manager | `fraktor-cluster-tools` | `cluster-tools/.../ClusterSingletonManager.scala:180-1254` | B |
| S2 | `LWWRegister`, `VersionVector`, state of pruning, size of a majority | `fraktor-distributed-data-kernel-domain` | `ddata/LWWRegister.scala:95-208`, `ddata/VersionVector.scala`, `ddata/PruningState.scala`, `ddata/Replicator.scala:2618-2626` | A |
| S3 | `Replicator`: read, write, gossip, subscription, pruning | `fraktor-distributed-data-kernel` | `ddata/Replicator.scala:1282-1480` | B |
| S4 | Allocation, state table of entities, state of the coordinator | `fraktor-cluster-sharding-kernel-domain` | `internal/ClusterShardAllocationMixin.scala:35-114`, `internal/LeastShardAllocationStrategy.scala:53-136`, `ShardCoordinator.scala:335-363`, `Shard.scala:141-287` | A |
| S5 | `Shard`, `ShardRegion`, idle passivation | `fraktor-cluster-sharding-kernel` | `Shard.scala:425-620`, `ShardRegion.scala:731-957`, `:1044-1379`, `internal/EntityPassivationStrategy.scala:156-177` | B |
| S6 | Coordinator on distributed data, rebalance, handoff | `fraktor-cluster-sharding-kernel` | `ShardCoordinator.scala:609-698`, `:778-950`, `:1099-1352`, `:1571-2012` | B |
| S7 | `ClusterSharding`, settings, serializer, statistics, health check, coordinator role (5.1). Enabling `remember-entities` fails here | kernel and bundle | `ClusterSharding.scala:180-345`, `:550-569`, `:739-840`, `ClusterShardingHealthCheck.scala:64-134` | B |
| S8 | Multi-node tests: `ClusterShardingSpec`, `ClusterShardingFailureSpec`, `ClusterShardingLeavingSpec`, `ClusterShardingGracefulShutdownSpec`, `ClusterShardingCoordinatorRoleSpec`, `RollingUpdateShardAllocationSpec`, and the comparison in section 8 | bundle | `cluster-sharding/src/multi-jvm` | B |

M2 is complete when messages reach entities on three or more nodes, and shards move after a node is added, leaves or crashes, without one entity being active twice. The last part assumes a correct downing configuration, as in Pekko (section 7).

**M3: typed sharding**

| Slice | Contents | Crate | Pekko v2.0.0 | Lane |
|---|---|---|---|---|
| T1 | Typed `Cluster`, and the singleton settings that sharding uses | `fraktor-cluster-typed` | `cluster-typed/.../internal/AdaptedClusterImpl.scala:125-187` | B |
| T2 | `ORSet`, `ORMap`, `ORMultiMap`, delivery of deltas | domain and kernel of distributed data | `ddata/ORSet.scala`, `ddata/ORMap.scala`, `ddata/ORMultiMap.scala`, `ddata/Replicator.scala:1349-1382` | B |
| T3 | `ClusterReceptionist`. A typed system always starts a receptionist, and in a cluster it is this one | `fraktor-cluster-typed` | `cluster-typed/.../ClusterReceptionist.scala:48-75`, `:190-240`, `internal/receptionist/ReceptionistImpl.scala:27-51` | B |
| T4 | Typed `ClusterSharding`, `EntityTypeKey`, `EntityRef` | `fraktor-cluster-sharding-typed` | `cluster-sharding-typed/.../internal/ClusterShardingImpl.scala:14-330` | B |
| T5 | Multi-node tests of the typed API | bundle | `cluster-sharding-typed/src/multi-jvm` | B |

M3 is complete when `tell` and `ask` reach typed entities on several nodes through `init` and `entity_ref_for`.

**What is in and what waits.** Features that are on by default in Pekko are in. Most of those that are off by default wait. Turning on a feature that waits fails at startup, and it is never ignored. The pull request that adds the crate where it fails records it as a temporary difference in `docs/pekko-differences/`, with an open issue.

| Feature | Default in Pekko | Milestone |
|---|---|---|
| Split brain resolver, all five strategies | Off: `downing-provider-class` is empty (`cluster/src/main/resources/reference.conf:58`) | M1 |
| Coordinator state in distributed data | On (`cluster-sharding/src/main/resources/reference.conf:267`) | M2 |
| Idle passivation, least-shard allocation (both algorithms) | On (`:44-57`, `:291-321` in the same file) | M2 |
| Graceful handoff, placement by `app-version`, no rebalance during an update, coordinator role, health check | Section 5.1 and 6.4 | M2 |
| Deltas of distributed data | On (`distributed-data/src/main/resources/reference.conf:75-77`). `LWWRegister`, the only type in M2, has none | M3 |
| `remember-entities`, `GSet` for it, the durable store in LMDB | Off (`cluster-sharding/src/main/resources/reference.conf:26`) | The one after M3 (Q2) |
| Passivation with a limit, `state-store-mode = persistence`, lease of a shard | Off (`:44`, `:267`, `:426` in the same file) | Later |
| External and consistent hashing allocation, singleton proxy, typed singleton, `ShardedDaemonProcess`, reliable delivery over sharding, replicated sharding | Only if the user asks for it | Later. The allocation trait is public from M2 on |
| Several data centers | One, `default` | Later (item 3 in 9.8). The role of the data center is in `Member` from C2 on |
| Cluster-aware routers | Only if the user asks for it | After M1, with #2501 and #455 (item 7 in 9.8) |
| Publish-subscribe, cluster client, other CRDTs, management, discovery | Not used by sharding | Later |

`fraktor-discovery` and `fraktor-pki` can start at any time. The Kubernetes method of discovery and all of management need phases 1 to 3 of #2694 first. The parts that use TLS also need `fraktor-pki`. Management can start after M1 and needs `fraktor-discovery`. Its parts are independent of each other: bootstrap, the endpoints with the cluster check, `app-version` from Kubernetes, and pod deletion cost. The sharding check follows M2. So do the endpoints for shards, and with them the dependency of `fraktor-cluster-management-http` on sharding.

**Condition for lane B and for every later milestone.** The design of a milestone is complete only when it has all of the following, each with the lines in Pekko:

- **Each actor:** where it starts, its dispatcher and mailbox, its supervisor, and what happens when it fails.
- **Each timer** and the scheduler it uses, and each wait or asynchronous result with its timeout.
- **Every setting** in the `reference.conf` files of its modules, with its default and what it changes.
- **Each mechanism that exists only on the JVM or in Scala** and its equivalent in Rust, with the reason (3.2, step 2).
- **A list of everything else that cannot be built as in Pekko** (3.2, step 3), or the statement that there is nothing. The project owner approves this list before the implementation starts.

Sections 9.3 to 9.8 are this design for M1. M2 and M3 get their own before S1 and T1 start.

### 9.3 M1: actors

*Cluster* is the dispatcher that `pekko.cluster.use-dispatcher` names, *internal* by default. *Internal* and *default* are as in 3.1. An actor "of its parent" runs on the dispatcher that its parent passes on. A bare line number refers to `ClusterDaemon.scala`, unless the same cell names another file before it.

| Actor and path | Parent, start | Dispatcher, mailbox | When it fails | Lifecycle |
|---|---|---|---|---|
| `ClusterDaemon`<br>`/system/cluster` | System guardian. Started by the `Cluster` extension (`Cluster.scala:208-212`) | *Cluster*. Unbounded (`ClusterDaemon.scala:222`) | The guardian has the default strategy (`actor/.../actor/ActorRefProvider.scala:539`), so an `Exception` restarts it. The restart runs `postStop`, which starts `CoordinatedShutdown` | Registers the tasks for `cluster-leave` and `cluster-shutdown` (`:232-244`). Creates supervisor and heartbeat receiver when it is asked for the core daemon (`:254-268`). `postStop` runs `CoordinatedShutdown` if `run-coordinated-shutdown-when-down` is on (`:246-252`) |
| `ClusterCoreSupervisor`<br>`/system/cluster/core` | `ClusterDaemon` (`:254-262`) | Of its parent. Unbounded (`:290`) | Default strategy of `ClusterDaemon` | Creates publisher and core daemon and watches the core daemon (`:298-306`). It does not handle `Terminated`, so the end of the core daemon ends it with a `DeathPactException`. `postStop` calls `Cluster.shutdown` (`:316`) |
| `ClusterDomainEventPublisher`<br>`.../core/publisher` | Supervisor (`:301`) | Of its parent. Unbounded (`ClusterEvent.scala:656`) | Stopped, never restarted: the supervisor logs, sends itself `PoisonPill` and stops the child (`ClusterDaemon.scala:308-314`). The whole extension shuts down | `postStop` publishes `ClusterShuttingDown` and the changes to an empty state (`ClusterEvent.scala:673-677`). `preRestart` is overridden (`:669-671`), but no restart happens |
| `ClusterCoreDaemon`<br>`.../core/daemon` | Supervisor (`ClusterDaemon.scala:304-305`) | Of its parent. Unbounded (`:343`) | As the publisher | States: uninitialized, trying to join, initialized (`:499-635`). Registers the tasks for `cluster-exiting` and `cluster-exiting-done` (`:400-415`). Subscribes to `QuarantinedEvent` (`:481-485`). `postStop` cancels its timers (`:490-497`) |
| Downing actor, `SplitBrainResolver`<br>`.../daemon/downingProvider` | Core daemon, in `preStart`, if the provider gives `Props` (`:456-467`) | *Default*, unless its `Props` name one (3.1) | Restarted (default strategy of the core daemon). It subscribes again and gets the current state as events (`sbr/SplitBrainResolver.scala:122-133`) | Lives as long as the core daemon |
| `ClusterHeartbeatSender`<br>`.../daemon/heartbeatSender` | Core daemon, when it is initialized (`ClusterDaemon.scala:592-593`) | *Cluster*, named in the code | Restarted | Stops itself when its own node is removed (`ClusterHeartbeat.scala:203-206`) |
| `CrossDcHeartbeatSender`<br>`.../daemon/crossDcHeartbeatSender` | The same (`ClusterDaemon.scala:595-598`) | *Cluster*, named in the code | Restarted | Dormant with one data center. Stops when its own node is removed (`CrossDcClusterHeartbeat.scala:167-169`). See item 3 in 9.8 |
| `FirstSeedNodeProcess`<br>`.../daemon/firstSeedNodeProcess-N` | Core daemon, if this node is the first seed (`ClusterDaemon.scala:743-767`) | *Cluster*, named in the code | Restarted | Asks the other seeds. Joins itself at the deadline, or earlier if all answer that they are no members (`SeedNodeProcess.scala:198-268`). Then it stops |
| `JoinSeedNodeProcess`<br>`.../daemon/joinSeedNodeProcess-N` | Core daemon, on every other node (the same lines) | *Cluster*, named in the code | Restarted | Repeats until a seed answers (`SeedNodeProcess.scala:289-337`). Then it stops |
| `ClusterHeartbeatReceiver`<br>`/system/cluster/heartbeatReceiver` | `ClusterDaemon` (`ClusterDaemon.scala:259-261`) | *Cluster* | Restarted (default strategy of `ClusterDaemon`) | Answers every heartbeat (`ClusterHeartbeat.scala:42-71`). Its state is only the extension, so a restart loses nothing |
| `OnMemberStatusChangedListener`<br>`/system/cluster/$x` | `ClusterDaemon`, one for each callback (`ClusterDaemon.scala:269-272`) | *Default* | A failure in the callback is caught and logged. The actor stops (`:1801-1808`) | Runs the callback once. The one for "removed" also runs it in `postStop` (`:1782-1786`) |
| `CoordinatedShutdownLeave`<br>`/system/cluster/$x` | `ClusterDaemon`, in the phase `cluster-leave` (`:273-276`) | *Cluster*, named in the code | Restarted. The phase then ends by its timeout | Leaves, waits until the node is `Leaving`, `Exiting`, `Down` or removed, or finds that it never joined, then answers and stops (`CoordinatedShutdownLeave.scala:36-79`) |
| Listener of the read view<br>`/system/clusterEventBusListener` | System guardian (`ClusterReadView.scala:69-162`) | *Cluster*. Unbounded (`ClusterReadView.scala:71`) | Restarted. It subscribes again and gets the current state | Replaces the snapshot at each event |
| `ClusterRemoteWatcher`<br>`/system/remote-watcher` | System guardian. Started by the provider (`ClusterActorRefProvider.scala:68-74`) | *Internal*, fixed (`ClusterRemoteWatcher.scala:51`). Unbounded (`remote/.../RemoteWatcher.scala:110`) | Restarted. It loses the watches it held, as in Pekko | Takes over nodes that become members (`ClusterRemoteWatcher.scala:70-222`) |

- **The default strategy** restarts a child after an `Exception` and stops it after a failed initialization, `ActorKilledException` or `DeathPactException` (`actor/.../actor/FaultHandling.scala:218-223`).
- **Paths are part of the protocol.** Nodes find each other's actors by path: the heartbeat receiver (`ClusterHeartbeat.scala:69-70`) and the core daemon (`ClusterDaemon.scala:423-424`, `SeedNodeProcess.scala:81`). fraktor uses the same paths.
- **Not in M1:** the actors of cluster-aware pools and groups (`routing/ClusterRouterConfig.scala:404-551`).

### 9.4 M1: timers and deadlines

*Cluster* is the scheduler of the extension. By default this is the scheduler of the system (3.1). In this section and the next, a bare line number refers to the file named last before it.

| Timer | Owner | Interval (setting) | First run | Scheduler |
|---|---|---|---|---|
| `GossipTick` (`ClusterDaemon.scala:429-430`) | core daemon | 1 s (`gossip-interval`) | The later of `periodic-tasks-initial-delay` (1 s) and the interval | Cluster, fixed delay |
| `GossipSpeedupTick` (`:1316-1322`) | core daemon | Once, twice in a round | After 1/3 and 2/3 of `gossip-interval`, if a member is `Down` or fewer than half of the nodes have seen the gossip | Cluster, once |
| `ReapUnreachableTick` (`:433-437`) | core daemon | 1 s (`unreachable-nodes-reaper-interval`) | As `GossipTick` | Cluster, fixed delay |
| `LeaderActionsTick` (`:440-444`) | core daemon | 1 s (`leader-actions-interval`) | As `GossipTick` | Cluster, fixed delay |
| `PublishStatsTick` (`:447-451`) | core daemon | `off` (`publish-stats-interval`) | As `GossipTick` | Cluster, fixed delay. None for `off` and `0s` |
| `HeartbeatTick` (`ClusterHeartbeat.scala:141-146`) | Heartbeat sender | 1 s (`failure-detector.heartbeat-interval`) | As `GossipTick`, with this interval | Cluster, fixed delay |
| `ExpectedFirstHeartbeat` (`:227`) | Heartbeat sender | Once for each new receiver | After `failure-detector.expected-response-after` (1 s) | Cluster, once |
| `HeartbeatTick` and the first heartbeat between data centers (`CrossDcClusterHeartbeat.scala:87-91`, `:184-187`) | Sender between data centers | 3 s, 1 s (`multi-data-center.failure-detector.*`) | As the two rows above | Cluster. Item 3 in 9.8 |
| Retry of the first seed (`SeedNodeProcess.scala:216`) | `FirstSeedNodeProcess` | 1 s, fixed in the code. Ends at `seed-node-timeout` (5 s, `:210`) | 1 s | Cluster, fixed delay |
| Receive timeout (`:291`) | `JoinSeedNodeProcess` | 5 s (`seed-node-timeout`) | After the same time | System, receive timeout of the actor |
| Heartbeat and reaper (`remote/.../RemoteWatcher.scala:142`, `:144`) | `ClusterRemoteWatcher` | 1 s (`pekko.remote.watch-failure-detector.heartbeat-interval`, `unreachable-nodes-reaper-interval`) | After the interval | System, fixed delay |
| Expected first heartbeat (`:314`) | `ClusterRemoteWatcher` | Once for each node | After `expected-response-after` (1 s) | System, once |
| `DelayedQuarantine` (`ClusterRemoteWatcher.scala:151-152`) | `ClusterRemoteWatcher` | Once for each removed node | After `quarantine-removed-node-after` (5 s) | System, once |
| `Tick` (`sbr/SplitBrainResolver.scala:181-183`) | `SplitBrainResolver` | 1 s, fixed in the code | 1 s | System, timer of the actor |
| `AcquireLease` (`:346`) | `SplitBrainResolver` | Once | After the delay in the decision (`acquire-lease-delay-for-minority`, 2 s, or none) | System, timer of the actor |

These limits have no timer of their own. A periodic message checks them:

| Deadline | Setting | Checked |
|---|---|---|
| One join | `retry-unsuccessful-join-after` (10 s) | At each tick while joining (`ClusterDaemon.scala:544`, set in `:824-828`) |
| Joining through the seeds | `shutdown-after-unsuccessful-join-seed-nodes` (`off`) | At each tick before the node is a member (`:518`, `:542`, set in `:552-557`) |
| Time without convergence before `WeaklyUp` | `allow-weakly-up-members` (7 s) | `LeaderActionsTick` (`:1386`) |
| Own node is `Down` | 4 ticks, fixed in the code (`:333`) | `LeaderActionsTick` (`:1427`) |
| Age of tombstones | `prune-gossip-tombstones-after` (24 h) | Wall clock (`:1574`) |
| Age of a received gossip | `gossip-time-to-live` (2 s) | When the core daemon reads it (`Gossip.scala:338-346`) |
| Stable membership before a downing decision | `split-brain-resolver.stable-after` (20 s) | `Tick` of the resolver (`sbr/SplitBrainResolver.scala:192`, `:330`) |
| Longest time without stability | `split-brain-resolver.down-all-when-unstable` (15 s) | The same (`:316-327`) |
| Release of the lease | `lease-majority.release-after` (40 s) | The same (`:360`, `:628`) |

### 9.5 M1: waits and asynchronous results

| Wait or result | Limit | Where the result is handled |
|---|---|---|
| The constructor of `Cluster` blocks until the core daemon exists (`Cluster.scala:217-230`) | `pekko.actor.creation-timeout` (20 s) | On the calling thread. On a timeout or failure it logs, shuts the extension down and uses dead letters as the core daemon. It does not throw |
| Leave at a coordinated shutdown (`ClusterDaemon.scala:238-239`) | Timeout of the phase `cluster-leave` (5 s) | `CoordinatedShutdown` |
| Exit confirmed (`:400-415`) | Timeouts of `cluster-exiting` (10 s) and `cluster-exiting-done` (5 s) | `CoordinatedShutdown` |
| Version that is given later (`Cluster.scala:383-393`, `ClusterDaemon.scala:809-815`) | None. The node joins only after it | Piped to the core daemon on its dispatcher |
| Lease acquired (`sbr/SplitBrainResolver.scala:377-389`) | `lease-operation-timeout` (5 s) | *Internal*, as a message to the resolver, which stashes other messages until then. A failure counts as not acquired |
| Lease released (`:639-647`) | `lease-operation-timeout` (5 s) | The same |

### 9.6 M1: settings

Every key in `cluster/src/main/resources/reference.conf`, and the part of `coordination` that M1 needs. fraktor keeps names and defaults and changes only the root, from `pekko` to `fraktor`.

- *Supported*: works as in Pekko.
- *Supported by registered name*: works, but the value is a registered name and not a class name (item 5 in 9.8).
- *Deferred, fails if used*: any value other than the default stops the startup with an error that names the setting. It is never ignored.
- *Read and checked, no effect*: a wrong value fails, and a right one changes nothing.
- *Not applicable (JVM)*: the setting controls something that exists only on the JVM.

**`pekko.cluster` (`cluster/src/main/resources/reference.conf`)**

| Setting | Line | Default | M1 | Read at | Notes |
|---|---|---|---|---|---|
| `seed-nodes` | 18 | `[]` | Supported | `ClusterSettings.scala:89-93` | Nodes to join at startup |
| `seed-node-timeout` | 25 | `5s` | Supported | `ClusterSettings.scala:94` | First seed: time until it joins itself. Others: interval of the attempts |
| `retry-unsuccessful-join-after` | 29 | `10s` | Supported | `ClusterSettings.scala:95-101` | Deadline of one join, or `off` |
| `shutdown-after-unsuccessful-join-seed-nodes` | 38 | `off` | Supported | `ClusterSettings.scala:102-108` | Runs `CoordinatedShutdown` when joining takes longer |
| `down-removal-margin` | 51 | `off` | Supported | `ClusterSettings.scala:132-138` | Margin that singleton and sharding wait (M2) |
| `downing-provider-class` | 58 | `""` | Supported by registered name | `ClusterSettings.scala:140-144` | Empty means `NoDowning` |
| `quarantine-removed-node-after` | 63 | `5s` | Supported | `ClusterSettings.scala:146-148` | Delay of the quarantine after a graceful removal |
| `allow-weakly-up-members` | 70 | `7s` | Supported | `ClusterSettings.scala:150-159` | Time without convergence before `WeaklyUp`, `on` or `off` |
| `roles` | 79 | `[]` | Supported | `ClusterSettings.scala:163-169` | A role that starts with `dc-` fails |
| `run-coordinated-shutdown-when-down` | 84 | `on` | Supported | `ClusterSettings.scala:187` | Runs `CoordinatedShutdown` when the extension stops |
| `role.<name>.min-nr-of-members` | 94 | — | Supported | `ClusterSettings.scala:177-186` | Members with this role before the leader moves `Joining` to `Up` |
| `app-version` | 112 | `"0.0.0"` | Supported | `ClusterSettings.scala:171-172` | Part of `Member` |
| `min-nr-of-members` | 118 | `1` | Supported | `ClusterSettings.scala:174-176` | Members before the leader moves `Joining` to `Up` |
| `log-info` | 122 | `on` | Supported | `ClusterSettings.scala:52` | Log of cluster events |
| `log-info-verbose` | 127 | `off` | Supported | `ClusterSettings.scala:51` | Also logs each domain event |
| `jmx.enabled` | 130 | `on` | Not applicable (JVM) | `ClusterSettings.scala:188` | See 9.7 and item 4 in 9.8 |
| `jmx.multi-mbeans-in-same-jvm` | 135 | `off` | Not applicable (JVM) | `ClusterSettings.scala:189` | Same |
| `periodic-tasks-initial-delay` | 139 | `1s` | Supported | `ClusterSettings.scala:109` | Lower bound of the first delay of the periodic tasks |
| `gossip-interval` | 142 | `1s` | Supported | `ClusterSettings.scala:110` | Gossip round |
| `gossip-time-to-live` | 145 | `2s` | Supported | `ClusterSettings.scala:111-113` | A gossip that waited longer is not deserialized (`Gossip.scala:338-346`) |
| `leader-actions-interval` | 148 | `1s` | Supported | `ClusterSettings.scala:114` | Leader round |
| `unreachable-nodes-reaper-interval` | 152 | `1s` | Supported | `ClusterSettings.scala:115` | Failure detector round |
| `publish-stats-interval` | 157 | `off` | Supported | `ClusterSettings.scala:116-122` | `0s` publishes at each change (`ClusterDaemon.scala:1750`) |
| `use-dispatcher` | 161 | `"pekko.actor.internal-dispatcher"` | Supported | `ClusterSettings.scala:190` | Dispatcher of the cluster actors (9.3) |
| `gossip-different-view-probability` | 166 | `0.8` | Supported | `ClusterSettings.scala:191` | Prefers nodes with another view |
| `reduce-gossip-different-view-probability` | 170 | `400` | Supported | `ClusterSettings.scala:192` | Cluster size from which that probability falls (`MembershipState.scala:371-390`) |
| `prune-gossip-tombstones-after` | 175 | `24h` | Supported | `ClusterSettings.scala:127-130` | Compared with the wall clock (`ClusterDaemon.scala:1574`) |
| `failure-detector.implementation-class` | 189 | `"org.apache.pekko.remote.PhiAccrualFailureDetector"` | Supported by registered name | `ClusterSettings.scala:54` | Failure detector of one data center |
| `failure-detector.heartbeat-interval` | 192 | `1 s` | Supported | `ClusterSettings.scala:55-57` | Heartbeat round |
| `failure-detector.threshold` | 199 | `8.0` | Supported | `Cluster.scala:129-134` | Passed to the detector |
| `failure-detector.max-sample-size` | 203 | `1000` | Supported | `Cluster.scala:129-134` | Same |
| `failure-detector.min-std-deviation` | 209 | `100 ms` | Supported | `Cluster.scala:129-134` | Same |
| `failure-detector.acceptable-heartbeat-pause` | 216 | `3 s` | Supported | `Cluster.scala:129-134` | Same |
| `failure-detector.monitored-by-nr-of-members` | 220 | `9` | Supported | `ClusterSettings.scala:61-63` | Nodes that watch one node |
| `failure-detector.expected-response-after` | 225 | `1 s` | Supported | `ClusterSettings.scala:58-60` | Delay of the first expected answer |
| `multi-data-center.self-data-center` | 239 | `"default"` | Deferred, fails if used | `ClusterSettings.scala:161` | Any other value fails at startup. The `dc-default` role is always there |
| `multi-data-center.cross-data-center-connections` | 245 | `5` | Read and checked, no effect | `ClusterSettings.scala:77-79` | No effect with one data center, as in Pekko |
| `multi-data-center.cross-data-center-gossip-probability` | 251 | `0.2` | Read and checked, no effect | `ClusterSettings.scala:81-83` | Same |
| `multi-data-center.failure-detector.implementation-class` | 258 | `"org.apache.pekko.remote.DeadlineFailureDetector"` | Read and checked, no effect | `Cluster.scala:136-144` | Pekko makes a detector at the first heartbeat, which never comes with one data center |
| `multi-data-center.failure-detector.acceptable-heartbeat-pause` | 265 | `10 s` | Read and checked, no effect | `Cluster.scala:136-144` | No effect with one data center |
| `multi-data-center.failure-detector.heartbeat-interval` | 268 | `3 s` | Read and checked, no effect | `ClusterSettings.scala:67-69` | Same |
| `multi-data-center.failure-detector.expected-response-after` | 273 | `1 s` | Read and checked, no effect | `ClusterSettings.scala:70-72` | Same |
| `scheduler.tick-duration` | 282 | `33ms` | Supported | `ClusterSettings.scala:193` | Decides whether the cluster starts its own scheduler (9.4) |
| `scheduler.ticks-per-wheel` | 283 | `512` | Read and checked, no effect | `ClusterSettings.scala:194` | Pekko reads it and never uses it: its own scheduler gets only the tick duration (`Cluster.scala:176-178`) |
| `debug.verbose-heartbeat-logging` | 289 | `off` | Supported | `ClusterSettings.scala:226` | Log |
| `debug.verbose-gossip-logging` | 292 | `off` | Supported | `ClusterSettings.scala:227` | Log |
| `configuration-compatibility-check.enforce-on-join` | 305 | `on` | Supported | `ClusterSettings.scala:196` | `off` joins in spite of a difference |
| `configuration-compatibility-check.checkers.pekko-cluster` | 312 | `"org.apache.pekko.cluster.JoinConfigCompatCheckCluster"` | Supported by registered name | `ClusterSettings.scala:197-209` | An empty value turns the checker off |
| `configuration-compatibility-check.sensitive-config-paths.pekko` | 323 | 10 paths | Supported | `ClusterSettings.scala:211-223` | Keys that are never sent. The paths under `pekko.` move to `fraktor.`. The JVM system properties `user.*` and `*ProxyHosts` stay in the list: they cost nothing, and a user may have such a key |

**`pekko.cluster.split-brain-resolver` (same file)**

| Setting | Line | Default | M1 | Read at | Notes |
|---|---|---|---|---|---|
| `active-strategy` | 398 | `keep-majority` | Supported | `sbr/SplitBrainResolverSettings.scala:55-61` | All five strategies. An unknown name fails |
| `stable-after` | 409 | `20s` | Supported | `sbr/SplitBrainResolverSettings.scala:50-53` | Time without a change before a decision |
| `down-all-when-unstable` | 424 | `on` | Supported | `sbr/SplitBrainResolverSettings.scala:63-76` | `on` is 3/4 of `stable-after`, at least 4 seconds |
| `static-quorum.quorum-size` | 444 | `undefined` | Supported | `sbr/SplitBrainResolverSettings.scala:82-88` | Must be set for this strategy, at least 1 |
| `static-quorum.role` | 447 | `""` | Supported | `sbr/SplitBrainResolverSettings.scala:87` | Members that count |
| `keep-majority.role` | 459 | `""` | Supported | `sbr/SplitBrainResolverSettings.scala:80` | Same |
| `keep-oldest.down-if-alone` | 476 | `on` | Supported | `sbr/SplitBrainResolverSettings.scala:92` | Downs an oldest node that is alone |
| `keep-oldest.role` | 480 | `""` | Supported | `sbr/SplitBrainResolverSettings.scala:93` | Members that count |
| `lease-majority.lease-implementation` | 490 | `""` | Supported | `sbr/SplitBrainResolverSettings.scala:99-102` | Must be set for this strategy. The path of a lease section, not a class |
| `lease-majority.lease-name` | 494 | `""` | Supported | `sbr/SplitBrainResolverSettings.scala:107-110` | Default `<system>-pekko-sbr` (`:147`). In fraktor `<system>-fraktor-sbr` |
| `lease-majority.acquire-lease-delay-for-minority` | 498 | `2s` | Supported | `sbr/SplitBrainResolverSettings.scala:104-105` | Delay on the smaller side |
| `lease-majority.release-after` | 501 | `40s` | Supported | `sbr/SplitBrainResolverSettings.scala:112-113` | Time until the lease is given back |
| `lease-majority.role` | 504 | `""` | Supported | `sbr/SplitBrainResolverSettings.scala:115` | Members that count |

**`pekko.actor` (same file)**

| Setting | Line | Default | M1 | Read at | Notes |
|---|---|---|---|---|---|
| `deployment.default.cluster.enabled` | 339 | `off` | Deferred, fails if used | `ClusterActorRefProvider.scala:98-137` | Cluster-aware router. `on` fails at startup |
| `deployment.default.cluster.max-nr-of-instances-per-node` | 348 | `1` | Deferred, fails if used | `routing/ClusterRouterConfig.scala:176,271` | Comes with the routers |
| `deployment.default.cluster.max-total-nr-of-instances` | 356 | `10000` | Deferred, fails if used | `ClusterActorRefProvider.scala:105` | Same |
| `deployment.default.cluster.allow-local-routees` | 361 | `on` | Deferred, fails if used | `routing/ClusterRouterConfig.scala:62,177` | Same |
| `deployment.default.cluster.use-roles` | 364 | `[]` | Deferred, fails if used | `routing/ClusterRouterConfig.scala:63,178` | Same |
| `deployment.default.cluster.use-role` | 368 | `""` | Deferred, fails if used | `routing/ClusterRouterConfig.scala:64,179` | Same. Deprecated in Pekko |
| `serializers.pekko-cluster` | 374 | `"org.apache.pekko.cluster.protobuf.ClusterMessageSerializer"` | Supported by registered name | `protobuf/ClusterMessageSerializer.scala` | The program registers the serializer |
| `serialization-bindings."org.apache.pekko.cluster.ClusterMessage"` | 378 | `pekko-cluster` | Not applicable (JVM) | `ClusterDaemon.scala:44` | The binding is by JVM type. In Rust the message types are registered with the serializer |
| `serialization-bindings."org.apache.pekko.cluster.routing.ClusterRouterPool"` | 379 | `pekko-cluster` | Deferred, fails if used | `protobuf/ClusterMessageSerializer.scala:107,125` | Comes with the routers |
| `serialization-identifiers."org.apache.pekko.cluster.protobuf.ClusterMessageSerializer"` | 383 | `5` | Supported | `protobuf/ClusterMessageSerializer.scala` | Another value, above 40 (D4) |

**`pekko.coordination.lease` (`coordination/src/main/resources/reference.conf`, needed by C1 and `lease-majority`)**

| Setting | Line | Default | M1 | Read at | Notes |
|---|---|---|---|---|---|
| `lease-class` | 9 | `""` | Supported by registered name | `coordination/.../scaladsl/LeaseProvider.scala:104-117` | Registered name of the lease |
| `heartbeat-timeout` | 13 | `120s` | Supported | `coordination/.../TimeoutSettings.scala:23` | Passed to the lease |
| `heartbeat-interval` | 16 | `12s` | Supported | `coordination/.../TimeoutSettings.scala:24-29` | Less than half of `heartbeat-timeout`. An empty string means a tenth, at least 5 seconds |
| `lease-operation-timeout` | 20 | `5s` | Supported | `coordination/.../TimeoutSettings.scala:30` | Same |

M1 also reads settings of other modules:

- `pekko.actor.creation-timeout`: limit of the wait in the constructor (9.5).
- `pekko.remote.watch-failure-detector.*`: the remote watcher (9.4).
- The protocol names that the remote layer accepts, for the check of a joining node (`ClusterDaemon.scala:381-387`).
- `pekko.cluster.auto-down-unreachable-after`: no longer exists. Pekko warns if it is still set (`Cluster.scala:152-159`), and fraktor does too.
- `pekko.management.cluster.bootstrap`: only for the text of a log message (`ClusterDaemon.scala:487-488`).

The keys for a migration from Akka (`ConfigUtil.scala:64-81`) are dropped (D4). The comparison at a join requires `pekko.cluster.downing-provider-class` and `pekko.cluster.split-brain-resolver.active-strategy` (`JoinConfigCompatCheckCluster.scala:27-28`, `:38`). fraktor compares its own keys.

### 9.7 M1: mechanisms of the JVM and Scala

| Mechanism in Pekko | Why it is specific to the JVM or Scala | Equivalent in fraktor |
|---|---|---|
| `DynamicAccess`: downing provider (`DowningProvider.scala:32-40`), join checkers (`JoinConfigCompatChecker.scala:150-157`), scheduler (`Cluster.scala:183-187`), failure detectors (`:129-144`), lease (`coordination/.../scaladsl/LeaseProvider.scala:104-117`) | Reflection | A factory registered under a name in the setup of the system. The setting names it. An unknown name fails where Pekko fails to load the class (3.2, item 5 in 9.8) |
| `Props(classOf[...], args)` (`ClusterDaemon.scala:270`, `sbr/SplitBrainResolver.scala:50-51`) | Reflection over constructors | `Props` with a closure that makes the actor |
| Subscription by `Class`, with subclasses (`Cluster.scala:290-297`, `ClusterEvent.scala:717-735`) | Class objects and inheritance at run time | `EventClass` of the event stream (`crates/actor/kernel/src/kernel/event/event_class.rs:51`). Each event lists the classes it belongs to |
| JMX MBean (`ClusterJmx.scala:29-143`, `:148-262`) | JMX is the management interface of the JVM | No MBean. The list of its members is below |
| `Serializable`, `@SerialVersionUID`, `@transient` | Java serialization. The messages of the cluster use the protobuf serializer (`cluster/src/main/resources/reference.conf:373-380`), so these are only markers | None. A message without a serializer fails, as in Pekko with Java serialization off |
| `GossipEnvelope` with a lazy value and a closure over the bytes (`Gossip.scala:325-347`) | Hidden mutable state inside an immutable message | An enum: a decoded gossip, or bytes with a deadline. The core daemon decodes it, on the same actor and after the same check of the age as in Pekko |
| `ThreadLocalRandom` (`MembershipState.scala:408-419`) | Java class library | `ExecutionHost::random_u64` (`crates/actor/port/src/execution_host.rs:134`) |
| `System.nanoTime`, `System.currentTimeMillis`, `Deadline` | Java class library | `Clock::monotonic` (`crates/actor/port/src/clock.rs:33`), `ExecutionHost::wall_clock_millis` (`crates/actor/port/src/execution_host.rs:139`) |
| `MessageDigest` with SHA-1 (`Gossip.scala:299-302`), `GZIPOutputStream` (`protobuf/ClusterMessageSerializer.scala:129-138`) | Java class library. The Rust standard library has neither | Items 1 and 2 in 9.8 |
| `Await` with `managedBlock` in the constructor of `Cluster` (`Cluster.scala:217-230`) | `ForkJoinPool` | Item 6 in 9.8 |
| `Runnable` callbacks (`ClusterDaemon.scala:1768-1813`) | Exceptions that `NonFatal` catches | A boxed `FnOnce`. A panic is caught with `ExecutionHost::catch` and logged. As in Pekko, it runs on the actor and under no lock |
| Own scheduler with a `MonitorableThreadFactory` (`Cluster.scala:168-205`) | Thread factory of the JVM | The `ThreadFactory` port of fraktor, which names the thread the same way. Needs the work in section 4 |

What the MBean offers:

| Member of the MBean | Where fraktor offers it |
|---|---|
| `getMemberStatus`, `getMembers`, `getUnreachable`, `getLeader` | `Cluster::state` and `Cluster::self_member` from M1 on. HTTP with `fraktor-cluster-management-http` |
| `getClusterStatus` (JSON) | Only the HTTP endpoint of `fraktor-cluster-management-http`. No JSON in the kernel |
| `isSingleton`, `isAvailable` | In Pekko these are internal members of the read view. fraktor derives both from `Cluster::state`. No new public API |
| `join`, `leave`, `down` | The methods of `Cluster` with the same names, from M1 on. HTTP as above |

### 9.8 M1: items for the project owner (approved)

These cannot be built exactly as in Pekko, or differ for a time. **The project owner approved all seven on 2026-12-27, each as in the last column** (Q4 in section 10). The third column gives the reason.

| # | What Pekko does | Why it cannot be the same | Decision |
|---|---|---|---|
| 1 | The seen digest of a gossip is SHA-1 (`Gossip.scala:299-302`) | The kernel has no SHA-1, and the standard library has none. D4 frees the value, not the algorithm that replaces it | A 128-bit hash written in `fraktor-cluster-kernel-domain`. The digest only saves a full gossip, and a collision delays convergence until the next change of `seen` |
| 2 | `Welcome` and gossip are compressed with gzip (`protobuf/ClusterMessageSerializer.scala:100`, `:129-138`) | The kernel has no gzip. The one in `fraktor-stream-adaptor-deflate` is an adaptor, on which a kernel must not depend | Send them uncompressed in M1. The format is free (D4). Measure the size with C10 and add compression behind a port if it is needed |
| 3 | Several data centers. The sender between data centers always starts (`ClusterDaemon.scala:595-598`) | It could be built. It is left out of M1 to reach sharding sooner | Any `self-data-center` other than `default` fails at startup, and the actor does not start. A temporary difference with an issue |
| 4 | `jmx.enabled` is `on` by default (`cluster/src/main/resources/reference.conf:130`) | There is no JMX (3.2) | The two keys are not in the `reference.conf` of fraktor. `off` is accepted, and `on` fails with a message that names the HTTP endpoints |
| 5 | Some settings of M1 have a class name as value ("Supported by registered name" in 9.6) | Reflection (3.2) | Short registered names as defaults, such as `phi-accrual`. A class name of Pekko fails as an unknown name. It is not translated |
| 6 | The constructor of `Cluster` blocks for up to 20 s and tells the pool (`Cluster.scala:217-230`) | `blocking()` is in `fraktor-actor-adaptor-std` (`crates/actor/adaptor-std/src/thread_pool/managed_blocking.rs:41`), which the kernel cannot use. The signal that the kernel gets has no deadline and does not tell the pool (`crates/actor/adaptor-std/src/condvar/completion_signal.rs:35-38`). A host with one context, such as Embassy or Wasm, cannot block at all | Give the signal of the existing port a wait with a deadline, and let the std adaptor run it inside `blocking()`, before C5. On a host that has no such signal, `Cluster` returns an error. M1 supports the std and Tokio hosts |
| 7 | Cluster-aware routers (`ClusterActorRefProvider.scala:95-156`, `routing/ClusterRouterConfig.scala:404-551`) | They need #2501 and #455, and sharding does not use them | `cluster.enabled = on` in a deployment fails. A temporary difference with an issue |

There is nothing else for M1 that is known to differ. The scheduler of the extension (section 4) is not on this list: it can be built as in Pekko and is only missing.

## 10. Decisions

D1, D2, D4, D6, D7 and D8 are decided. D3 and D5 do not apply to this work. The owner approved the design as a whole on 2026-12-23, D7 and D8 on 2026-12-24, and Q1 to Q4 on 2026-12-27.

### D1. How virtual actors relate to sharding (decided)

**Decision**: Cluster Sharding only at first. Virtual actors are not part of this work.

- **Reasons.** Two similar APIs would make users face a hard choice at the very start. Virtual actors without a coordinator also need a handover protocol of their own.
- **When to reconsider.** A real use appears that Cluster Sharding cannot serve.
- **Condition for this design.** It must stay possible to put virtual actors on top of sharding later. The check is that `fraktor-cluster-sharding-typed` ports `EntityTypeKey`, `EntityRef` and `init` as Pekko defines them and keeps them public, so that a later crate can depend on it. No port, crate or type is added for that now.

The options that were compared are summarized in the [appendix](#appendix-virtual-actors-deferred).

### D2. Distributed data (decided)

**Decision**: follow Pekko.

- `distributed-data` is its own group of crates. It is built before sharding and before cluster typed, starting with the CRDTs that the next milestone needs: `LWWRegister` in M2, `ORSet`, `ORMap` and `ORMultiMap` in M3, `GSet` with remembered entities (Q2).
- Sharding uses `state-store-mode = ddata` by default, as in Pekko (`cluster-sharding/src/main/resources/reference.conf:267`).
- There is no `StateStorePort`.

**Reason.** Where Pekko's code gives an answer, fraktor follows it. Pekko's sharding and cluster typed modules both depend on `distributed-data` (section 2).

**Not chosen.** All of distributed data inside phase 1 would delay membership, which does not need it. A `StateStorePort` first would differ from Pekko, and `ClusterReceptionist` needs `ORMultiMap` anyway.

### D3. Execution contract of a grain (not applicable)

Not applicable to this work. A grain is a virtual actor, and virtual actors are deferred (D1). It blocks no milestone.

### D4. One cluster together with Pekko nodes (decided)

**Decision**: not supported. A fraktor cluster has only fraktor nodes. A Pekko node on the JVM joining it, or a fraktor node joining a Pekko cluster, is not supported.

This frees the format of the cluster messages and nothing else.

| No longer needed | Still as in Pekko v2.0.0 |
|---|---|
| The same bytes, serializer ids and manifests as Pekko for the messages of the cluster modules. They must differ, see below | Which messages exist, when they are sent, and what they cause |
| Hashes with the same value as Pekko's, such as the gossip digest (`Gossip.scala:299-302`). They must still be equal on all fraktor nodes | Hashes that users can see: the shard of an entity (`ShardRegion.scala:172`), and the Murmur2 extractor, which matches Kafka (`Murmur2MessageExtractor.scala:25`) |
| Joining Akka nodes during a migration (`ClusterDaemon.scala:653-673`) | Member order by host, port and signed `uid` (6.1), choice of the leader, age order, status transitions, gossip, downing, singleton, distributed data, sharding, handoff |
| Tests with real Pekko nodes in one cluster | The ported Pekko specs, and the join checks for protocol, system name and configuration |

The remote layer does not change. It stays wire compatible with Pekko ([remote-port-plan.md](remote-port-plan.md), decision 2A), so a fraktor system and a Pekko system can still exchange ordinary messages.

**Message format.** The cluster messages use a format that a Pekko node cannot read. They do not reuse the serializer ids and manifests that Pekko's cluster modules register. The reason is that Pekko's own format would let the two kinds of node act on each other's messages when a fraktor system uses the `pekko` protocol name and the same system name:

- A Pekko node could become a member of a fraktor cluster. A direct `Join` checks only the protocol and the system name of the other node (`ClusterDaemon.scala:863-872`). The member would then count in downing decisions and in the choice of the oldest node.
- A fraktor node could stop the cluster extension of a Pekko seed node. Pekko reads `pekko.cluster.downing-provider-class` from a received `InitJoin` without checking that it is there (`JoinConfigCompatCheckCluster.scala:40-41`), and an exception in the core daemon shuts the extension down (`ClusterDaemon.scala:308-316`). This happens if fraktor does not send that key. No check on the fraktor side could prevent it. It comes from reading the code and has not been run.

New bytes under an old id and manifest are not enough, because Pekko drops a message only when reading it fails. The ids to avoid are 5 (`cluster`), 9, 14 and 15 (`cluster-tools`), 11 and 12 (`distributed-data`), 13 (`cluster-sharding`), 28 and 36 (`cluster-typed`), 25 (`cluster-sharding-typed`), and 10 (`cluster-metrics`), from `serialization-identifiers` in the `reference.conf` of each module. Pekko also reserves all ids from 0 to 40 for its own use (`actor/.../serialization/Serializer.scala:60`).

The design of phase 1 decides the rest: how messages are encoded, and the values of the ids, which it chooses outside the range from 0 to 40. The format must also stay compatible between fraktor releases, because rolling updates (6.4) run two releases in one cluster.

**What happens if a Pekko node tries to join by mistake.** This comes from reading the code. It has not been run.

- **With the default protocol names, the join never arrives.** fraktor uses `fraktor`. Pekko allows only `pekko` and `akka` in its settings (`RemoteSettings.scala:206-229`).
  - Pekko to fraktor, with a `fraktor://` seed node: Pekko cannot create a reference for this protocol, so nothing is sent (`RemoteActorRefProvider.scala:524-541`, `:733-744`). With a `pekko://` seed node, the handshake in fraktor's remote kernel refuses the name (`crates/remote/kernel/src/kernel/association/association_registry.rs:216-222`). The Pekko node logs that it could not join and tries again (`SeedNodeProcess.scala:317-326`).
  - fraktor to Pekko: with a `pekko://` address, `Cluster.join` refuses the protocol before anything is sent (`ClusterDaemon.scala:775-780`, to be ported). Seed nodes are contacted before that check. There the Pekko node accepts the handshake, because it compares only its own address (`Handshake.scala:282-289`), but fraktor's remote kernel refuses the answer from a `pekko` address (`association_registry.rs:243-253`). With a `fraktor://` address, the Pekko node drops the handshake with a warning (`Handshake.scala:289-301`).
- **If a fraktor system is set to the `pekko` protocol, the message format keeps the two apart.** The remote layer allows this setting for Pekko compatibility, and the handshake then succeeds. Pekko's cluster checks the protocol against the names that the remote layer accepts (`ClusterDaemon.scala:381-387`, `:863-867`), so that check does not refuse the join. But neither side can read the cluster messages of the other. Pekko logs an error and drops them (`remote/artery/Codecs.scala:694-705`), fraktor does the same, and the joining node keeps trying.

**No extra check.** fraktor adds no check for this that Pekko does not have. The message format makes it unnecessary.

### D5. How strongly to prevent two activations of one grain (not applicable)

Not applicable to this work. A grain is a virtual actor, and virtual actors are deferred (D1). It blocks no milestone. What sharding guarantees is in section 7.

### D6. Reference to Apache Pekko Management (decided)

**Decision**: the documentation, source code and tests of Apache Pekko Management v2.0.0 are permitted references, only for the crates of cluster management. The owner approved this on 2026-12-23.

- **Crates.** `fraktor-cluster-management-*` and `fraktor-discovery-adaptor-kubernetes`.
- **License.** Apache-2.0. The `LICENSE` and `NOTICE` files of this version contain no GPL-family code.
- **Not covered.** Any other crate, and the other projects that Pekko Management depends on. Pekko HTTP has a decision of its own (D7). A Kubernetes `Lease` for the lease downing strategy would need its own approval, because `Lease` belongs to `fraktor-coordination`.
- **Where the rule is.** [Porting and Design](../guides/porting-and-design.md#9-clean-room-policy-no-gpl-family-code-or-dependencies), section 9. It applies since #2522 was merged on 2026-12-23. It also says that the first change with code adapted from Pekko Management adds the `NOTICE` of that project to the `NOTICE` of this repository.

The same question for Proto.Actor is deferred together with virtual actors (D1).

### D7. Pekko HTTP (decided)

**Decision**: the source code of Apache Pekko HTTP v2.0.1 may be read and ported on top of the streams of fraktor. The owner approved this on 2026-12-24.

- **Where.** The crates of #2694. The management crates use them and do not port Pekko HTTP themselves.
- **License.** Apache-2.0.
- **Not covered.** The other projects that Pekko Management or Pekko HTTP depend on.
- **Where the rule is.** #2694 adds it to section 9 of the porting guide. It is not there yet.

### D8. LMDB (decided)

**Decision**: LMDB may be a dependency, as the default durable store of distributed data is in Pekko (`distributed-data/src/main/resources/reference.conf:115`). Its license is the OpenLDAP Public License 2.8. The owner approved this on 2026-12-24 with these conditions:

- Only the crate that stores the data on disk depends on it directly. It is a crate of its own, and the bundle of distributed data wires it (section 2).
- The text of the license is included.
- The pull request that implements the crate adds the license to `deny.toml`. A Rust wrapper can name only its own license and not the one of the LMDB code in it, so `cargo deny` may not report the OpenLDAP license by itself.

The timing follows Q2: the durable store comes with remembered entities, right after M3.

### Q1. Start of the implementation (decided)

**Decision**: the parts that do not need the remote layer start now. The owner approved this on 2026-12-27.

- **Start now (lane A).** C0 to C3, S2 and S4: `fraktor-coordination`, `fraktor-cluster-kernel-domain`, `fraktor-distributed-data-kernel-domain` and `fraktor-cluster-sharding-kernel-domain`.
- **Wait (lane B).** Every slice of a kernel, from C4 on, waits for #2804 and for a new approval by the owner of sections 9.3 to 9.7. The items of section 9.8 are approved (Q4).
- **Reason.** These parts are pure decisions and need the most proofs. A change in the remote layer hardly touches them.

### Q2. Remembered entities (decided)

**Decision**: `remember-entities` and the durable store in LMDB come in the milestone right after M3. The owner approved this on 2026-12-27.

- **Until then,** `remember-entities = on` fails at startup with an error that names the setting. The slice that adds the setting (S7) records this as a temporary difference in `docs/pekko-differences/`, with an open issue.
- **Default behavior does not change.** The setting is `off` in Pekko (`cluster-sharding/src/main/resources/reference.conf:26`). The `Replicator` of sharding then has no durable keys (`ClusterSharding.scala:739-748`).
- **D2 and D8 stay as they are.** Only the time is decided here.

### Q3. Config parser in the cluster kernel (decided)

**Decision**: `fraktor-cluster-kernel` may depend on `fraktor-config-kernel`. This is the second exception to the rule that no kernel depends on a config crate, after the one of #3101. The owner approved this on 2026-12-27.

- **Scope.** This one edge, as a normal dependency. A dev or build dependency, another config crate, another kernel, and every domain or port crate are still rejected ([config-hocon-architecture.md](config-hocon-architecture.md), section 2.2).
- **Reason.** Nodes send each other the compared part of their `Config` at a join (`protobuf/ClusterMessageSerializer.scala:267-281`). A checker that the user writes gets two `Config` values (`JoinConfigCompatChecker.scala:40`), and values are compared as the parser reads them (`:84`).

### Q4. Differences from Pekko in M1 (decided)

**Decision**: all seven items of section 9.8 are approved as recommended there. The owner approved this on 2026-12-27.

- **Records.** The slice that builds an item adds its entry in `docs/pekko-differences/` and, where a contract shows the difference, the `CAUTION` note. Items 3 and 7 are temporary and need an open issue.
- **Item 5 comes first.** `fraktor-coordination` (C1) finds a lease implementation by its registered name and takes typed settings. The record is [884-lease-registered-name.yaml](../pekko-differences/884-lease-registered-name.yaml).

## 11. Out of scope

- Product code of any cluster module.
- Virtual actors, with D3 and D5 (see D1).
- The connection points in section 4. They are tracked in the issues named there.
- `cluster-metrics`.
- Clusters that contain Apache Pekko nodes (D4).
- The modules of Pekko Management that section 2 does not plan.
- `fraktor-edge` (#2062).

## Appendix: virtual actors (deferred)

This keeps the comparison for a later decision. Nothing here is planned.

| | Shape A: directly on the cluster | Shape B: facade over sharding | Shape C: own crate, sharding underneath first |
|---|---|---|---|
| New handover protocol | Needed | Not needed | Not needed at first |
| Two activations of one identity | Possible while nodes join or leave, and during a partition | Same as sharding (section 7) | Same as sharding at first |
| Coordinator | None, so nothing waits for it | Same as sharding | Same as sharding at first |
| What the caller sees | Identity only | Sharding settings can leak | Identity only |

- **Why hashing the local view is not enough.** While D joins, B may already see it as `Up` and C may not. B then sends to D and C to the old owner, and the same identity is active on both.
- **Fit.** Sharding suits work that must not run twice, such as orders and stock. Placement without a coordinator suits work that tolerates a rare duplicate, such as sessions and caches. Versioned writes protect stored state, but not effects outside the store, such as payments.
- **Cluster size is not a criterion.** Sharding does not send every message through the coordinator.
- **Small cases.** For only a few stateful actors, Pekko suggests a cluster singleton (`cluster-sharding.md:33-35`).
