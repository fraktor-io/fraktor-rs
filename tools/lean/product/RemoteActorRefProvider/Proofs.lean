/-
Proofs about `crates/remote/kernel-domain/src/remote_provider/` (#453, #2500) against the Spec translated
from `crates/remote/kernel/specs/interface/remote_actor_ref_provider_contract.qnt`, and against Pekko v2.0.0,
`remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala`, for the decisions about new
actors and the start, which the contract leaves out. Every theorem covers all inputs.

| `remote_actor_ref_provider_contract.qnt` | theorem |
|---|---|
| `referenceAt`, `anchorAt`, `externalFor` | `resolve_refines`, `anchor_refines`, `external_address_refines` |
| `ownAddressIsLocal` | `own_address_never_creates_remote_ref`, `ignore_path_always_returns_ignore_ref`, `invalid_text_yields_dead_letters` |
| `refusedAddressIsEmpty` | `remote_ref_iff_every_condition_holds`, `unaccepted_protocol_yields_empty_ref`, `address_without_host_yields_empty_ref` |
| `watchDelivery` | `watch_refines`, `unwatch_refines` |
| `othersGoThroughTheWatcher` | `ordinary_watch_is_intercepted`, `remote_watcher_watch_goes_on_the_wire`, `reverse_watch_is_not_intercepted` |
| `nothingIsLostInSilence` | `silent_drop_iff_unwatch_without_watcher` |
-/
import RemoteActorRefProvider.Funs
import RemoteActorRefProvider.Spec

namespace RemoteActorRefProvider.Proofs

open Aeneas Aeneas.Std Result fraktor_remote_kernel_domain

abbrev Match := remote_provider.address_match.AddressMatch
abbrev Text := remote_provider.path_text.PathText
abbrev Route := remote_provider.resolve_route.ResolveRoute
abbrev Anchor := remote_provider.root_guardian_route.RootGuardianRoute
abbrev ExternalRoute := remote_provider.external_address_route.ExternalAddressRoute
abbrev Watch := remote_provider.watch_route.WatchRoute
abbrev Scope := remote_provider.merged_scope.MergedScope
abbrev Creation := remote_provider.actor_of_route.ActorOfRoute
abbrev Security := remote_provider.transport_security.TransportSecurity
abbrev Notice := remote_provider.unsafe_use_notice.UnsafeUseNotice

/-- Abstraction from the extracted resolution to `Spec.Reference`. -/
def absRoute : Route → Spec.Reference
  | .Ignore => .ignore
  | .Local => .local
  | .Remote => .remote
  | .Empty => .emptyLocal
  | .DeadLetters => .deadLetters

/-- Abstraction from the extracted anchor to `Spec.Reference`. -/
def absAnchor : Anchor → Spec.Reference
  | .RootGuardian => .rootGuardian
  | .Remote => .remote
  | .Empty => .emptyLocal

/-- Abstraction from the extracted external address to `Spec.External`. -/
def absExternal : ExternalRoute → Spec.External
  | .Local => .ownLocalAddress
  | .OfTransport => .transportAddress
  | .Unreachable => .unreachable

/-- Abstraction from the extracted watch route to `Spec.Delivery`. -/
def absWatch : Watch → Spec.Delivery
  | .RemoteWatcher => .toRemoteWatcher
  | .Wire => .onWire
  | .DropWithNotice => .droppedWithWarning
  | .DropSilently => .droppedSilently

/-- The resolution of a path from the facts about its address. -/
def resolvePath (own known host accepted : Bool) : Result Route := do
  let address ← remote_provider.address_match.AddressMatch.decide own known host accepted
  remote_provider.resolve_route.ResolveRoute.of_path address

/-- The anchor of a selection from the facts about its address. -/
def anchorPath (own known host accepted : Bool) : Result Anchor := do
  let address ← remote_provider.address_match.AddressMatch.decide own known host accepted
  remote_provider.root_guardian_route.RootGuardianRoute.decide address

/- Informal: an Artery transport names its own address for every peer (`ArteryTransport.scala:330`). -/
theorem resolve_refines (address : Spec.Address) :
    ∃ route, resolvePath address.own true address.host address.accepted = ok route ∧
      absRoute route = Spec.referenceAt address := by
  cases address <;> simp [resolvePath, Spec.Address.own, Spec.Address.host, Spec.Address.accepted,
    remote_provider.address_match.AddressMatch.decide, remote_provider.resolve_route.ResolveRoute.of_path,
    absRoute, Spec.referenceAt]

/- Informal: a selection starts from the reference that its address leads to. -/
theorem anchor_refines (address : Spec.Address) :
    ∃ anchor, anchorPath address.own true address.host address.accepted = ok anchor ∧
      absAnchor anchor = Spec.anchorAt address := by
  cases address <;> simp [anchorPath, Spec.Address.own, Spec.Address.host, Spec.Address.accepted,
    remote_provider.address_match.AddressMatch.decide,
    remote_provider.root_guardian_route.RootGuardianRoute.decide, absAnchor, Spec.anchorAt]

/- Informal: every address of the model with a host has a port as well. -/
theorem external_address_refines (address : Spec.Address) :
    ∃ route, remote_provider.external_address_route.ExternalAddressRoute.decide address.own address.host
        address.host true = ok route ∧
      absExternal route = Spec.externalFor address := by
  cases address <;> simp [Spec.Address.own, Spec.Address.host,
    remote_provider.external_address_route.ExternalAddressRoute.decide, absExternal, Spec.externalFor]

/- Informal: a text and the path that it spells lead to the same reference (`:592-614, 617-634`). -/
theorem text_and_path_agree (address : Match) :
    remote_provider.resolve_route.ResolveRoute.of_text (.Path address) =
      remote_provider.resolve_route.ResolveRoute.of_path address := by
  cases address <;> rfl

/- Informal: only the path of the ignoring reference leads to it (`:590`). -/
theorem ignore_path_always_returns_ignore_ref (text : Text) :
    remote_provider.resolve_route.ResolveRoute.of_text text = ok .Ignore ↔ text = .Ignore := by
  rcases text with _ | address | _
  · simp [remote_provider.resolve_route.ResolveRoute.of_text]
  · cases address <;> simp [remote_provider.resolve_route.ResolveRoute.of_text,
      remote_provider.resolve_route.ResolveRoute.of_path]
  · simp [remote_provider.resolve_route.ResolveRoute.of_text]

/- Informal: dead letters stand for a text that is no path, and for nothing else (`:612-614`). -/
theorem invalid_text_yields_dead_letters (text : Text) :
    remote_provider.resolve_route.ResolveRoute.of_text text = ok .DeadLetters ↔ text = .Invalid := by
  rcases text with _ | address | _
  · simp [remote_provider.resolve_route.ResolveRoute.of_text]
  · cases address <;> simp [remote_provider.resolve_route.ResolveRoute.of_text,
      remote_provider.resolve_route.ResolveRoute.of_path]
  · simp [remote_provider.resolve_route.ResolveRoute.of_text]

/- Informal: `hasAddress` is asked first, so no other fact counts for an own address
(`:525, 592, 618, 681-682`, #2500). -/
theorem own_address_never_creates_remote_ref (known host accepted : Bool) :
    resolvePath true known host accepted = ok .Local ∧
      anchorPath true known host accepted = ok .RootGuardian := by
  cases known <;> cases host <;> cases accepted <;> simp [resolvePath, anchorPath,
    remote_provider.address_match.AddressMatch.decide, remote_provider.resolve_route.ResolveRoute.of_path,
    remote_provider.root_guardian_route.RootGuardianRoute.decide]

/- Informal: a remote reference needs a foreign address, an answer of the transport, a host and an
accepted protocol (`:596-606, 730-746`). -/
theorem remote_ref_iff_every_condition_holds (own known host accepted : Bool) :
    resolvePath own known host accepted = ok .Remote ↔
      own = false ∧ known = true ∧ host = true ∧ accepted = true := by
  cases own <;> cases known <;> cases host <;> cases accepted <;>
    simp [resolvePath, remote_provider.address_match.AddressMatch.decide,
      remote_provider.resolve_route.ResolveRoute.of_path]

/- Informal: `Wrong protocol of` (`:733-746`) ends in an empty reference (`:535-540, 606-609`). -/
theorem unaccepted_protocol_yields_empty_ref (known host : Bool) :
    resolvePath false known host false = ok .Empty ∧ anchorPath false known host false = ok .Empty := by
  cases known <;> cases host <;> simp [resolvePath, anchorPath,
    remote_provider.address_match.AddressMatch.decide, remote_provider.resolve_route.ResolveRoute.of_path,
    remote_provider.root_guardian_route.RootGuardianRoute.decide]

/- Informal: `Unexpected local address` (`:730-731`) ends in an empty reference (`:535-540, 606-609`). -/
theorem address_without_host_yields_empty_ref (known accepted : Bool) :
    resolvePath false known false accepted = ok .Empty ∧
      anchorPath false known false accepted = ok .Empty := by
  cases known <;> cases accepted <;> simp [resolvePath, anchorPath,
    remote_provider.address_match.AddressMatch.decide, remote_provider.resolve_route.ResolveRoute.of_path,
    remote_provider.root_guardian_route.RootGuardianRoute.decide]

/- Informal: the transport names an address only for a foreign host with a port (`:654-662`). -/
theorem transport_address_iff_foreign_with_port (own host port known : Bool) :
    remote_provider.external_address_route.ExternalAddressRoute.decide own host port known =
        ok .OfTransport ↔
      own = false ∧ host = true ∧ port = true ∧ known = true := by
  cases own <;> cases host <;> cases port <;> cases known <;>
    simp [remote_provider.external_address_route.ExternalAddressRoute.decide]

/- Informal: the way of a `Watch` of the reference itself (`:788-795`). -/
theorem watch_refines (watches : Bool) (watcher : Spec.Watcher) :
    ∃ route, remote_provider.watch_route.WatchRoute.decide true true (watcher = .remoteWatcher) watches =
        ok route ∧
      absWatch route = Spec.watchDelivery watches watcher .droppedWithWarning := by
  cases watches <;> cases watcher <;> simp [remote_provider.watch_route.WatchRoute.decide, absWatch, Spec.watchDelivery]

/- Informal: the way of an `Unwatch` of the reference itself (`:797-802`). -/
theorem unwatch_refines (watches : Bool) (watcher : Spec.Watcher) :
    ∃ route, remote_provider.watch_route.WatchRoute.decide false true (watcher = .remoteWatcher) watches =
        ok route ∧
      absWatch route = Spec.watchDelivery watches watcher .droppedSilently := by
  cases watches <;> cases watcher <;> simp [remote_provider.watch_route.WatchRoute.decide, absWatch, Spec.watchDelivery]

/- Informal: `isWatchIntercepted` holds exactly for a watch of the reference by another actor than the
remote watcher, which exists (`:779-783`). -/
theorem ordinary_watch_is_intercepted (watch ownWatchee byWatcher hasWatcher : Bool) :
    remote_provider.watch_route.WatchRoute.decide watch ownWatchee byWatcher hasWatcher =
        ok .RemoteWatcher ↔
      hasWatcher = true ∧ ownWatchee = true ∧ byWatcher = false := by
  cases watch <;> cases ownWatchee <;> cases byWatcher <;> cases hasWatcher <;>
    simp [remote_provider.watch_route.WatchRoute.decide]

/- Informal: what the remote watcher asks for goes to the other system (`:781-782, 791-792, 800-801`). -/
theorem remote_watcher_watch_goes_on_the_wire (watch ownWatchee : Bool) :
    remote_provider.watch_route.WatchRoute.decide watch ownWatchee true true = ok .Wire := by
  cases watch <;> cases ownWatchee <;> rfl

/- Informal: a watch of a local actor by the reference is a reverse watch (`:780, 791-792, 800-801`). -/
theorem reverse_watch_is_not_intercepted (watch byWatcher : Bool) :
    remote_provider.watch_route.WatchRoute.decide watch false byWatcher true = ok .Wire := by
  cases watch <;> cases byWatcher <;> rfl

/- Informal: only an `Unwatch` without a remote watcher leaves no trace (`:797-802`). -/
theorem silent_drop_iff_unwatch_without_watcher (watch ownWatchee byWatcher hasWatcher : Bool) :
    remote_provider.watch_route.WatchRoute.decide watch ownWatchee byWatcher hasWatcher =
        ok .DropSilently ↔
      hasWatcher = false ∧ watch = false := by
  cases watch <;> cases ownWatchee <;> cases byWatcher <;> cases hasWatcher <;>
    simp [remote_provider.watch_route.WatchRoute.decide]

/- Informal: `if (systemService) local.actorOf(..)` (`:430`). -/
theorem system_actor_is_always_local (scope : Scope) (localOnly allowed permitted : Bool) :
    remote_provider.actor_of_route.ActorOfRoute.decide true scope localOnly allowed permitted =
      ok .Local := by
  rfl

/- Informal: `hasAddress` is asked before the scope of the props (`:487-489`). -/
theorem own_address_beats_local_only_props (system localOnly allowed permitted : Bool) :
    remote_provider.actor_of_route.ActorOfRoute.decide system .RemoteHere localOnly allowed permitted =
      ok .Local := by
  cases system <;> rfl

/- Informal: local-only props are refused exactly for the address of another system (`:489-491`). -/
theorem refused_iff_local_only_elsewhere (system : Bool) (scope : Scope)
    (localOnly allowed permitted : Bool) :
    remote_provider.actor_of_route.ActorOfRoute.decide system scope localOnly allowed permitted =
        ok .Refused ↔
      system = false ∧ scope = .RemoteElsewhere ∧ localOnly = true := by
  cases system <;> cases scope <;> cases localOnly <;> cases allowed <;> cases permitted <;>
    simp [remote_provider.actor_of_route.ActorOfRoute.decide]

/- Informal: another system makes an actor only when the features are on and the subclass agrees
(`:486-514`). -/
theorem remote_iff_elsewhere_and_allowed (system : Bool) (scope : Scope)
    (localOnly allowed permitted : Bool) :
    remote_provider.actor_of_route.ActorOfRoute.decide system scope localOnly allowed permitted =
        ok .Remote ↔
      system = false ∧ scope = .RemoteElsewhere ∧ localOnly = false ∧ allowed = true ∧
        permitted = true := by
  cases system <;> cases scope <;> cases localOnly <;> cases allowed <;> cases permitted <;>
    simp [remote_provider.actor_of_route.ActorOfRoute.decide]

/- Informal: the start for all settings: the watchers (`:176-177, 281-282`), the later warnings
(`:179-182, 397-399`), the direct use (`:341-347`) and the encryption (`:361-383`). -/
theorem startup_follows_the_settings (cluster unsafeUse unsafeWatch direct : Bool) (security : Security) :
    ∃ policy, remote_provider.startup_policy.StartupPolicy.decide cluster unsafeUse unsafeWatch direct
        security = ok policy ∧
      (policy.starts_watchers = true ↔ cluster = true ∨ unsafeUse = true) ∧
      (policy.warns_of_dropped_use = true ↔
        cluster = false ∧ unsafeUse = false ∧ unsafeWatch = true) ∧
      policy.warns_of_direct_use = direct ∧
      (policy.warns_of_plain_text = false ↔ security = .Tls) := by
  cases cluster <;> cases unsafeUse <;> cases unsafeWatch <;> cases security <;>
    simp [remote_provider.startup_policy.StartupPolicy.decide]

/- Informal: `warnIfUseUnsafeWithoutCluster` says nothing in a cluster, and one of two lines without one
(`:350-359`). -/
theorem unsafe_use_notice_follows_the_settings (cluster unsafeUse unsafeWatch direct : Bool)
    (security : Security) :
    ∃ policy, remote_provider.startup_policy.StartupPolicy.decide cluster unsafeUse unsafeWatch direct
        security = ok policy ∧
      (policy.unsafe_use = .Silent ↔ cluster = true) ∧
      (policy.unsafe_use = .EnabledAnyway ↔ cluster = false ∧ unsafeUse = true) ∧
      (policy.unsafe_use = .ClusterRecommended ↔ cluster = false ∧ unsafeUse = false) := by
  cases cluster <;> cases unsafeUse <;> cases unsafeWatch <;> cases security <;>
    simp [remote_provider.startup_policy.StartupPolicy.decide]

end RemoteActorRefProvider.Proofs
