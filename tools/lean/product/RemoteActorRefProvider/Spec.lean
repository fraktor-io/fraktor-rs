/-
The references and the watches of the remote provider, translated from the Quint model
`crates/remote/kernel/specs/interface/remote_actor_ref_provider_contract.qnt` (#453, #2500).

What is translated:

| `remote_actor_ref_provider_contract.qnt` | here |
|---|---|
| `Address`, `hasAddress`, `makesRemote` | `Address`, `Address.own`, `Address.makesRemote` |
| `Reference`, `referenceAt`, `referenceOf`, `anchorAt` | `Reference`, `referenceAt`, `referenceOf`, `anchorAt` |
| `External`, `externalFor` | `External`, `externalFor` |
| `Watcher`, `Delivery`, `watchDelivery` | `Watcher`, `Delivery`, `watchDelivery` |

Pekko v2.0.0, `remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:524-813`.
Whether an actor runs below the address is the matter of the local provider, so `Reference.local` stands
for both `Local` and `EmptyLocal` of a path of this system.
-/

namespace RemoteActorRefProvider.Spec

/-- The addresses that a path can have (`RemoteActorRefProvider.scala:681-682, 730-746`). -/
inductive Address where
  | selfLocal
  | selfRemote
  | peer
  | peerWithWrongProtocol
  | otherLocal
  deriving DecidableEq, Repr

/-- `hasAddress` (`RemoteActorRefProvider.scala:681-682`). -/
def Address.own : Address → Bool
  | .selfLocal | .selfRemote => true
  | .peer | .peerWithWrongProtocol | .otherLocal => false

/-- The address is more than the name of a system (`RemoteActorRefProvider.scala:730-731`). -/
def Address.host : Address → Bool
  | .selfLocal | .otherLocal => false
  | .selfRemote | .peer | .peerWithWrongProtocol => true

/-- The settings accept the protocol (`RemoteActorRefProvider.scala:733-746`). -/
def Address.accepted : Address → Bool
  | .peerWithWrongProtocol => false
  | .selfLocal | .selfRemote | .peer | .otherLocal => true

/-- The references that a caller gets (`RemoteActorRefProvider.scala:524-634`). -/
inductive Reference where
  | ignore
  | local
  | rootGuardian
  | remote
  | emptyLocal
  | deadLetters
  deriving DecidableEq, Repr

/-- The reference at an address (`RemoteActorRefProvider.scala:592-610`). -/
def referenceAt : Address → Reference
  | .selfLocal | .selfRemote => .local
  | .peer => .remote
  | .peerWithWrongProtocol | .otherLocal => .emptyLocal

/-- The anchor of a selection at an address (`RemoteActorRefProvider.scala:524-541`). -/
def anchorAt : Address → Reference
  | .selfLocal | .selfRemote => .rootGuardian
  | .peer => .remote
  | .peerWithWrongProtocol | .otherLocal => .emptyLocal

/-- What `getExternalAddressFor` answers (`RemoteActorRefProvider.scala:654-662`). -/
inductive External where
  | ownLocalAddress
  | transportAddress
  | unreachable
  deriving DecidableEq, Repr

/-- The address of this system for a peer (`RemoteActorRefProvider.scala:654-662`). -/
def externalFor : Address → External
  | .selfLocal | .selfRemote => .ownLocalAddress
  | .peer | .peerWithWrongProtocol => .transportAddress
  | .otherLocal => .unreachable

/-- Who watches (`RemoteActorRefProvider.scala:779-783`). -/
inductive Watcher where
  | ordinaryActor
  | remoteWatcher
  deriving DecidableEq, Repr

/-- Where a watch goes (`RemoteActorRefProvider.scala:785-802`). -/
inductive Delivery where
  | onWire
  | toRemoteWatcher
  | droppedWithWarning
  | droppedSilently
  deriving DecidableEq, Repr

/-- The way of a watch of the reference itself (`RemoteActorRefProvider.scala:785-802`). -/
def watchDelivery (watches : Bool) (watcher : Watcher) (dropped : Delivery) : Delivery :=
  if watches = false then dropped
  else if watcher = .remoteWatcher then .onWire
  else .toRemoteWatcher

end RemoteActorRefProvider.Spec
