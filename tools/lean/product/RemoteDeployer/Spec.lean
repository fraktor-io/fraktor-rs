/-
The decisions of the remote deployer (#455), translated from the Quint model
`crates/remote/kernel/specs/interface/remote_deployer_contract.qnt` and from the Pekko code it cites.

| source | here |
|---|---|
| `outcomeOf`, `routerFor` of the contract | `parse` |
| `layerOver` of the contract | `Router.wrapsRemote` |
| `outcomeOfNodes` and the `RemoteObject` of `outcomeOf` | `withReference`, `getString`, `getStringList` |
| `RemoteActorRefProvider.scala:454-473`, which the contract leaves out | `lookupRemotes`, `lookup` |

Pekko v2.0.0, `remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:35-56`,
`actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:269-275`,
`remote/src/main/resources/reference.conf:140-156`,
`remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:87-93`.
-/

namespace RemoteDeployer.Spec

/-- A value of a configuration. The fields of an object are what it has at each key. -/
inductive Value where
  | null
  | scalar (text : String)
  | list (items : List Value)
  | object (fields : String → Option Value)
  | unresolved

/-- `config.withFallback(default)` (`Deployer.scala:271`) at the one path that `reference.conf` gives `reference`:
objects are merged key by key, and any other value that is written hides what the fallback has at its path and
beneath it. -/
def withReference (reference : Value) : List String → Option Value → Value
  | [], none => reference
  | [], some written => written
  | key :: rest, none =>
    .object fun k => if k = key then some (withReference reference rest none) else none
  | key :: rest, some (.object fields) =>
    .object fun k => if k = key then some (withReference reference rest (fields key)) else fields k
  | _ :: _, some written => written

/-- The value at a path. A getter throws when there is none, and when a value above it is no object. -/
def valueAt : List String → Value → Option Value
  | [], value => some value
  | key :: rest, .object fields => (fields key).bind (valueAt rest)
  | _ :: _, _ => none

/-- The value as a text, where `none` is an exception of `getString`. -/
def asText : Value → Option String
  | .scalar text => some text
  | _ => none

/-- The items of a list, where `none` is an exception of `getStringList`. An object is a list of its `indexed`
values, the ones that have a number as key, when it has any. -/
def asList (indexed : (String → Option Value) → List Value) : Value → Option (List Value)
  | .list items => some items
  | .object fields => if indexed fields = [] then none else some (indexed fields)
  | _ => none

/-- `getString` (`RemoteDeployer.scala:41`). -/
def getString (path : List String) (config : Value) : Option String :=
  (valueAt path config).bind asText

/-- `getStringList` (`RemoteDeployer.scala:45`). -/
def getStringList (indexed : (String → Option Value) → List Value) (path : List String)
    (config : Value) : Option (List String) :=
  ((valueAt path config).bind (asList indexed)).bind (List.mapM asText)

/-- The routers that the deployer tells apart (`RemoteDeployer.scala:46-50`). -/
inductive Kind where
  | noRouter
  | pool
  | other
  deriving DecidableEq, Repr

/-- What a section comes to (`RemoteDeployer.scala:39-54`). -/
inductive Outcome where
  | remoteScope
  | unparseableNodeName
  | malformedTargetNode
  | remotePool
  | unchanged
  deriving DecidableEq, Repr

/-- Whether an item of `target.nodes` is no address, for which `AddressFromURIString(_)` throws
(`RemoteDeployer.scala:45`). -/
def anyMalformed {Address : Type} (read : String → Option Address) (nodes : List String) : Bool :=
  nodes.any (fun node => (read node).isNone)

/-- `parseConfig` with `read` for `AddressFromURIString` (`RemoteDeployer.scala:41-51`). The addresses
of `target.nodes` are all read before the router is asked for (`:45-46`). -/
def parse {Address : Type} (read : String → Option Address) (remote : String)
    (nodes : List String) (router : Kind) : Outcome :=
  if (read remote).isSome then .remoteScope
  else if remote ≠ "" then .unparseableNodeName
  else if anyMalformed read nodes then .malformedTargetNode
  else if nodes = [] ∨ router = .noRouter then .unchanged
  else if router = .pool then .remotePool
  else .unchanged

/-- A router, where a remote pool has a pool inside it (`RemoteRouterConfig.scala:47`). -/
inductive Router where
  | plain
  | remote (inner : Router)
  deriving DecidableEq, Repr

/-- Whether a router is a remote pool. -/
def Router.isRemote : Router → Bool
  | .plain => false
  | .remote _ => true

/-- Whether the pool inside a remote pool is a remote pool. -/
def Router.wrapsRemote : Router → Bool
  | .plain => false
  | .remote inner => inner.isRemote

/-- `lookupRemotes`: the elements that the deployment is looked up by
(`RemoteActorRefProvider.scala:455-463`). -/
def lookupRemotes : List String → Option (List String)
  | [] => none
  | head :: rest =>
    if head = "remote" then lookupRemotes (rest.drop 2)
    else if head = "user" then some rest
    else none
  termination_by path => path.length
  decreasing_by simp only [List.length_drop, List.length_cons]; exact Nat.lt_succ_of_le (Nat.sub_le _ _)

/-- The lookup of `actorOf` (`RemoteActorRefProvider.scala:466-473`). -/
def lookup : List String → Option (List String)
  | [] => none
  | head :: rest =>
    if head = "user" ∨ head = "system" then some rest
    else if head = "remote" then lookupRemotes (head :: rest)
    else none

/-- The elements of hops to other nodes: `remote`, a protocol, and a host with its port
(`RemoteActorRefProvider.scala:436-440`). -/
def hops : List (String × String) → List String
  | [] => []
  | (protocol, node) :: rest => "remote" :: protocol :: node :: hops rest

end RemoteDeployer.Spec
