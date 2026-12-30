import Aeneas

/-!
Actor paths and their texts, as Apache Pekko v2.0.0 defines them. Nothing here refers to the Rust
code. `formOf` of `crates/actor-typed/kernel/specs/interface/typed_actor_ref_resolver_contract.qnt`
names the outcomes: `Untouched` is the text of the path as it is, and `DefaultAddress` the text with
the given address.
-/

namespace ActorPathAddress.Spec

open Aeneas.Std

/-- A text, as its UTF-8 bytes. -/
abbrev Text := List U8

/-- `Address(protocol, system, host, port)`. -/
structure Address where
  protocol : Text
  system : Text
  host : Option Text
  port : Option U16
  deriving DecidableEq

/-- `RootActorPath(address, name)` and `ChildActorPath(parent, name, uid)`
(`ActorPath.scala:307, 356`). -/
inductive Path where
  | root (address : Address) (label : Text)
  | child (parent : Path) (label : Text) (uid : I32)

namespace Path

/-- `ActorPath.root.address`. -/
def address : Path → Address
  | .root address _ => address
  | .child parent _ _ => parent.address

/-- `ActorPath.root.name`. -/
def rootName : Path → Text
  | .root _ label => label
  | .child parent _ _ => parent.rootName

/-- `ActorPath.name`. -/
def lastName : Path → Text
  | .root _ label => label
  | .child _ label _ => label

/-- The number of elements below the root. -/
def depth : Path → Nat
  | .root _ _ => 0
  | .child parent _ _ => parent.depth + 1

/-- `ActorPath.equals`, which compares the names up to the root and never a uid
(`ActorPath.scala:482-495`). A root equals only a root (`ActorPath.scala:304`, a case class). -/
def same : Path → Path → Bool
  | .root a n, .root b m => decide (a = b) && decide (n = m)
  | .child p n _, .child q m _ => decide (n = m) && same p q
  | _, _ => false

/-- The text of a path whose root is written as `rootText` (`buildToString`,
`ActorPath.scala:454-476`). A `/` stands between two elements, and none after the root. -/
def textFrom (rootText : Text) : Path → Text
  | .root _ _ => rootText
  | .child (.root _ _) label _ => rootText ++ label
  | .child parent label _ => textFrom rootText parent ++ (47#u8 :: label)

/-- `ActorPath.toString` (`ActorPath.scala:325, 397-402`), for every way to write an address. -/
def text (write : Address → Text) (path : Path) : Text :=
  path.textFrom (write path.address ++ path.rootName)

/-- `RootActorPath.toStringWithAddress` (`ActorPath.scala:329-331`). -/
def rootTextWith (write : Address → Text) (other own : Address) (label : Text) : Text :=
  if own.host.isSome then write own ++ label else write other ++ label

end Path

/-- `IgnoreActorRef.path` (`ActorRef.scala:513-518`): the bytes of `fraktor`, which stands for the
protocol `pekko`, of `local`, of `/` and of `ignore`. -/
def ignorePath : Path :=
  .child
    (.root
      { protocol := [102#u8, 114#u8, 97#u8, 107#u8, 116#u8, 111#u8, 114#u8]
        system := [108#u8, 111#u8, 99#u8, 97#u8, 108#u8]
        host := none
        port := none }
      [47#u8])
    [105#u8, 103#u8, 110#u8, 111#u8, 114#u8, 101#u8] 0#i32

/-- `IgnoreActorRef.isIgnoreRefPath` (`ActorRef.scala:531-532`). -/
def isIgnoreRefPath (path : Path) : Bool := ignorePath.same path

/-- `ActorPath.toStringWithAddress` (`ActorPath.scala:329-331, 415-424`). A root is never the ignore
path, so one definition serves both classes. -/
def toStringWithAddress (write : Address → Text) (other : Address) (path : Path) : Text :=
  if isIgnoreRefPath path then path.text write
  else path.textFrom (Path.rootTextWith write other path.address path.rootName)

end ActorPathAddress.Spec
