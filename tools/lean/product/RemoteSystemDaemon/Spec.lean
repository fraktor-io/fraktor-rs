/-
The decisions of the remote daemon translated from the Quint model
`crates/remote/kernel/specs/interface/remote_system_daemon_contract.qnt` (#453).

What is translated:

| `remote_system_daemon_contract.qnt` | here |
|---|---|
| `verdict` | `checks`, `verdict` |
| `reported`, `hookDoneWithoutChildren` | `HookDone` |
| `deployed`, `ended` | `Change`, `count` |
| `selected` | `Names` |

The model has no creation under way, as Pekko holds its switch meanwhile (`RemoteDaemon.scala:256`).
The count of the open creations stands for that switch: a hook is done only without one.

Pekko v2.0.0, `remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:84-281`.
-/

namespace RemoteSystemDaemon.Spec

/-- What a deployment comes to (`RemoteDaemon.scala:173-277`). -/
inductive Outcome where
  | created
  | refusedUntrusted
  | refusedClass
  | refusedPath
  | refusedTerminating
  deriving DecidableEq, Repr

/-- The refusals in the order in which the daemon looks for them: untrusted mode
(`RemoteDaemon.scala:174`), the allow list (`:180`), the path (`:245`) and the switch (`:256`). -/
def checks (untrusted classAllowed remotePath terminating : Bool) : List (Bool × Outcome) :=
  [(untrusted, .refusedUntrusted), (!classAllowed, .refusedClass), (!remotePath, .refusedPath),
    (terminating, .refusedTerminating)]

/-- The first refusal that holds, or else a new child. -/
def verdict (untrusted classAllowed remotePath terminating : Bool) : Outcome :=
  (((checks untrusted classAllowed remotePath terminating).find? (·.1)).map (·.2)).getD .created

/-- `terminationHookDoneWhenNoChildren` (`RemoteDaemon.scala:279-281`), once no creation is open. -/
def HookDone (terminating : Bool) (creations : Nat) (hasChildren : Bool) : Prop :=
  terminating = true ∧ creations = 0 ∧ hasChildren = false

/-- A path names a child when it has no uid, or the one of the child
(`RemoteDaemon.scala:130-133`; `ActorCell.undefinedUid` is 0). -/
def Names (requestedUid childUid : Int) : Prop :=
  requestedUid = 0 ∨ requestedUid = childUid

/-- What happens to the children of one supervisor. -/
inductive Change where
  | added
  | removed
  deriving DecidableEq, Repr

/-- The number of children in the entry of a supervisor after `change`
(`RemoteDaemon.scala:93-116`). The end of a child that is not in the entry changes nothing. -/
def count (children : Nat) : Change → Nat
  | .added => children + 1
  | .removed => children - 1

end RemoteSystemDaemon.Spec
