/-! Pure model of the `fraktor-actor-typed-kernel` `Props` linked-chain resolution and
`DispatcherSelector` / `MailboxSelector` first-wins precedence
(`crates/actor-typed/kernel/src/{props.rs,props/dispatcher_selector.rs}`,
`crates/actor-typed/domain/src/props/props_lookup.rs`,
Pekko v2.0.0 `Props.scala:26-235`, #1337). -/

namespace TypedProps

inductive DispatcherSelector where
  | default : DispatcherSelector
  | sameAsParent : DispatcherSelector
  | fromConfig (path : String) : DispatcherSelector
  deriving DecidableEq, Repr

inductive MailboxSelector where
  | bounded (capacity : Nat) : MailboxSelector
  | fromConfig (path : String) : MailboxSelector
  deriving DecidableEq, Repr

inductive PropsEntry where
  | dispatcher (selector : DispatcherSelector) : PropsEntry
  | mailbox (selector : MailboxSelector) : PropsEntry
  deriving DecidableEq, Repr

abbrev PropsChain := List PropsEntry

def empty : PropsChain := []

def withDispatcher (selector : DispatcherSelector) (chain : PropsChain) : PropsChain :=
  .dispatcher selector :: chain

def withMailbox (selector : MailboxSelector) (chain : PropsChain) : PropsChain :=
  .mailbox selector :: chain

def firstDispatcher : PropsChain → Option DispatcherSelector
  | [] => none
  | .dispatcher d :: _ => some d
  | .mailbox _ :: rest => firstDispatcher rest

def resolveDispatcher (chain : PropsChain) : DispatcherSelector :=
  match firstDispatcher chain with
  | some d => d
  | none => .default

def firstMailbox : PropsChain → Option MailboxSelector
  | [] => none
  | .mailbox m :: _ => some m
  | .dispatcher _ :: rest => firstMailbox rest

def allDispatchers : PropsChain → List DispatcherSelector
  | [] => []
  | .dispatcher d :: rest => d :: allDispatchers rest
  | .mailbox _ :: rest => allDispatchers rest

def allMailboxes : PropsChain → List MailboxSelector
  | [] => []
  | .mailbox m :: rest => m :: allMailboxes rest
  | .dispatcher _ :: rest => allMailboxes rest

def withoutDispatchers : PropsChain → PropsChain
  | [] => []
  | .dispatcher _ :: rest => withoutDispatchers rest
  | .mailbox m :: rest => .mailbox m :: withoutDispatchers rest

def onlyDispatchers : PropsChain → PropsChain
  | [] => []
  | .dispatcher d :: rest => .dispatcher d :: onlyDispatchers rest
  | .mailbox _ :: rest => onlyDispatchers rest

def dispatcherKindCode : DispatcherSelector → Nat
  | .default => 1
  | .sameAsParent => 2
  | .fromConfig _ => 3

def entryDispatcherCode : PropsEntry → Nat
  | .dispatcher d => dispatcherKindCode d
  | .mailbox _ => 0

def resolveDispatcherCode : List Nat → Nat
  | [] => 1
  | c :: rest => if c != 0 then c else resolveDispatcherCode rest

end TypedProps
