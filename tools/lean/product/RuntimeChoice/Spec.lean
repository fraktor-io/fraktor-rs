/-
Which runtimes a new actor system could start on (#3601).

Pekko v2.0.0 has one such choice, the default executor. A given `ExecutionContext` is used, and the
configured fallback only where none was given (`actor/src/main/resources/reference.conf:390-399`,
`actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:602-624`). Its configuration
names exactly one fallback, so it never has to refuse. In fraktor the caller can pass a boundary, a
setup can bring a runtime, and the binary can link any number of defaults, so a system may have none
or several. It must then start on none of them.

The definitions list the runtimes one by one and say nothing about the order of the checks.
-/

namespace RuntimeChoice.Spec

/-- One runtime that a new system could start on. -/
inductive Source where
  | boundary
  | setup
  | default (index : Nat)

/-- Whoever creates the system chose `source`. -/
def Chosen (hasSetup hasBoundary : Bool) : Source → Prop
  | .boundary => hasBoundary = true
  | .setup => hasSetup = true
  | .default _ => False

/-- `source` is offered to the system: it was chosen, or it is a linked default and nothing was. -/
def Offered (hasSetup : Bool) (defaults : Nat) (hasBoundary : Bool) (source : Source) : Prop :=
  Chosen hasSetup hasBoundary source ∨
    (∃ index, index < defaults ∧ source = .default index) ∧
      ∀ other, ¬ Chosen hasSetup hasBoundary other

/-- `source` is the only runtime that is offered. -/
def OnlyOffer (hasSetup : Bool) (defaults : Nat) (hasBoundary : Bool) (source : Source) : Prop :=
  Offered hasSetup defaults hasBoundary source ∧
    ∀ other, Offered hasSetup defaults hasBoundary other → other = source

end RuntimeChoice.Spec
