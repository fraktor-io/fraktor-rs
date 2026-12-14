import HeavyQueueGuard

namespace ExtensionRegistration.Spec

inductive Caller (Context : Type) where
  | knownClassic (context : Context)
  | anonymousClassic
  | knownWeak (context : Context)
  | anonymousWeak

/-- Translation of `extension_registry.qnt#reenters`, used by `mayWait` and `reenter`. -/
def Reenters {Context : Type} (caller owner : Caller Context) : Prop :=
  match caller, owner with
  | .anonymousClassic, .anonymousClassic => True
  | .knownClassic callerId, .knownClassic ownerId => callerId = ownerId
  | .knownClassic callerId, .knownWeak ownerId => callerId = ownerId
  | .knownWeak callerId, .knownClassic ownerId => callerId = ownerId
  | .knownWeak callerId, .knownWeak ownerId => callerId = ownerId
  | _, _ => False

/-- Translation of `extension_registry.qnt#mayWaitTyped`. -/
def MayWaitTyped {Context : Type} (caller owner : Caller Context) : Prop :=
  match caller, owner with
  | .knownWeak callerId, .knownClassic ownerId => callerId ≠ ownerId
  | .knownWeak callerId, .knownWeak ownerId => callerId ≠ ownerId
  | _, _ => False

section Preparation

variable {K S : Type} [DecidableEq K]

/-- Translation of `extension_registry.qnt#prepares`, with a preparation `e` of
the model read as the step `(extensionOf e, e)`. -/
def Prepares (order : List (K × S)) (extension : K) : Bool :=
  order.any (fun step => decide (step.1 = extension))

/-- Translation of `extension_registry.qnt#keepFirst`. -/
def KeepFirst (order : List (K × S)) (step : K × S) : List (K × S) :=
  if Prepares order step.1 then order else order ++ [step]

/-- Translation of `extension_registry.qnt#joinPreparations`. -/
def JoinPreparations (first later : List (K × S)) : List (K × S) :=
  later.foldl KeepFirst first

end Preparation

end ExtensionRegistration.Spec
