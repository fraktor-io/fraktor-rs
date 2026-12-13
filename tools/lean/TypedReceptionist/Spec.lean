import HeavyQueueGuard
import TypedReceptionist.Generated

/-! Project the set updates of `local_receptionist.qnt` onto one (key, actor)
pair. At this granularity union inserts a member, exclusion removes it,
and a listing includes the actor exactly when the service set contains it. -/

namespace TypedReceptionist.Spec

open fraktor_actor_typed_domain
open receptionist.membership receptionist.receptionist_action receptionist.receptionist_transition

def register (wasSubscribed : Bool) : ReceptionistTransition :=
  ⟨⟨true, wasSubscribed⟩, true⟩

def deregister (wasRegistered wasSubscribed registeredUnderAnyKey : Bool) : ReceptionistTransition :=
  ⟨⟨wasRegistered && !registeredUnderAnyKey, wasSubscribed⟩, registeredUnderAnyKey⟩

def subscribe (wasRegistered : Bool) : ReceptionistTransition :=
  ⟨⟨wasRegistered, true⟩, false⟩

def serviceTerminated (wasRegistered wasSubscribed : Bool) : ReceptionistTransition :=
  ⟨⟨false, wasSubscribed⟩, wasRegistered⟩

def subscriberTerminated (wasRegistered : Bool) : ReceptionistTransition :=
  ⟨⟨wasRegistered, false⟩, false⟩

/-- The roles of one actor under two keys, combined. -/
def merge (a b : Membership) : Membership :=
  ⟨a.registered || b.registered, a.subscribed || b.subscribed⟩

/-- The roles an actor holds under all keys, folded from its memberships as
`Registry::roles_across_keys` folds them. -/
def rolesAcrossKeys (roles : List Membership) : Membership :=
  roles.foldl merge ⟨false, false⟩

/-- The list representation used by `Listing::erase`, projected to actor identities. -/
def insertRef {Ref : Type} [DecidableEq Ref] (seen : List Ref) (actor : Ref) : List Ref :=
  if actor ∈ seen then seen else seen ++ [actor]

def eraseRefs {Ref : Type} [DecidableEq Ref] (actors : List Ref) : List Ref :=
  actors.foldl insertRef []

/-- The checks performed by `same_instances` on the two lists. -/
def sameInstances {Ref : Type} [DecidableEq Ref] (left right : List Ref) : Bool :=
  decide (left.length = right.length) && left.all (fun actor => decide (actor ∈ right))

end TypedReceptionist.Spec
