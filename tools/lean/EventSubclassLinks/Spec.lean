import HeavyQueueGuard
/-
Declared subclass links of the typed event stream, translated from the Quint
model `crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt`
(#431), which Quint Verify checks and
`crates/fraktor-actor-typed-domain/tests/typed_event_subclass_links_mbt_test.rs`
replays against `SubclassLinks::declare`
(`crates/fraktor-actor-typed-domain/src/eventstream/subclass_links.rs`).

Upstream reference: Pekko v2.0.0 `actor/src/main/scala/org/apache/pekko/event/EventStream.scala:46`
(`isSubclass = y.isAssignableFrom(x)`).

| `typed_event_subclass_links.qnt` | here            |
|----------------------------------|-----------------|
| `Added`                          | `Added`         |
| `added`                          | `added`         |
| `declare`                        | `declare`       |
| `noSelfRoute`                    | `NoSelfRoute`   |
| `directRouted`                   | `DirectRouted`  |
| `transitive`                     | `Transitive`    |
| `witnessed`                      | `Witnessed`     |
| `recipesValid`                   | `RecipesValid`  |
-/

namespace EventSubclassLinks.Spec

variable {α : Type} [DecidableEq α]

/-- A route `(from, to)`: an event of class `from` reaches the subscribers of `to`. -/
abbrev Route (α : Type) := α × α

/-- A route a declaration adds, with its recipe. -/
structure Added (α : Type) where
  src : α
  dst : α
  below : Bool
  above : Bool
  deriving DecidableEq, Repr

/-- `child`, then every class with a route into `child`. -/
def belows (rs : List (Route α)) (child : α) : List (α × Bool) :=
  (child, false) :: (rs.filter (fun r => r.2 == child)).map (fun r => (r.1, true))

/-- `parent`, then every class `parent` has a route to. -/
def aboves (rs : List (Route α)) (parent : α) : List (α × Bool) :=
  (parent, false) :: (rs.filter (fun r => r.1 == parent)).map (fun r => (r.2, true))

/-- The routes `declare child parent` adds to `rs`. -/
def added (rs : List (Route α)) (child parent : α) : List (Added α) :=
  if child = parent then []
  else
    ((belows rs child).flatMap fun b => (aboves rs parent).map fun a => (⟨b.1, a.1, b.2, a.2⟩ : Added α)).filter
      (fun x => x.src != x.dst && !decide ((x.src, x.dst) ∈ rs))

/-- The routes after declaring that `child` is a subclass of `parent`. -/
def declare (rs : List (Route α)) (child parent : α) : List (Route α) :=
  rs ++ (added rs child parent).map (fun x => (x.src, x.dst))

def NoSelfRoute (rs : List (Route α)) : Prop :=
  ∀ r ∈ rs, r.1 ≠ r.2

def DirectRouted (ds rs : List (Route α)) : Prop :=
  ∀ d ∈ ds, d.1 ≠ d.2 → d ∈ rs

def Transitive (rs : List (Route α)) : Prop :=
  ∀ a b c, (a, b) ∈ rs → (b, c) ∈ rs → a ≠ c → (a, c) ∈ rs

def Witnessed (ds rs : List (Route α)) : Prop :=
  ∀ r ∈ rs, ∃ d ∈ ds, d.1 = r.1 ∧ (d.2 = r.2 ∨ (d.2, r.2) ∈ rs)

def RecipesValid (child parent : α) (as : List (Added α)) : Prop :=
  ∀ a ∈ as, (a.below = false ↔ a.src = child) ∧ (a.above = false ↔ a.dst = parent)

def Invariant (ds rs : List (Route α)) : Prop :=
  NoSelfRoute rs ∧ DirectRouted ds rs ∧ Transitive rs ∧ Witnessed ds rs

end EventSubclassLinks.Spec
