/-! The rules of `persistence_cart_example_impl.qnt` and `persistence_stock_example_impl.qnt` in
`crates/persistence-typed/kernel/specs/impl/` and of their contracts in `specs/boundary/`, for every type of
item and shelf and for every quantity. The Quint models have two items and two shelves.

This is a translation by hand. The replay `examples/tests/persistence_examples_mbt_test.rs` compares the
Quint models with `Cart`, `Stock` and the actors of `examples/src/`. -/

namespace PersistenceExamples

/-- `MAX_QUANTITY`: `u32::MAX`. -/
def maxQuantity : Nat := 4294967295

/-- `plus`: `u32::saturating_add`. -/
def plus (a b : Nat) : Nat := if maxQuantity < a + b then maxQuantity else a + b

/-- `Cart`. An item that is not in the map of the example has no quantity. -/
structure Cart (Item : Type) where
  quantity : Item → Option Nat
  closed : Bool

/-- `EMPTY_CART`. -/
def emptyCart {Item : Type} : Cart Item := { quantity := fun _ => none, closed := false }

/-- `Change`: what a command asks for, and the event that stores it. -/
inductive Change (Item : Type) where
  | added (item : Item) (quantity : Nat)
  | removed (item : Item)
  | checkedOut

/-- The answers of the cart. -/
inductive Answer where
  | accepted
  | cartClosed
  | zeroQuantity
  | itemMissing
  | cartEmpty
  deriving DecidableEq

/-- `allows` of the rules: the promise to those who send commands. -/
def Allows {Item : Type} (cart : Cart Item) (change : Change Item) : Prop :=
  cart.closed = false ∧
    match change with
    | .added _ quantity => 0 < quantity
    | .removed item => ∃ quantity, cart.quantity item = some quantity
    | .checkedOut => ∃ item quantity, cart.quantity item = some quantity

open Classical in
/-- The answer of `decided`: `Cart::add`, `Cart::remove` and `Cart::check_out`. -/
noncomputable def decided {Item : Type} (cart : Cart Item) (change : Change Item) : Answer :=
  if cart.closed then .cartClosed
  else
    match change with
    | .added _ quantity => if quantity = 0 then .zeroQuantity else .accepted
    | .removed item => if cart.quantity item = none then .itemMissing else .accepted
    | .checkedOut => if ∀ item, cart.quantity item = none then .cartEmpty else .accepted

/-- `applied`: `Cart::apply`. -/
def applied {Item : Type} [DecidableEq Item] (cart : Cart Item) : Change Item → Cart Item
  | .added item quantity =>
    { cart with
      quantity := fun other =>
        if other = item then some (plus ((cart.quantity item).getD 0) quantity)
        else cart.quantity other }
  | .removed item =>
    { cart with quantity := fun other => if other = item then none else cart.quantity other }
  | .checkedOut => { cart with closed := true }

/-- The cart, its journal, and its last snapshot with the events after it. -/
structure Persisted (Item : Type) where
  cart : Cart Item
  journal : List (Change Item)
  snapshotAt : Nat
  snapshot : Cart Item
  later : List (Change Item)

/-- `initial`. -/
def initial {Item : Type} : Persisted Item :=
  { cart := emptyCart, journal := [], snapshotAt := 0, snapshot := emptyCart, later := [] }

/-- `persisted`: every third event ends in a snapshot. -/
def persisted {Item : Type} [DecidableEq Item] (s : Persisted Item) (change : Change Item) :
    Persisted Item :=
  let cart := applied s.cart change
  let journal := s.journal ++ [change]
  if journal.length % 3 = 0 then
    { cart, journal, snapshotAt := journal.length, snapshot := cart, later := [] }
  else { s with cart, journal, later := s.later ++ [change] }

/-- `decided` of the model as a step: the cart stores an accepted change alone. -/
noncomputable def requested {Item : Type} [DecidableEq Item] (s : Persisted Item)
    (change : Change Item) : Persisted Item :=
  if decided s.cart change = .accepted then persisted s change else s

/-- `recoveredCart`: what a new actor makes of the snapshot and the events after it. -/
def recoveredCart {Item : Type} [DecidableEq Item] (s : Persisted Item) : Cart Item :=
  s.later.foldl applied s.snapshot

/-- The cart steps of the model. A failed write also ends in a new actor. -/
inductive CartStep (Item : Type) where
  | request (change : Change Item)
  | restart

noncomputable def cartStep {Item : Type} [DecidableEq Item] (s : Persisted Item) :
    CartStep Item → Persisted Item
  | .request change => requested s change
  | .restart => { s with cart := recoveredCart s }

/-- What the example keeps in its map: no item without a quantity, and only `u32` values. -/
def Fits {Item : Type} (cart : Cart Item) : Prop :=
  ∀ item quantity, cart.quantity item = some quantity → 0 < quantity ∧ quantity ≤ maxQuantity

/-- `Stock`. The example names no shelf with an empty text. -/
structure Stock (Shelf : Type) where
  shelf : Option Shelf
  quantity : Nat

/-- The state in `initial` and after `deleteStock`: `Stock::default`. -/
def noStock {Shelf : Type} : Stock Shelf := { shelf := none, quantity := 0 }

/-- A state and its revision. -/
structure Entry (Shelf : Type) where
  stock : Stock Shelf
  revision : Nat

/-- The actor and the store. Only a confirmed write reaches both. -/
structure Durable (Shelf : Type) where
  actor : Entry Shelf
  store : Entry Shelf

/-- The commands of the stock entry that write. -/
inductive Write (Shelf : Type) where
  | put (shelf : Shelf) (quantity : Nat)
  | receive (quantity : Nat)
  | delete

/-- The state that a command stores: `Put`, `Stock::receive` and `Effect::delete`. -/
def Write.next {Shelf : Type} (stock : Stock Shelf) : Write Shelf → Stock Shelf
  | .put shelf quantity => { shelf := some shelf, quantity }
  | .receive quantity => { stock with quantity := plus stock.quantity quantity }
  | .delete => noStock

/-- The stock steps of the model. -/
inductive StockStep (Shelf : Type) where
  | write (command : Write Shelf)
  | failedWrite (command : Write Shelf)
  | restart

/-- A new actor starts with what the store has, after a failed write as well. -/
def stockStep {Shelf : Type} (s : Durable Shelf) : StockStep Shelf → Durable Shelf
  | .write command =>
    let entry := { stock := command.next s.actor.stock, revision := s.actor.revision + 1 }
    { actor := entry, store := entry }
  | .failedWrite _ | .restart => { s with actor := s.store }

/-- Nothing is stored. -/
def noEntry {Shelf : Type} : Durable Shelf :=
  { actor := { stock := noStock, revision := 0 }, store := { stock := noStock, revision := 0 } }

/-- The writes that the store has confirmed. -/
def confirmed {Shelf : Type} : List (StockStep Shelf) → List (Write Shelf)
  | [] => []
  | .write command :: rest => command :: confirmed rest
  | .failedWrite _ :: rest | .restart :: rest => confirmed rest

end PersistenceExamples
