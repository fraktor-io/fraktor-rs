import PersistenceExamples.Spec

/-! Sources: `persistence_cart_example_impl.qnt` and `persistence_stock_example_impl.qnt` in
`crates/persistence-typed/kernel/specs/impl/`, and their contracts `persistence_cart_example_rules.qnt`
and `persistence_stock_example_rules.qnt` in `crates/persistence-typed/kernel/specs/boundary/`.

* `accepted_iff_allowed`, `closed_cart_refuses`: `decided` against `allows`, for `accepts` and `refuses`.
* `refused_change_stores_nothing`, `accepted_change_stores_one_event`: `decided`
  and `persisted`.
* `sum_stays_in_range`, `accepted_change_fits`: `contractHolds`, `addItem` and `removeItem`.
* `every_walk_recovers_its_cart`: `snapshotLeadsToCart`, `restartCart` and `crashCart`.
* `closed_cart_never_changes`: `accepts` after `checkOut`.
* `every_walk_recovers_its_stock`: `recovers`, `restartStock` and `crashStock`.
* `each_write_takes_one_revision`, `deletion_keeps_counting`, `delivery_keeps_the_shelf`: `puts`,
  `deleteStock` and `receives`.

Each walk theorem starts from an arbitrary list of steps and goes by induction on it. -/

namespace PersistenceExamples

variable {Item Shelf : Type}

/-- The cart accepts exactly the changes that the rules allow. -/
theorem accepted_iff_allowed (cart : Cart Item) (change : Change Item) :
    decided cart change = .accepted ↔ Allows cart change := by
  cases closed : cart.closed with
  | true => simp [decided, Allows, closed]
  | false =>
    cases change with
    | added item quantity => simp [decided, Allows, closed, Nat.pos_iff_ne_zero]
    | removed item => simp [decided, Allows, closed, Option.ne_none_iff_exists']
    | checkedOut => simp [decided, Allows, closed, Option.ne_none_iff_exists']

/-- A closed cart gives its own reason, also for a change that is invalid in another way. -/
theorem closed_cart_refuses (cart : Cart Item) (closed : cart.closed = true) (change : Change Item) :
    decided cart change = .cartClosed := by
  simp [decided, closed]

theorem sum_stays_in_range (a b : Nat) :
    plus a b ≤ maxQuantity ∧ plus a b ≤ a + b ∧ (a + b ≤ maxQuantity → plus a b = a + b) := by
  unfold plus
  split
  · next over => exact ⟨Nat.le_refl _, Nat.le_of_lt over, fun h => absurd over (Nat.not_lt.mpr h)⟩
  · next fits => exact ⟨Nat.not_lt.mp fits, Nat.le_refl _, fun _ => rfl⟩

theorem sum_is_positive (a b : Nat) (positive : 0 < b) : 0 < plus a b := by
  unfold plus
  split
  · decide
  · exact Nat.add_pos_right a positive

variable [DecidableEq Item]

theorem refused_change_stores_nothing (s : Persisted Item) (change : Change Item)
    (refused : ¬ Allows s.cart change) : requested s change = s := by
  have : decided s.cart change ≠ .accepted := fun h => refused ((accepted_iff_allowed _ _).mp h)
  simp [requested, this]

theorem accepted_change_stores_one_event (s : Persisted Item) (change : Change Item)
    (allowed : Allows s.cart change) :
    (requested s change).journal = s.journal ++ [change] ∧
      (requested s change).cart = applied s.cart change := by
  have : decided s.cart change = .accepted := (accepted_iff_allowed _ _).mpr allowed
  simp only [requested, this, ite_true, persisted]
  split <;> exact ⟨rfl, rfl⟩

/-- An accepted change leaves no item with the quantity zero, so the model may write a missing item as
zero, and no quantity beyond `u32::MAX`. -/
theorem accepted_change_fits (cart : Cart Item) (change : Change Item) (fits : Fits cart)
    (allowed : Allows cart change) : Fits (applied cart change) := by
  intro other quantity found
  cases change with
  | added item more =>
    by_cases same : other = item
    · simp only [applied, same, ite_true, Option.some.injEq] at found
      subst found
      exact ⟨sum_is_positive _ _ allowed.2, (sum_stays_in_range _ _).1⟩
    · simp only [applied, same, ite_false] at found
      exact fits other quantity found
  | removed item =>
    by_cases same : other = item
    · simp [applied, same] at found
    · simp only [applied, same, ite_false] at found
      exact fits other quantity found
  | checkedOut => exact fits other quantity found

/-- What holds between the steps of the cart. -/
structure Consistent (s : Persisted Item) : Prop where
  recovers : recoveredCart s = s.cart
  replays : s.journal.foldl applied emptyCart = s.cart
  counts : s.snapshotAt + s.later.length = s.journal.length
  cadence : s.snapshotAt % 3 = 0
  recent : s.later.length < 3
  fits : Fits s.cart

theorem persisted_is_consistent (s : Persisted Item) (change : Change Item) (before : Consistent s)
    (allowed : Allows s.cart change) : Consistent (persisted s change) := by
  have fits := accepted_change_fits s.cart change before.fits allowed
  have replays : (s.journal ++ [change]).foldl applied emptyCart = applied s.cart change := by
    simp [List.foldl_append, before.replays]
  unfold persisted
  by_cases due : (s.journal ++ [change]).length % 3 = 0
  · simp only [due, ite_true]
    exact ⟨rfl, replays, rfl, due, Nat.zero_lt_succ 2, fits⟩
  · simp only [due, ite_false]
    refine ⟨?_, replays, ?_, before.cadence, ?_, fits⟩
    · have recovers := before.recovers
      unfold recoveredCart at recovers ⊢
      simp [List.foldl_append, recovers]
    · simp [← before.counts, Nat.add_assoc]
    · have small : s.later.length + 1 ≤ 3 := before.recent
      have notThree : s.later.length + 1 ≠ 3 := by
        intro three
        apply due
        rw [List.length_append, List.length_singleton, ← before.counts, Nat.add_assoc, three,
          Nat.add_mod_right, before.cadence]
      simpa using Nat.lt_of_le_of_ne small notThree

theorem step_is_consistent (s : Persisted Item) (step : CartStep Item) (before : Consistent s) :
    Consistent (cartStep s step) := by
  cases step with
  | request change =>
    by_cases allowed : Allows s.cart change
    · have : decided s.cart change = .accepted := (accepted_iff_allowed _ _).mpr allowed
      simpa [cartStep, requested, this] using persisted_is_consistent s change before allowed
    · simpa [cartStep, refused_change_stores_nothing s change allowed] using before
  | restart =>
    have same : cartStep s .restart = s := by simp [cartStep, before.recovers]
    exact same ▸ before

/-- After any commands and restarts, the last snapshot is less than three events old, and a new actor
recovers the cart from it. -/
theorem every_walk_recovers_its_cart (steps : List (CartStep Item)) :
    Consistent (steps.foldl cartStep initial) := by
  have start : Consistent (initial : Persisted Item) :=
    ⟨rfl, rfl, rfl, rfl, Nat.zero_lt_succ 2, by intro _ _ found; simp [initial, emptyCart] at found⟩
  suffices walk : ∀ s : Persisted Item, Consistent s → Consistent (steps.foldl cartStep s) from
    walk initial start
  induction steps with
  | nil => exact fun _ h => h
  | cons step rest ih => exact fun s h => ih _ (step_is_consistent s step h)

/-- Once closed, a cart keeps its items and its journal, whatever it is asked and however often it
starts again. -/
theorem closed_cart_never_changes (s : Persisted Item) (before : Consistent s)
    (closed : s.cart.closed = true) (steps : List (CartStep Item)) : steps.foldl cartStep s = s := by
  induction steps with
  | nil => rfl
  | cons step rest ih =>
    have same : cartStep s step = s := by
      cases step with
      | request change => exact refused_change_stores_nothing s change (by simp [Allows, closed])
      | restart => simp [cartStep, before.recovers]
    simpa [same] using ih

/-- After any writes, failed writes and restarts, the actor has what the store has: the confirmed writes
in order, each of which has taken one revision. -/
theorem every_walk_recovers_its_stock (steps : List (StockStep Shelf)) :
    (steps.foldl stockStep noEntry).actor = (steps.foldl stockStep noEntry).store ∧
      (steps.foldl stockStep noEntry).store =
        { stock := (confirmed steps).foldl Write.next noStock, revision := (confirmed steps).length } := by
  suffices walk : ∀ (s : Durable Shelf) (done : List (Write Shelf)), s.actor = s.store →
      s.store = { stock := done.foldl Write.next noStock, revision := done.length } →
      (steps.foldl stockStep s).actor = (steps.foldl stockStep s).store ∧
        (steps.foldl stockStep s).store =
          { stock := (done ++ confirmed steps).foldl Write.next noStock,
            revision := (done ++ confirmed steps).length } from by
    simpa using walk noEntry [] rfl rfl
  induction steps with
  | nil => intro s done same stored; simpa [confirmed] using ⟨same, stored⟩
  | cons step rest ih =>
    intro s done same stored
    cases step with
    | write command =>
      have next := ih (stockStep s (.write command)) (done ++ [command]) rfl
        (by simp [stockStep, same, stored, List.foldl_append])
      simpa [confirmed] using next
    | failedWrite command => exact ih (stockStep s (.failedWrite command)) done rfl stored
    | restart => exact ih (stockStep s .restart) done rfl stored

theorem each_write_takes_one_revision (s : Durable Shelf) (command : Write Shelf) :
    (stockStep s (.write command)).store.revision = s.actor.revision + 1 := rfl

/-- A deletion leaves no stock, and a restart after it goes on from its revision. -/
theorem deletion_keeps_counting (s : Durable Shelf) :
    (stockStep (stockStep s (.write .delete)) .restart).actor =
      { stock := noStock, revision := s.actor.revision + 1 } := rfl

/-- A delivery never moves the stock, and never takes articles away or beyond `u32::MAX`. -/
theorem delivery_keeps_the_shelf (stock : Stock Shelf) (quantity : Nat)
    (fits : stock.quantity ≤ maxQuantity) :
    ((Write.receive quantity).next stock).shelf = stock.shelf ∧
      stock.quantity ≤ ((Write.receive quantity).next stock).quantity ∧
      ((Write.receive quantity).next stock).quantity ≤ maxQuantity := by
  refine ⟨rfl, ?_, (sum_stays_in_range _ _).1⟩
  show stock.quantity ≤ plus stock.quantity quantity
  unfold plus
  split
  · exact fits
  · exact Nat.le_add_right _ _

end PersistenceExamples
