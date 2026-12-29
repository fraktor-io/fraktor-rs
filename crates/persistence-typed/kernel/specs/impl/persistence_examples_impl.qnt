// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The shopping cart of the `persistence_event_sourced_typed` example with its journal and snapshots, and
// the stock entry of the `persistence_durable_state_typed` example with its store.
//
// Pekko: no counterpart.
//
// Actions and what the replay sends to the actors:
// - `addItem`, `removeItem`, `checkOut` -> `AddItem`, `RemoveItem`, `CheckOut` of `CartCommand`
// - `putStock`, `receiveStock`, `deleteStock` -> `Put`, `Receive`, `Delete` of `StockCommand`
// - `restartCart`, `restartStock` -> `Stop`, and a new actor with the same persistence ID
// - `crashCart`, `crashStock` -> a write that the journal or the store fails, which stops the actor without
//   a reply, and a new actor with the same persistence ID
//
// Left out: a snapshot that fails, a failed read, and commands to a stopped actor. The replay sends `Get`
// after each step to read the state.
module persistence_examples_impl {
  import persistence_examples_rules as contract from "../boundary/persistence_examples_rules"

  // fraktor-added: number of events between two snapshots, `SNAPSHOT_EVERY` of the example.
  pure val SNAPSHOT_EVERY = 3

  // fraktor-added: a cart and the number of events that have led to it.
  type Snapshot = { at: int, cart: contract::Cart }

  // fraktor-added: the actors, what is stored for them, and the contract state that they have to keep.
  // `first` and `second` are the events after the snapshot. The store has the stock of the actor.
  type State = {
    cart: contract::Cart,
    events: int,
    snapshot: Snapshot,
    first: contract::Change,
    second: contract::Change,
    stock: contract::Stock,
    revision: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: both actors run, and nothing is stored.
  pure val initial: State = {
    cart: contract::EMPTY_CART,
    events: 0,
    snapshot: { at: 0, cart: contract::EMPTY_CART },
    first: contract::NoChange,
    second: contract::NoChange,
    stock: contract::NO_STOCK,
    revision: 0,
    seen: contract::initial,
  }

  // fraktor-added: the cart with another quantity of `article`.
  pure def withQuantity(cart: contract::Cart, article: contract::Item, quantity: int): contract::Cart =
    match article {
      | Apples => { ...cart, apples: quantity }
      | Bread => { ...cart, bread: quantity }
    }

  // fraktor-added: `Cart::apply`, for commands and for the recovery.
  pure def applied(cart: contract::Cart, change: contract::Change): contract::Cart =
    match change {
      | NoChange => cart
      | Added(added) =>
        withQuantity(cart, added.article, contract::plus(contract::quantityOf(cart, added.article), added.quantity))
      | Removed(article) => withQuantity(cart, article, 0)
      | CheckedOut => { ...cart, closed: true }
    }

  // fraktor-added: `Cart::add`, `Cart::remove` and `Cart::check_out`. The closed cart is the first reason.
  pure def decided(cart: contract::Cart, change: contract::Change): contract::Answer =
    if (cart.closed) contract::CartClosed
    else match change {
      | NoChange => contract::Accepted
      | Added(added) => if (added.quantity == 0) contract::ZeroQuantity else contract::Accepted
      | Removed(article) =>
        if (contract::quantityOf(cart, article) == 0) contract::ItemMissing else contract::Accepted
      | CheckedOut =>
        if (cart.apples == 0 and cart.bread == 0) contract::CartEmpty else contract::Accepted
    }

  // fraktor-added: the journal has one event more, which leads to `cart`. Every third event ends in a
  // snapshot, and the recovery needs no event before it.
  pure def persisted(s: State, change: contract::Change, cart: contract::Cart): State = {
    val events = s.events + 1
    val snapshots = events % SNAPSHOT_EVERY == 0
    {
      ...s,
      cart: cart,
      events: events,
      snapshot: if (snapshots) { at: events, cart: cart } else s.snapshot,
      first: if (snapshots) contract::NoChange else if (s.first == contract::NoChange) change else s.first,
      second: if (snapshots or s.first == contract::NoChange) contract::NoChange else change,
      seen: contract::accepts(s.seen, change, cart),
    }
  }

  // fraktor-added: the cart stores a change that it accepts, and nothing otherwise.
  pure def requested(s: State, change: contract::Change): State = {
    val answer = decided(s.cart, change)
    if (answer == contract::Accepted) persisted(s, change, applied(s.cart, change))
    else { ...s, seen: contract::refuses(s.seen, change, answer) }
  }

  // fraktor-added: what a new actor makes of the snapshot and the events after it.
  pure def recoveredCart(s: State): contract::Cart = applied(applied(s.snapshot.cart, s.first), s.second)

  // fraktor-added: a new cart actor has recovered `cart`.
  pure def cartStarted(s: State, cart: contract::Cart): State =
    { ...s, cart: cart, seen: contract::recoversCart(s.seen, cart) }

  // fraktor-added: the store has `stock` under the next revision.
  pure def stored(s: State, stock: contract::Stock): State = {
    ...s,
    stock: stock,
    revision: s.revision + 1,
    seen: contract::stores(s.seen, stock, stock, s.revision + 1),
  }

  // fraktor-added: the store has the quantity after a delivery under the next revision.
  pure def received(s: State, quantity: int, total: int): State = {
    val stock = { ...s.stock, quantity: total }
    {
      ...s,
      stock: stock,
      revision: s.revision + 1,
      seen: contract::receives(s.seen, quantity, stock, s.revision + 1),
    }
  }

  // fraktor-added: a new stock actor has recovered `stock` at `revision`.
  pure def stockStarted(s: State, stock: contract::Stock, revision: int): State =
    { ...s, stock: stock, revision: revision, seen: contract::recoversStock(s.seen, stock, revision) }

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // fraktor-added: a quantity of an item, zero and the largest one included, is added.
  action addItem: bool = {
    nondet article = Set(contract::Apples, contract::Bread).oneOf()
    nondet quantity = Set(0, 2, contract::MAX_QUANTITY).oneOf()
    state' = requested(state, contract::Added({ article: article, quantity: quantity }))
  }

  // fraktor-added: an item is removed, whether the cart has it or not.
  action removeItem: bool = {
    nondet article = Set(contract::Apples, contract::Bread).oneOf()
    state' = requested(state, contract::Removed(article))
  }

  // fraktor-added: the cart is closed, whether it has items or not.
  action checkOut: bool = state' = requested(state, contract::CheckedOut)

  // fraktor-added: the cart stops, and a new actor recovers it.
  action restartCart: bool = state' = cartStarted(state, recoveredCart(state))

  // fraktor-added: the journal fails to store two apples, and a new actor recovers the cart without them.
  action crashCart: bool = all {
    not(state.cart.closed),
    state' = cartStarted(state, recoveredCart(state)),
  }

  // fraktor-added: a shelf and a quantity take the place of the state.
  action putStock: bool = {
    nondet shelf = Set(contract::ShelfA, contract::ShelfB).oneOf()
    nondet quantity = Set(0, 2, contract::MAX_QUANTITY).oneOf()
    state' = stored(state, { shelf: shelf, quantity: quantity })
  }

  // fraktor-added: articles arrive.
  action receiveStock: bool = {
    nondet quantity = Set(0, 2, contract::MAX_QUANTITY).oneOf()
    state' = received(state, quantity, contract::plus(state.stock.quantity, quantity))
  }

  // fraktor-added: the state goes, and the revision goes on counting.
  action deleteStock: bool = state' = stored(state, contract::NO_STOCK)

  // fraktor-added: the entry stops, and a new actor recovers it.
  action restartStock: bool = state' = stockStarted(state, state.stock, state.revision)

  // fraktor-added: the store fails to put two articles on shelf B, and a new actor recovers the old state.
  action crashStock: bool = state' = stockStarted(state, state.stock, state.revision)

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    addItem,
    removeItem,
    checkOut,
    restartCart,
    crashCart,
    putStock,
    receiveStock,
    deleteStock,
    restartStock,
    crashStock,
  }

  // fraktor-added: a fixed command, for walks that need a certain cart.
  action addTwoApples: bool = state' = requested(state, contract::Added({ article: contract::Apples, quantity: 2 }))

  // fraktor-added: a fixed command, for walks that need a certain stock.
  action putTwoOnShelfA: bool = state' = stored(state, { shelf: contract::ShelfA, quantity: 2 })

  // fraktor-added: negative control, the cart takes a quantity of zero.
  action mutantAcceptsZero: bool = all {
    state.events == 0,
    state' = persisted(state, contract::Added({ article: contract::Apples, quantity: 0 }), state.cart),
  }

  // fraktor-added: next-state relation with `mutantAcceptsZero`.
  action mutantAcceptsZeroStep: bool = any { restartCart, mutantAcceptsZero }

  // fraktor-added: negative control, the cart removes an item that it does not have.
  action mutantRemovesMissing: bool = all {
    state.events == 0,
    state' = persisted(state, contract::Removed(contract::Bread), state.cart),
  }

  // fraktor-added: next-state relation with `mutantRemovesMissing`.
  action mutantRemovesMissingStep: bool = any { restartCart, mutantRemovesMissing }

  // fraktor-added: negative control, a cart without items is checked out.
  action mutantChecksOutEmpty: bool = all {
    state.events == 0,
    state' = persisted(state, contract::CheckedOut, { ...state.cart, closed: true }),
  }

  // fraktor-added: next-state relation with `mutantChecksOutEmpty`.
  action mutantChecksOutEmptyStep: bool = any { restartCart, mutantChecksOutEmpty }

  // fraktor-added: negative control, a closed cart takes two apples more.
  action mutantAddsToClosed: bool = all {
    state.cart.closed,
    state.events == 2,
    state' = {
      ...state,
      cart: { ...state.cart, apples: 4 },
      seen: contract::accepts(
        state.seen,
        contract::Added({ article: contract::Apples, quantity: 2 }),
        { ...state.cart, apples: 4 },
      ),
    },
  }

  // fraktor-added: next-state relation with `mutantAddsToClosed`.
  action mutantAddsToClosedStep: bool = any {
    all { state.events == 0, addTwoApples },
    checkOut,
    mutantAddsToClosed,
  }

  // fraktor-added: negative control, an added quantity takes the place of the one in the cart.
  action mutantReplacesQuantity: bool = all {
    state.events == 1,
    state' = persisted(state, contract::Added({ article: contract::Apples, quantity: 2 }), state.cart),
  }

  // fraktor-added: next-state relation with `mutantReplacesQuantity`.
  action mutantReplacesQuantityStep: bool = any { addTwoApples, mutantReplacesQuantity }

  // fraktor-added: negative control, a quantity beyond the largest one starts again at zero.
  action mutantWrapsQuantity: bool = all {
    state.events == 1,
    state.cart.apples == contract::MAX_QUANTITY,
    state' = persisted(
      state,
      contract::Added({ article: contract::Apples, quantity: 2 }),
      { ...state.cart, apples: 1 },
    ),
  }

  // fraktor-added: next-state relation with `mutantWrapsQuantity`.
  action mutantWrapsQuantityStep: bool = any { addItem, mutantWrapsQuantity }

  // fraktor-added: negative control, the third event ends in no snapshot.
  action mutantSkipsSnapshot: bool = all {
    state.events == 2,
    state' = {
      ...persisted(
        state,
        contract::Added({ article: contract::Apples, quantity: 2 }),
        { ...state.cart, apples: 6 },
      ),
      snapshot: state.snapshot,
    },
  }

  // fraktor-added: next-state relation with `mutantSkipsSnapshot`.
  action mutantSkipsSnapshotStep: bool = any { addTwoApples, mutantSkipsSnapshot }

  // fraktor-added: negative control, a new cart actor leaves out the events after the snapshot.
  action mutantForgetsEvents: bool = all {
    state.events == 1,
    state' = cartStarted(state, state.snapshot.cart),
  }

  // fraktor-added: next-state relation with `mutantForgetsEvents`.
  action mutantForgetsEventsStep: bool = any { addTwoApples, mutantForgetsEvents }

  // fraktor-added: negative control, the journal keeps an event that it has failed to store.
  action mutantKeepsFailedEvent: bool = all {
    state.events == 0,
    state' = {
      ...cartStarted(state, { ...state.cart, apples: 2 }),
      events: 1,
      first: contract::Added({ article: contract::Apples, quantity: 2 }),
    },
  }

  // fraktor-added: next-state relation with `mutantKeepsFailedEvent`.
  action mutantKeepsFailedEventStep: bool = any { restartCart, mutantKeepsFailedEvent }

  // fraktor-added: negative control, a delivery takes the place of the quantity on the shelf.
  action mutantReceiveReplaces: bool = all { state.revision == 1, state' = received(state, 2, 2) }

  // fraktor-added: next-state relation with `mutantReceiveReplaces`.
  action mutantReceiveReplacesStep: bool = any { putTwoOnShelfA, mutantReceiveReplaces }

  // fraktor-added: negative control, a deletion that takes no revision.
  action mutantDeleteKeepsRevision: bool = all {
    state.revision == 1,
    state' = {
      ...state,
      stock: contract::NO_STOCK,
      seen: contract::stores(state.seen, contract::NO_STOCK, contract::NO_STOCK, state.revision),
    },
  }

  // fraktor-added: next-state relation with `mutantDeleteKeepsRevision`.
  action mutantDeleteKeepsRevisionStep: bool = any { putTwoOnShelfA, mutantDeleteKeepsRevision }

  // fraktor-added: negative control, a deletion that leaves the state in place.
  action mutantDeleteKeepsStock: bool = all {
    state.revision == 1,
    state' = {
      ...state,
      revision: state.revision + 1,
      seen: contract::stores(state.seen, contract::NO_STOCK, state.stock, state.revision + 1),
    },
  }

  // fraktor-added: next-state relation with `mutantDeleteKeepsStock`.
  action mutantDeleteKeepsStockStep: bool = any { putTwoOnShelfA, mutantDeleteKeepsStock }

  // fraktor-added: negative control, a new stock actor counts its revisions from zero again.
  action mutantRestartsRevision: bool = all {
    state.revision == 1,
    state' = stockStarted(state, state.stock, 0),
  }

  // fraktor-added: next-state relation with `mutantRestartsRevision`.
  action mutantRestartsRevisionStep: bool = any { putTwoOnShelfA, mutantRestartsRevision }

  // fraktor-added: negative control, the store keeps a state that it has failed to store.
  action mutantKeepsFailedStock: bool = all {
    state.revision == 1,
    state' = stockStarted(state, { shelf: contract::ShelfB, quantity: 2 }, 2),
  }

  // fraktor-added: next-state relation with `mutantKeepsFailedStock`.
  action mutantKeepsFailedStockStep: bool = any { putTwoOnShelfA, mutantKeepsFailedStock }

  // fraktor-added: the last snapshot is less than three events old, and leads to the cart of the actor.
  val snapshotLeadsToCart: bool = and {
    state.snapshot.at % SNAPSHOT_EVERY == 0,
    state.snapshot.at <= state.events,
    state.events - state.snapshot.at < SNAPSHOT_EVERY,
    recoveredCart(state) == state.cart,
  }

  // fraktor-added: every quantity is a `u32`.
  val quantitiesFit: bool = and {
    state.cart.apples >= 0 and state.cart.apples <= contract::MAX_QUANTITY,
    state.cart.bread >= 0 and state.cart.bread <= contract::MAX_QUANTITY,
    state.stock.quantity >= 0 and state.stock.quantity <= contract::MAX_QUANTITY,
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.cart, state.stock, state.revision),
    snapshotLeadsToCart,
    quantitiesFit,
  }

  // fraktor-added: a cart refuses each invalid change with its own reason and stores nothing.
  run refusedChangesStoreNothingTest = init
    .then(state' = requested(state, contract::Added({ article: contract::Apples, quantity: 0 })))
    .expect(state.seen.answer == contract::ZeroQuantity and state.events == 0 and invariant)
    .then(state' = requested(state, contract::Removed(contract::Bread)))
    .expect(state.seen.answer == contract::ItemMissing and state.events == 0 and invariant)
    .then(checkOut).expect(state.seen.answer == contract::CartEmpty and state.events == 0 and invariant)
    .then(addTwoApples).then(checkOut)
    .expect(state.seen.answer == contract::Accepted and state.events == 2 and invariant)
    .then(state' = requested(state, contract::Added({ article: contract::Apples, quantity: 0 })))
    .expect(state.seen.answer == contract::CartClosed and state.events == 2 and invariant)

  // fraktor-added: a new actor recovers the cart from the snapshot and the event after it.
  run snapshotAndLaterEventRecoverTest = init
    .then(addTwoApples).then(crashCart).then(addTwoApples).expect(state.snapshot.at == 0 and invariant)
    .then(addTwoApples).expect(state.snapshot == { at: 3, cart: state.cart } and invariant)
    .then(state' = requested(state, contract::Removed(contract::Apples)))
    .then(restartCart)
    .expect(state.cart == contract::EMPTY_CART and state.events == 4 and state.snapshot.at == 3 and invariant)

  // fraktor-added: a deletion takes a revision, which survives a new actor.
  run deletionTakesARevisionTest = init
    .then(putTwoOnShelfA)
    .then(state' = received(state, contract::MAX_QUANTITY, contract::MAX_QUANTITY))
    .expect(state.stock == { shelf: contract::ShelfA, quantity: contract::MAX_QUANTITY } and invariant)
    .then(crashStock).then(deleteStock).then(restartStock)
    .expect(state.stock == contract::NO_STOCK and state.revision == 3 and invariant)

  // fraktor-added: each negative control of the cart breaks the invariant.
  run cartMutantsBreakTheInvariantTest = init
    .then(mutantAcceptsZero).expect(not(invariant))
    .then(init).then(mutantRemovesMissing).expect(not(invariant))
    .then(init).then(mutantChecksOutEmpty).expect(not(invariant))
    .then(init).then(addTwoApples).then(checkOut).then(mutantAddsToClosed).expect(not(invariant))
    .then(init).then(addTwoApples).then(mutantReplacesQuantity).expect(not(invariant))
    .then(init)
    .then(state' = requested(
      state,
      contract::Added({ article: contract::Apples, quantity: contract::MAX_QUANTITY }),
    ))
    .then(mutantWrapsQuantity).expect(not(invariant))
    .then(init).then(addTwoApples).then(addTwoApples).then(mutantSkipsSnapshot).expect(not(invariant))
    .then(init).then(addTwoApples).then(mutantForgetsEvents).expect(not(invariant))
    .then(init).then(mutantKeepsFailedEvent).expect(not(invariant))

  // fraktor-added: each negative control of the stock entry breaks the invariant.
  run stockMutantsBreakTheInvariantTest = init
    .then(putTwoOnShelfA).then(mutantReceiveReplaces).expect(not(invariant))
    .then(init).then(putTwoOnShelfA).then(mutantDeleteKeepsRevision).expect(not(invariant))
    .then(init).then(putTwoOnShelfA).then(mutantDeleteKeepsStock).expect(not(invariant))
    .then(init).then(putTwoOnShelfA).then(mutantRestartsRevision).expect(not(invariant))
    .then(init).then(putTwoOnShelfA).then(mutantKeepsFailedStock).expect(not(invariant))
}
