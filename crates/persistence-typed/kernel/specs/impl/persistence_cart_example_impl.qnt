// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The shopping cart of the `persistence_event_sourced_typed` example with its journal and snapshots.
//
// Pekko: no counterpart.
//
// Actions and what the replay sends to the actor:
// - `addItem`, `removeItem`, `checkOut` -> `AddItem`, `RemoveItem`, `CheckOut` of `CartCommand`
// - `restartCart` -> `Stop`, and a new actor with the same persistence ID
// - `crashCart` -> an event that the journal fails to store, which stops the actor without a reply, and a
//   new actor with the same persistence ID
//
// Left out: a snapshot that fails, a failed read, and commands to a stopped actor. The replay sends `Get`
// after each step to read the cart.
module persistence_cart_example_impl {
  import persistence_cart_example_rules as contract from "../boundary/persistence_cart_example_rules"

  // fraktor-added: a cart that nobody has used.
  pure val EMPTY_CART = { apples: 0, bread: 0, closed: false }

  // fraktor-added: no event after the snapshot.
  pure val NO_CHANGE = { event: contract::NoEvent, quantity: 0 }

  // fraktor-added: two apples more, for walks that need a certain cart.
  pure val TWO_APPLES = { event: contract::AddedApples, quantity: 2 }

  // fraktor-added: the actor, its journal and last snapshot, and the contract state that it has to keep.
  // `sinceSnapshot` counts the events after the snapshot, which are `first` and `second`.
  type State = {
    cart: contract::Cart,
    events: int,
    snapshotAt: int,
    snapshot: contract::Cart,
    sinceSnapshot: int,
    first: contract::Change,
    second: contract::Change,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the actor runs, and nothing is stored.
  pure val initial: State = {
    cart: EMPTY_CART,
    events: 0,
    snapshotAt: 0,
    snapshot: EMPTY_CART,
    sinceSnapshot: 0,
    first: NO_CHANGE,
    second: NO_CHANGE,
    seen: contract::initial,
  }

  // fraktor-added: a sum that stops at the largest quantity.
  pure def plus(a: int, b: int): int =
    if (a + b > contract::MAX_QUANTITY) contract::MAX_QUANTITY else a + b

  // fraktor-added: `Cart::apply`, for commands and for the recovery.
  pure def applied(cart: contract::Cart, change: contract::Change): contract::Cart = {
    apples:
      if (change.event == contract::AddedApples) plus(cart.apples, change.quantity)
      else if (change.event == contract::RemovedApples) 0
      else cart.apples,
    bread:
      if (change.event == contract::AddedBread) plus(cart.bread, change.quantity)
      else if (change.event == contract::RemovedBread) 0
      else cart.bread,
    closed: cart.closed or change.event == contract::CheckedOut,
  }

  // fraktor-added: every third event ends in a snapshot, and the recovery needs no event before it. The
  // event leads to `cart`.
  pure def persisted(s: State, change: contract::Change, cart: contract::Cart): State = {
    val snapshots = s.sinceSnapshot == 2
    {
      cart: cart,
      events: s.events + 1,
      snapshotAt: if (snapshots) s.events + 1 else s.snapshotAt,
      snapshot: if (snapshots) cart else s.snapshot,
      sinceSnapshot: if (snapshots) 0 else s.sinceSnapshot + 1,
      first: if (snapshots) NO_CHANGE else if (s.sinceSnapshot == 0) change else s.first,
      second: if (s.sinceSnapshot == 1) change else NO_CHANGE,
      seen: contract::accepts(s.seen, s.cart, change),
    }
  }

  // fraktor-added: the cart stores a change without a `reason` against it. The closed cart is the first
  // reason, whatever else is wrong.
  pure def decided(s: State, change: contract::Change, wrong: bool, reason: contract::Answer): State =
    if (s.cart.closed) { ...s, seen: contract::refuses(s.seen, s.cart, change, contract::CartClosed) }
    else if (wrong) { ...s, seen: contract::refuses(s.seen, s.cart, change, reason) }
    else persisted(s, change, applied(s.cart, change))

  // fraktor-added: `Cart::add`.
  pure def added(s: State, change: contract::Change): State =
    decided(s, change, change.quantity == 0, contract::ZeroQuantity)

  // fraktor-added: `Cart::remove`.
  pure def removed(s: State, article: contract::Item): State =
    if (article == contract::Apples)
      decided(s, { event: contract::RemovedApples, quantity: 0 }, s.cart.apples == 0, contract::ItemMissing)
    else decided(s, { event: contract::RemovedBread, quantity: 0 }, s.cart.bread == 0, contract::ItemMissing)

  // fraktor-added: what a new actor makes of the snapshot and the events after it.
  pure def recoveredCart(s: State): contract::Cart = {
    val afterFirst = applied(s.snapshot, s.first)
    applied(afterFirst, s.second)
  }

  // fraktor-added: a new actor has recovered `cart`.
  pure def started(s: State, cart: contract::Cart): State =
    { ...s, cart: cart, seen: contract::recovers(s.seen, s.cart, cart) }

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // fraktor-added: a quantity of an item, zero and the largest one included, is added.
  action addItem: bool = {
    nondet article = Set(contract::Apples, contract::Bread).oneOf()
    nondet quantity = Set(0, 2, contract::MAX_QUANTITY).oneOf()
    val event = if (article == contract::Apples) contract::AddedApples else contract::AddedBread
    state' = added(state, { event: event, quantity: quantity })
  }

  // fraktor-added: an item is removed, whether the cart has it or not.
  action removeItem: bool = {
    nondet article = Set(contract::Apples, contract::Bread).oneOf()
    state' = removed(state, article)
  }

  // fraktor-added: `Cart::check_out`, whether the cart has items or not.
  action checkOut: bool = state' = decided(
    state,
    { event: contract::CheckedOut, quantity: 0 },
    state.cart.apples == 0 and state.cart.bread == 0,
    contract::CartEmpty,
  )

  // fraktor-added: the cart stops, and a new actor recovers it.
  action restartCart: bool = state' = started(state, recoveredCart(state))

  // fraktor-added: the journal fails to store two apples, and a new actor recovers the cart without them.
  action crashCart: bool = all {
    not(state.cart.closed),
    state' = started(state, recoveredCart(state)),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { addItem, removeItem, checkOut, restartCart, crashCart }

  // fraktor-added: a fixed command, for walks that need a certain cart.
  action addTwoApples: bool = state' = added(state, TWO_APPLES)

  // fraktor-added: negative control, the cart takes a quantity of zero.
  action mutantAcceptsZero: bool = all {
    state.events == 0,
    state' = persisted(state, { event: contract::AddedApples, quantity: 0 }, state.cart),
  }

  // fraktor-added: next-state relation with `mutantAcceptsZero`.
  action mutantAcceptsZeroStep: bool = any { restartCart, mutantAcceptsZero }

  // fraktor-added: negative control, the cart removes an item that it does not have.
  action mutantRemovesMissing: bool = all {
    state.events == 0,
    state' = persisted(state, { event: contract::RemovedBread, quantity: 0 }, state.cart),
  }

  // fraktor-added: next-state relation with `mutantRemovesMissing`.
  action mutantRemovesMissingStep: bool = any { restartCart, mutantRemovesMissing }

  // fraktor-added: negative control, a cart without items is checked out.
  action mutantChecksOutEmpty: bool = all {
    state.events == 0,
    state' = persisted(state, { event: contract::CheckedOut, quantity: 0 }, { ...state.cart, closed: true }),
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
      seen: contract::accepts(state.seen, state.cart, TWO_APPLES),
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
    state' = persisted(state, TWO_APPLES, state.cart),
  }

  // fraktor-added: next-state relation with `mutantReplacesQuantity`.
  action mutantReplacesQuantityStep: bool = any { addTwoApples, mutantReplacesQuantity }

  // fraktor-added: negative control, a quantity beyond the largest one starts again at zero.
  action mutantWrapsQuantity: bool = all {
    state.events == 1,
    state.cart.apples == contract::MAX_QUANTITY,
    state' = persisted(state, TWO_APPLES, { ...state.cart, apples: 1 }),
  }

  // fraktor-added: next-state relation with `mutantWrapsQuantity`.
  action mutantWrapsQuantityStep: bool = any { addItem, mutantWrapsQuantity }

  // fraktor-added: negative control, the third event ends in no snapshot.
  action mutantSkipsSnapshot: bool = all {
    state.events == 2,
    state' = {
      ...persisted(state, TWO_APPLES, { ...state.cart, apples: 6 }),
      snapshotAt: state.snapshotAt,
      snapshot: state.snapshot,
      sinceSnapshot: 3,
    },
  }

  // fraktor-added: next-state relation with `mutantSkipsSnapshot`.
  action mutantSkipsSnapshotStep: bool = any { addTwoApples, mutantSkipsSnapshot }

  // fraktor-added: negative control, a new actor leaves out the events after the snapshot.
  action mutantForgetsEvents: bool = all {
    state.events == 1,
    state' = started(state, state.snapshot),
  }

  // fraktor-added: next-state relation with `mutantForgetsEvents`.
  action mutantForgetsEventsStep: bool = any { addTwoApples, mutantForgetsEvents }

  // fraktor-added: negative control, the journal keeps an event that it has failed to store.
  action mutantKeepsFailedEvent: bool = all {
    state.events == 0,
    state' = {
      ...started(state, { ...state.cart, apples: 2 }),
      events: 1,
      sinceSnapshot: 1,
      first: TWO_APPLES,
    },
  }

  // fraktor-added: next-state relation with `mutantKeepsFailedEvent`.
  action mutantKeepsFailedEventStep: bool = any { restartCart, mutantKeepsFailedEvent }

  // fraktor-added: the last snapshot is less than three events old, and leads to the cart of the actor.
  val snapshotLeadsToCart: bool = and {
    state.sinceSnapshot >= 0 and state.sinceSnapshot <= 2,
    state.events == state.snapshotAt + state.sinceSnapshot,
    recoveredCart(state) == state.cart,
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.cart),
    snapshotLeadsToCart,
  }

  // fraktor-added: a cart refuses each invalid change with its own reason and stores nothing.
  run refusedChangesStoreNothingTest = init
    .then(state' = added(state, { event: contract::AddedApples, quantity: 0 }))
    .expect(state.seen.answer == contract::ZeroQuantity and state.events == 0 and invariant)
    .then(state' = removed(state, contract::Bread))
    .expect(state.seen.answer == contract::ItemMissing and state.events == 0 and invariant)
    .then(checkOut).expect(state.seen.answer == contract::CartEmpty and state.events == 0 and invariant)
    .then(addTwoApples).then(checkOut)
    .expect(state.seen.answer == contract::Accepted and state.events == 2 and invariant)
    .then(state' = added(state, { event: contract::AddedApples, quantity: 0 }))
    .expect(state.seen.answer == contract::CartClosed and state.events == 2 and invariant)

  // fraktor-added: a new actor recovers the cart from the snapshot and the event after it.
  run snapshotAndLaterEventRecoverTest = init
    .then(addTwoApples).then(crashCart).then(addTwoApples).expect(state.snapshotAt == 0 and invariant)
    .then(addTwoApples).expect(state.snapshotAt == 3 and state.snapshot == state.cart and invariant)
    .then(state' = removed(state, contract::Apples)).then(restartCart)
    .expect(state.cart == EMPTY_CART and state.events == 4 and state.snapshotAt == 3 and invariant)
    .then(addTwoApples).then(addTwoApples).expect(state.snapshotAt == 6 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantAcceptsZero).expect(not(invariant))
    .then(init).then(mutantRemovesMissing).expect(not(invariant))
    .then(init).then(mutantChecksOutEmpty).expect(not(invariant))
    .then(init).then(addTwoApples).then(checkOut).then(mutantAddsToClosed).expect(not(invariant))
    .then(init).then(addTwoApples).then(mutantReplacesQuantity).expect(not(invariant))
    .then(init)
    .then(state' = added(state, { event: contract::AddedApples, quantity: contract::MAX_QUANTITY }))
    .then(mutantWrapsQuantity).expect(not(invariant))
    .then(init).then(addTwoApples).then(addTwoApples).then(mutantSkipsSnapshot).expect(not(invariant))
    .then(init).then(addTwoApples).then(mutantForgetsEvents).expect(not(invariant))
    .then(init).then(mutantKeepsFailedEvent).expect(not(invariant))
}
