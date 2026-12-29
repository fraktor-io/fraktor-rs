// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The stock entry of the `persistence_durable_state_typed` example with its store.
//
// Pekko: no counterpart.
//
// Actions and what the replay sends to the actor:
// - `putStock`, `receiveStock`, `deleteStock` -> `Put`, `Receive`, `Delete` of `StockCommand`
// - `restartStock` -> `Stop`, and a new actor with the same persistence ID
// - `crashStock` -> a state that the store fails to keep, which stops the actor without a reply, and a new
//   actor with the same persistence ID
//
// Left out: a failed read, and commands to a stopped actor. The replay sends `Get` after each step to read
// the state, and compares its revision with the one in the store.
module persistence_stock_example_impl {
  import persistence_stock_example_rules as contract from "../boundary/persistence_stock_example_rules"

  // fraktor-added: the state of the actor, which the store has as well, and the contract state that it has
  // to keep.
  type State = { stock: contract::Stock, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the actor runs, and nothing is stored.
  pure val initial: State =
    { stock: { shelf: contract::NoShelf, quantity: 0, revision: 0 }, seen: contract::initial }

  // fraktor-added: `Put`.
  pure def stored(s: State, shelf: contract::Shelf, quantity: int): State = {
    val stock = { shelf: shelf, quantity: quantity, revision: s.stock.revision + 1 }
    { stock: stock, seen: contract::puts(s.seen, s.stock, shelf, quantity, stock) }
  }

  // fraktor-added: `Stock::receive`, after which the shelf has `total` articles.
  pure def received(s: State, quantity: int, total: int): State = {
    val stock = { shelf: s.stock.shelf, quantity: total, revision: s.stock.revision + 1 }
    { stock: stock, seen: contract::receives(s.seen, s.stock, quantity, stock) }
  }

  // fraktor-added: a deletion leaves `stock`.
  pure def deleted(s: State, stock: contract::Stock): State =
    { stock: stock, seen: contract::deletes(s.seen, s.stock, stock) }

  // fraktor-added: a new actor has recovered `stock`.
  pure def started(s: State, stock: contract::Stock): State =
    { stock: stock, seen: contract::recovers(s.seen, s.stock, stock) }

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // fraktor-added: a shelf and a quantity take the place of the state.
  action putStock: bool = {
    nondet shelf = Set(contract::ShelfA, contract::ShelfB).oneOf()
    nondet quantity = Set(0, 2, contract::MAX_QUANTITY).oneOf()
    state' = stored(state, shelf, quantity)
  }

  // fraktor-added: articles arrive.
  action receiveStock: bool = {
    nondet quantity = Set(0, 2, contract::MAX_QUANTITY).oneOf()
    state' = received(state, quantity, contract::plus(state.stock.quantity, quantity))
  }

  // fraktor-added: the state goes.
  action deleteStock: bool =
    state' = deleted(state, { shelf: contract::NoShelf, quantity: 0, revision: state.stock.revision + 1 })

  // fraktor-added: the entry stops, and a new actor recovers it.
  action restartStock: bool = state' = started(state, state.stock)

  // fraktor-added: the store fails to put two articles on shelf B, and a new actor recovers the old state.
  action crashStock: bool = state' = started(state, state.stock)

  // fraktor-added: next-state relation of the model.
  action step: bool = any { putStock, receiveStock, deleteStock, restartStock, crashStock }

  // fraktor-added: a fixed command, for walks that need a certain stock.
  action putTwoOnShelfA: bool = state' = stored(state, contract::ShelfA, 2)

  // fraktor-added: negative control, a delivery takes the place of the quantity on the shelf.
  action mutantReceiveReplaces: bool = all { state.stock.revision == 1, state' = received(state, 2, 2) }

  // fraktor-added: next-state relation with `mutantReceiveReplaces`.
  action mutantReceiveReplacesStep: bool = any { putTwoOnShelfA, mutantReceiveReplaces }

  // fraktor-added: negative control, a deletion that takes no revision.
  action mutantDeleteKeepsRevision: bool = all {
    state.stock.revision == 1,
    state' = deleted(state, { shelf: contract::NoShelf, quantity: 0, revision: 1 }),
  }

  // fraktor-added: next-state relation with `mutantDeleteKeepsRevision`.
  action mutantDeleteKeepsRevisionStep: bool = any { putTwoOnShelfA, mutantDeleteKeepsRevision }

  // fraktor-added: negative control, a deletion that leaves the state in place.
  action mutantDeleteKeepsStock: bool = all {
    state.stock.revision == 1,
    state' = deleted(state, { ...state.stock, revision: 2 }),
  }

  // fraktor-added: next-state relation with `mutantDeleteKeepsStock`.
  action mutantDeleteKeepsStockStep: bool = any { putTwoOnShelfA, mutantDeleteKeepsStock }

  // fraktor-added: negative control, a new actor counts its revisions from zero again.
  action mutantRestartsRevision: bool = all {
    state.stock.revision == 1,
    state' = started(state, { ...state.stock, revision: 0 }),
  }

  // fraktor-added: next-state relation with `mutantRestartsRevision`.
  action mutantRestartsRevisionStep: bool = any { putTwoOnShelfA, mutantRestartsRevision }

  // fraktor-added: negative control, the store keeps a state that it has failed to store.
  action mutantKeepsFailedStock: bool = all {
    state.stock.revision == 1,
    state' = started(state, { shelf: contract::ShelfB, quantity: 2, revision: 2 }),
  }

  // fraktor-added: next-state relation with `mutantKeepsFailedStock`.
  action mutantKeepsFailedStockStep: bool = any { putTwoOnShelfA, mutantKeepsFailedStock }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.stock),
    state.stock.shelf == contract::NoShelf and state.stock.revision == 0 implies state.stock.quantity == 0,
  }

  // fraktor-added: a deletion takes a revision, which survives a new actor.
  run deletionTakesARevisionTest = init
    .then(putTwoOnShelfA)
    .then(state' = received(state, contract::MAX_QUANTITY, contract::MAX_QUANTITY))
    .expect(state.stock == { shelf: contract::ShelfA, quantity: contract::MAX_QUANTITY, revision: 2 }
      and invariant)
    .then(crashStock).then(deleteStock).then(restartStock)
    .expect(state.stock == { shelf: contract::NoShelf, quantity: 0, revision: 3 } and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(putTwoOnShelfA).then(mutantReceiveReplaces).expect(not(invariant))
    .then(init).then(putTwoOnShelfA).then(mutantDeleteKeepsRevision).expect(not(invariant))
    .then(init).then(putTwoOnShelfA).then(mutantDeleteKeepsStock).expect(not(invariant))
    .then(init).then(putTwoOnShelfA).then(mutantRestartsRevision).expect(not(invariant))
    .then(init).then(putTwoOnShelfA).then(mutantKeepsFailedStock).expect(not(invariant))
}
