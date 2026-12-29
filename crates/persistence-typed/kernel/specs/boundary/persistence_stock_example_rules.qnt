// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the stock entry of the `persistence_durable_state_typed` example promises to those who send it
// commands: each write counts one revision, and a new actor starts with the state of the old one.
//
// Pekko: no counterpart.
module persistence_stock_example_rules {
  // fraktor-added: the largest quantity, `u32::MAX`. A sum beyond it stays there.
  pure val MAX_QUANTITY = 4294967295

  // fraktor-added: where an article is. `NoShelf` is the empty name.
  type Shelf = NoShelf | ShelfA | ShelfB

  // fraktor-added: a state and its revision.
  type Stock = { shelf: Shelf, quantity: int, revision: int }

  // fraktor-added: how the last step ended. `Stored` is a report, and `Recovered` the start of a new actor.
  type Answer = NotAsked | Stored | Recovered

  // fraktor-added: the last answer, and `broken` notes a broken promise.
  type Contract = { answer: Answer, broken: bool }

  // fraktor-added: nobody has sent a command.
  pure val initial: Contract = { answer: NotAsked, broken: false }

  // fraktor-added: a sum that stops at the largest quantity.
  pure def plus(a: int, b: int): int = if (a + b > MAX_QUANTITY) MAX_QUANTITY else a + b

  // fraktor-added: a shelf and a quantity take the place of the old state.
  pure def puts(c: Contract, old: Stock, shelf: Shelf, quantity: int, new: Stock): Contract = {
    answer: Stored,
    broken: c.broken or new != { shelf: shelf, quantity: quantity, revision: old.revision + 1 },
  }

  // fraktor-added: articles arrive on the shelf of the old state.
  pure def receives(c: Contract, old: Stock, quantity: int, new: Stock): Contract =
    puts(c, old, old.shelf, plus(old.quantity, quantity), new)

  // fraktor-added: the state goes, and its revision goes on counting.
  pure def deletes(c: Contract, old: Stock, new: Stock): Contract = puts(c, old, NoShelf, 0, new)

  // fraktor-added: a new actor starts with the state and the revision that the old one had.
  pure def recovers(c: Contract, old: Stock, new: Stock): Contract =
    { answer: Recovered, broken: c.broken or old != new }

  // fraktor-added: no promise is broken, and the quantity is a `u32`.
  pure def contractHolds(c: Contract, stock: Stock): bool = and {
    not(c.broken),
    stock.quantity >= 0 and stock.quantity <= MAX_QUANTITY,
  }
}
