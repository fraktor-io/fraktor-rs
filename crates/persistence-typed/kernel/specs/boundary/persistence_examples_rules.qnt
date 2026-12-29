// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the shopping cart of the `persistence_event_sourced_typed` example and the stock entry of the
// `persistence_durable_state_typed` example promise to those who send them commands: only a valid change
// is accepted, and a new actor starts where the last answer has left the old one.
//
// Pekko: no counterpart.
module persistence_examples_rules {
  // fraktor-added: the largest quantity, `u32::MAX`. A sum beyond it stays there.
  pure val MAX_QUANTITY = 4294967295

  // fraktor-added: a cart that nobody has used.
  pure val EMPTY_CART: Cart = { apples: 0, bread: 0, closed: false }

  // fraktor-added: a stock entry without a stored state.
  pure val NO_STOCK: Stock = { shelf: NoShelf, quantity: 0 }

  // fraktor-added: two items that a cart can hold.
  type Item = Apples | Bread

  // fraktor-added: a cart. An item with the quantity 0 is not in it.
  type Cart = { apples: int, bread: int, closed: bool }

  // fraktor-added: a change that a command asks for, and the event that stores it.
  type Change = NoChange | Added({ article: Item, quantity: int }) | Removed(Item) | CheckedOut

  // fraktor-added: where an article is. `NoShelf` is the empty name.
  type Shelf = NoShelf | ShelfA | ShelfB

  // fraktor-added: the state of a stock entry.
  type Stock = { shelf: Shelf, quantity: int }

  // fraktor-added: how the last step ended. `Accepted` and the four reasons after it are replies of the
  // cart, `Stored` is a report of the stock entry, and `Recovered` is the start of a new actor.
  type Answer = NotAsked | Accepted | CartClosed | ZeroQuantity | ItemMissing | CartEmpty | Stored | Recovered

  // fraktor-added: what the replies have said last, and `broken` notes a broken promise.
  type Contract = { cart: Cart, stock: Stock, revision: int, answer: Answer, broken: bool }

  // fraktor-added: nothing is stored.
  pure val initial: Contract =
    { cart: EMPTY_CART, stock: NO_STOCK, revision: 0, answer: NotAsked, broken: false }

  // fraktor-added: the quantity of `article` in the cart.
  pure def quantityOf(cart: Cart, article: Item): int =
    match article {
      | Apples => cart.apples
      | Bread => cart.bread
    }

  // fraktor-added: a sum that stops at the largest quantity.
  pure def plus(a: int, b: int): int = if (a + b > MAX_QUANTITY) MAX_QUANTITY else a + b

  // fraktor-added: whether the cart may take the change.
  pure def allows(cart: Cart, change: Change): bool = and {
    not(cart.closed),
    match change {
      | NoChange => false
      | Added(added) => added.quantity > 0
      | Removed(article) => quantityOf(cart, article) > 0
      | CheckedOut => cart.apples + cart.bread > 0
    },
  }

  // fraktor-added: the cart takes a change and answers with the cart after it.
  pure def accepts(c: Contract, change: Change, cart: Cart): Contract =
    { ...c, cart: cart, answer: Accepted, broken: c.broken or not(allows(c.cart, change)) }

  // fraktor-added: the cart refuses a change and stays as it is.
  pure def refuses(c: Contract, change: Change, reason: Answer): Contract =
    { ...c, answer: reason, broken: c.broken or allows(c.cart, change) or reason == Accepted }

  // fraktor-added: a new actor starts with the cart of the last reply.
  pure def recoversCart(c: Contract, cart: Cart): Contract =
    { ...c, cart: cart, answer: Recovered, broken: c.broken or cart != c.cart }

  // fraktor-added: the entry stores the state `expected`, and each write counts one revision.
  pure def stores(c: Contract, expected: Stock, stock: Stock, revision: int): Contract = {
    ...c,
    stock: stock,
    revision: revision,
    answer: Stored,
    broken: c.broken or stock != expected or revision != c.revision + 1,
  }

  // fraktor-added: articles arrive on the shelf that the entry names.
  pure def receives(c: Contract, quantity: int, stock: Stock, revision: int): Contract =
    stores(c, { ...c.stock, quantity: plus(c.stock.quantity, quantity) }, stock, revision)

  // fraktor-added: a new actor starts with the state and the revision of the last report.
  pure def recoversStock(c: Contract, stock: Stock, revision: int): Contract = {
    ...c,
    stock: stock,
    revision: revision,
    answer: Recovered,
    broken: c.broken or stock != c.stock or revision != c.revision,
  }

  // fraktor-added: no promise is broken, and the actors have what they last said.
  pure def contractHolds(c: Contract, cart: Cart, stock: Stock, revision: int): bool = and {
    not(c.broken),
    c.cart == cart,
    c.stock == stock,
    c.revision == revision,
  }
}
