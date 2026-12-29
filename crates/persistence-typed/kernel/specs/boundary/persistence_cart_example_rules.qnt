// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the shopping cart of the `persistence_event_sourced_typed` example promises to those who send it
// commands: only a valid change is accepted, and a new actor starts with the cart of the old one.
//
// Pekko: no counterpart.
module persistence_cart_example_rules {
  // fraktor-added: the largest quantity, `u32::MAX`. A sum beyond it stays there.
  pure val MAX_QUANTITY = 4294967295

  // fraktor-added: two items that a cart can hold.
  type Item = Apples | Bread

  // fraktor-added: a cart. An item with the quantity 0 is not in it.
  type Cart = { apples: int, bread: int, closed: bool }

  // fraktor-added: an event of the cart, without its quantity.
  type Event = NoEvent | AddedApples | AddedBread | RemovedApples | RemovedBread | CheckedOut

  // fraktor-added: what a command asks for, and the event that stores it. Only an addition has a quantity.
  type Change = { event: Event, quantity: int }

  // fraktor-added: how the last step ended. `Accepted` and the four reasons after it are replies, and
  // `Recovered` is the start of a new actor.
  type Answer = NotAsked | Accepted | CartClosed | ZeroQuantity | ItemMissing | CartEmpty | Recovered

  // fraktor-added: the last answer, and `broken` notes a broken promise.
  type Contract = { answer: Answer, broken: bool }

  // fraktor-added: nobody has sent a command.
  pure val initial: Contract = { answer: NotAsked, broken: false }

  // fraktor-added: whether the cart may take the change.
  pure def allows(cart: Cart, change: Change): bool = and {
    not(cart.closed),
    or {
      (change.event == AddedApples or change.event == AddedBread) and change.quantity > 0,
      change.event == RemovedApples and cart.apples > 0,
      change.event == RemovedBread and cart.bread > 0,
      change.event == CheckedOut and (cart.apples > 0 or cart.bread > 0),
    },
  }

  // fraktor-added: `cart` takes a change.
  pure def accepts(c: Contract, cart: Cart, change: Change): Contract =
    { answer: Accepted, broken: c.broken or not(allows(cart, change)) }

  // fraktor-added: `cart` refuses a change and stays as it is.
  pure def refuses(c: Contract, cart: Cart, change: Change, reason: Answer): Contract =
    { answer: reason, broken: c.broken or allows(cart, change) }

  // fraktor-added: a new actor starts with the cart that the old one had.
  pure def recovers(c: Contract, old: Cart, new: Cart): Contract =
    { answer: Recovered, broken: c.broken or old != new }

  // fraktor-added: no promise is broken, and every quantity is a `u32`.
  pure def contractHolds(c: Contract, cart: Cart): bool = and {
    not(c.broken),
    cart.apples >= 0 and cart.apples <= MAX_QUANTITY,
    cart.bread >= 0 and cart.bread <= MAX_QUANTITY,
  }
}
