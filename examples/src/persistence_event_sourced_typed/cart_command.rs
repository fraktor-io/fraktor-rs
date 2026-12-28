// SPDX-License-Identifier: Apache-2.0

//! Commands of the event-sourced shopping cart.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::CartReply;

/// What a cart can be asked to do.
#[derive(Clone)]
pub enum CartCommand {
  /// Adds `quantity` of `item`.
  AddItem {
    /// Name of the item.
    item: String,
    /// How many to add. Zero is rejected.
    quantity: u32,
    /// Receives the cart after the change, or the reason of a rejection.
    reply_to: ActorRef<CartReply>,
  },
  /// Removes every `item`.
  RemoveItem {
    /// Name of the item.
    item: String,
    /// Receives the cart after the change, or the reason of a rejection.
    reply_to: ActorRef<CartReply>,
  },
  /// Closes the cart for changes.
  CheckOut {
    /// Receives the closed cart, or the reason of a rejection.
    reply_to: ActorRef<CartReply>,
  },
  /// Reads the cart without storing an event.
  Get {
    /// Receives the cart.
    reply_to: ActorRef<CartReply>,
  },
  /// Stops the actor. The stored events stay.
  Stop,
}
