// SPDX-License-Identifier: Apache-2.0

//! A shopping cart that stores its events and rebuilds itself from a snapshot and the later events.

mod cart;
mod cart_command;
mod cart_event;
mod cart_notice;
mod cart_reply;

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
};

pub use cart::Cart;
pub use cart_command::CartCommand;
pub use cart_event::CartEvent;
pub use cart_notice::CartNotice;
pub use cart_reply::CartReply;

use crate::json_adapter::JsonAdapter;

/// The number of events between two snapshots of a cart.
pub const SNAPSHOT_EVERY: u64 = 3;

/// Stores the event that the cart has decided on, or answers why there is none.
fn carry_out(decision: Result<CartEvent, String>, reply_to: &ActorRef<CartReply>) -> Effect<CartEvent, Cart> {
  match decision {
    | Ok(event) => {
      Effect::persist(event).then_reply(reply_to.clone(), |cart: &Cart| CartReply::Accepted(cart.clone())).into()
    },
    | Err(reason) => Effect::reply(reply_to.clone(), CartReply::Rejected(reason)).into(),
  }
}

fn handle_command(cart: &Cart, command: &CartCommand) -> Effect<CartEvent, Cart> {
  match command {
    | CartCommand::AddItem { item, quantity, reply_to } => carry_out(cart.add(item, *quantity), reply_to),
    | CartCommand::RemoveItem { item, reply_to } => carry_out(cart.remove(item), reply_to),
    | CartCommand::CheckOut { reply_to } => carry_out(cart.check_out(), reply_to),
    | CartCommand::Get { reply_to } => Effect::reply(reply_to.clone(), CartReply::Accepted(cart.clone())).into(),
    | CartCommand::Stop => Effect::stop().into(),
  }
}

/// Returns the cart stored under `persistence_id`. It replies once an event is stored, takes a
/// snapshot every [`SNAPSHOT_EVERY`] events, and tells `observer` about recoveries and snapshots.
///
/// # Panics
///
/// Panics when `persistence_id` is blank.
pub fn shopping_cart(persistence_id: &str, observer: ActorRef<CartNotice>) -> Behavior<CartCommand> {
  EventSourcedBehavior::new(persistence_id, Cart::default(), handle_command, Cart::apply)
    .event_adapter(JsonAdapter)
    .snapshot_adapter(JsonAdapter)
    .snapshot_when(|_cart, _event, sequence_nr| sequence_nr % SNAPSHOT_EVERY == 0)
    .receive_signal(move |cart, signal, _| {
      let notice = match signal {
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => CartNotice::Recovered(cart.clone()),
        | EffectorSignal::Persistence(EventSourcedSignal::SnapshotCompleted(metadata)) => {
          CartNotice::SnapshotSaved { sequence_nr: metadata.sequence_nr }
        },
        | _ => return Ok(false),
      };
      observer.tell(notice);
      Ok(true)
    })
    .into_behavior()
}
