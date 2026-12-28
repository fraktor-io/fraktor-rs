// SPDX-License-Identifier: Apache-2.0

//! A stock entry that stores its latest state and counts the revisions of it.

mod stock;
mod stock_command;
mod stock_report;

use std::sync::Arc;

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_persistence_port::registry::ErasedDurableStateStore;
use fraktor_persistence_typed_kernel::{
  durable_state::{DurableStateBehavior, Effect},
  state::{DurableStateSignal, StateEffectorSignal, StateSourcedEffector, StateSourcedEffectorConfig},
};

pub use stock::Stock;
pub use stock_command::StockCommand;
pub use stock_report::StockReport;

use crate::json_adapter::JsonAdapter;

type StockEffector = StateSourcedEffector<Stock, StockCommand>;

/// Makes the function that reports the state together with its revision at the time of the reply.
fn report(effector: &StockEffector) -> impl FnOnce(&Stock) -> StockReport + Send + 'static {
  let effector = effector.clone();
  move |stock| StockReport { stock: stock.clone(), revision: effector.last_revision() }
}

fn handle_command(stock: &Stock, command: &StockCommand, effector: &StockEffector) -> Effect<Stock> {
  match command {
    | StockCommand::Put { shelf, quantity, reply_to } => {
      let next = Stock { shelf: shelf.clone(), quantity: *quantity };
      Effect::persist(next).then_reply(reply_to.clone(), report(effector)).into()
    },
    | StockCommand::Receive { quantity, reply_to } => {
      let next = Stock { quantity: stock.quantity.saturating_add(*quantity), ..stock.clone() };
      Effect::persist(next).then_reply(reply_to.clone(), report(effector)).into()
    },
    | StockCommand::Delete { reply_to } => Effect::delete().then_reply(reply_to.clone(), report(effector)).into(),
    | StockCommand::Get { reply_to } => Effect::none().then_reply(reply_to.clone(), report(effector)).into(),
    | StockCommand::Stop => Effect::stop().into(),
  }
}

/// Returns the stock entry that `store` keeps under `persistence_id`. It replies once a write is
/// confirmed, and tells `recoveries` the state and the revision that each recovery found.
///
/// # Panics
///
/// Panics when `persistence_id` is blank.
pub fn stock_entry(
  persistence_id: &str,
  store: Arc<dyn ErasedDurableStateStore>,
  recoveries: ActorRef<StockReport>,
) -> Behavior<StockCommand> {
  let config = StateSourcedEffectorConfig::new(persistence_id, Stock::default, store, JsonAdapter);
  DurableStateBehavior::from_config(config, handle_command)
    .receive_signal(move |stock, signal, revision| {
      let is_completed = matches!(signal, StateEffectorSignal::DurableState(DurableStateSignal::RecoveryCompleted));
      if is_completed {
        recoveries.tell(StockReport { stock: stock.clone(), revision });
      }
      Ok(is_completed)
    })
    .into_behavior()
}
