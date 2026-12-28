// SPDX-License-Identifier: Apache-2.0

//! Commands of the durable stock entry.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::StockReport;

/// What a stock entry can be asked to do.
#[derive(Clone)]
pub enum StockCommand {
  /// Stores a shelf and a quantity in place of the current state.
  Put {
    /// Name of the shelf.
    shelf: String,
    /// Number of articles on it.
    quantity: u32,
    /// Receives the stored state.
    reply_to: ActorRef<StockReport>,
  },
  /// Adds to the quantity and keeps the shelf.
  Receive {
    /// Number of articles to add.
    quantity: u32,
    /// Receives the stored state.
    reply_to: ActorRef<StockReport>,
  },
  /// Deletes the stored state. The revision goes on counting.
  Delete {
    /// Receives the empty state.
    reply_to: ActorRef<StockReport>,
  },
  /// Reads the state without a write.
  Get {
    /// Receives the current state.
    reply_to: ActorRef<StockReport>,
  },
  /// Stops the actor. The stored state stays.
  Stop,
}
