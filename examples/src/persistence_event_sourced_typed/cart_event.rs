// SPDX-License-Identifier: Apache-2.0

//! Events of the event-sourced shopping cart.

use serde::{Deserialize, Serialize};

/// A change of a cart that the journal stores.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum CartEvent {
  /// `quantity` of `item` were added.
  ItemAdded {
    /// Name of the item.
    item: String,
    /// How many were added.
    quantity: u32,
  },
  /// Every `item` was removed.
  ItemRemoved {
    /// Name of the item.
    item: String,
  },
  /// The cart was closed for changes.
  CheckedOut,
}
