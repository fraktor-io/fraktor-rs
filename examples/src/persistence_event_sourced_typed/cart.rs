// SPDX-License-Identifier: Apache-2.0

//! State of the event-sourced shopping cart.

use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Serialize};

use super::CartEvent;

/// The items of a cart, sorted by name so that they print in a stable order.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct Cart {
  items: BTreeMap<String, u32>,
  checked_out: bool,
}

impl Cart {
  /// Returns the cart after `event`. Live commands and recovery both go through this function.
  #[must_use]
  pub fn apply(mut self, event: &CartEvent) -> Self {
    match event {
      | CartEvent::ItemAdded { item, quantity } => {
        let total = self.items.entry(item.clone()).or_default();
        *total = total.saturating_add(*quantity);
      },
      | CartEvent::ItemRemoved { item } => {
        self.items.remove(item);
      },
      | CartEvent::CheckedOut => self.checked_out = true,
    }
    self
  }

  /// Returns whether the cart has at least one `item`.
  #[must_use]
  pub fn contains(&self, item: &str) -> bool {
    self.items.contains_key(item)
  }

  /// Returns whether the cart has no items.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.items.is_empty()
  }

  /// Returns whether the cart is closed for changes.
  #[must_use]
  pub const fn is_checked_out(&self) -> bool {
    self.checked_out
  }
}

impl fmt::Display for Cart {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let items: Vec<_> = self.items.iter().map(|(item, quantity)| format!("{item} x{quantity}")).collect();
    let status = if self.checked_out { "checked out" } else { "open" };
    write!(f, "[{}] {status}", items.join(", "))
  }
}
