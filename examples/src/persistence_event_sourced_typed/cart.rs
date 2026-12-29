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

  /// Decides on adding `quantity` of `item`.
  ///
  /// # Errors
  ///
  /// Returns the reason when the cart is checked out or `quantity` is zero.
  pub fn add(&self, item: &str, quantity: u32) -> Result<CartEvent, String> {
    self.check_open()?;
    if quantity == 0 {
      return Err("the quantity must be positive".into());
    }
    Ok(CartEvent::ItemAdded { item: item.into(), quantity })
  }

  /// Decides on removing every `item`.
  ///
  /// # Errors
  ///
  /// Returns the reason when the cart is checked out or has no `item`.
  pub fn remove(&self, item: &str) -> Result<CartEvent, String> {
    self.check_open()?;
    if !self.items.contains_key(item) {
      return Err(format!("no {item} in the cart"));
    }
    Ok(CartEvent::ItemRemoved { item: item.into() })
  }

  /// Decides on closing the cart for changes.
  ///
  /// # Errors
  ///
  /// Returns the reason when the cart is checked out already or has no items.
  pub fn check_out(&self) -> Result<CartEvent, String> {
    self.check_open()?;
    if self.items.is_empty() {
      return Err("the cart is empty".into());
    }
    Ok(CartEvent::CheckedOut)
  }

  fn check_open(&self) -> Result<(), String> {
    if self.checked_out {
      return Err("the cart is checked out".into());
    }
    Ok(())
  }
}

impl fmt::Display for Cart {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let items: Vec<_> = self.items.iter().map(|(item, quantity)| format!("{item} x{quantity}")).collect();
    let status = if self.checked_out { "checked out" } else { "open" };
    write!(f, "[{}] {status}", items.join(", "))
  }
}
