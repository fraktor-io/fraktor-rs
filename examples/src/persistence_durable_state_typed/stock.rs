// SPDX-License-Identifier: Apache-2.0

//! State of the durable stock entry.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Where an article is and how many there are. The default one stands for an article without a stored state.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct Stock {
  /// Name of the shelf, or an empty one before the first write and after a deletion.
  pub shelf: String,
  /// Number of articles on the shelf.
  pub quantity: u32,
}

impl Stock {
  /// Returns the state after `quantity` more articles have reached the shelf.
  #[must_use]
  pub fn receive(&self, quantity: u32) -> Self {
    Self { shelf: self.shelf.clone(), quantity: self.quantity.saturating_add(quantity) }
  }
}

impl fmt::Display for Stock {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if *self == Self::default() {
      f.write_str("empty")
    } else {
      write!(f, "{} on shelf {}", self.quantity, self.shelf)
    }
  }
}
