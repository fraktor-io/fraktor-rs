// SPDX-License-Identifier: Apache-2.0

//! Replies of the event-sourced shopping cart.

use super::Cart;

/// The answer to a cart command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CartReply {
  /// The command was carried out, and this is the cart now.
  Accepted(Cart),
  /// The command broke a rule of the cart, and nothing was stored.
  Rejected(String),
}
