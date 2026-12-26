// SPDX-License-Identifier: Apache-2.0

//! Parser resource budget for nesting depth, document bytes, and token count.

use crate::text::BudgetError;

/// Bounds parser nesting depth, consumed document bytes, and consumed token count.
///
/// Every transition returns `Err(BudgetError)` when an upper bound would be exceeded or when
/// `leave` is called at depth zero, keeping depth, bytes, and tokens within their configured
/// maxima.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NestingBudget {
  depth: u32,
  max_depth: u32,
  bytes: u64,
  max_bytes: u64,
  tokens: u64,
  max_tokens: u64,
}

impl NestingBudget {
  /// Creates a new budget with zero depth, zero bytes, and zero tokens consumed.
  pub fn new(max_depth: u32, max_bytes: u64, max_tokens: u64) -> Self {
    Self { depth: 0, max_depth, bytes: 0, max_bytes, tokens: 0, max_tokens }
  }

  /// Returns the current nesting depth.
  pub fn depth(self) -> u32 {
    self.depth
  }

  /// Returns the maximum permitted nesting depth.
  pub fn max_depth(self) -> u32 {
    self.max_depth
  }

  /// Returns the number of document bytes consumed so far.
  pub fn bytes(self) -> u64 {
    self.bytes
  }

  /// Returns the maximum permitted number of document bytes.
  pub fn max_bytes(self) -> u64 {
    self.max_bytes
  }

  /// Returns the number of tokens consumed so far.
  pub fn tokens(self) -> u64 {
    self.tokens
  }

  /// Returns the maximum permitted number of tokens.
  pub fn max_tokens(self) -> u64 {
    self.max_tokens
  }

  /// Enters one nesting level, returning `Err(BudgetError::DepthExceeded)` at or above `max_depth`.
  ///
  /// # Errors
  ///
  /// Returns [`BudgetError::DepthExceeded`] when the depth is already at its bound.
  pub fn enter(self) -> Result<Self, BudgetError> {
    if self.depth >= self.max_depth {
      return Err(BudgetError::DepthExceeded);
    }
    Ok(Self {
      depth: self.depth + 1,
      max_depth: self.max_depth,
      bytes: self.bytes,
      max_bytes: self.max_bytes,
      tokens: self.tokens,
      max_tokens: self.max_tokens,
    })
  }

  /// Leaves one nesting level, returning `Err(BudgetError::DepthUnderflow)` when depth is zero.
  ///
  /// # Errors
  ///
  /// Returns [`BudgetError::DepthUnderflow`] when no level has been entered.
  pub fn leave(self) -> Result<Self, BudgetError> {
    if self.depth == 0 {
      return Err(BudgetError::DepthUnderflow);
    }
    Ok(Self {
      depth: self.depth - 1,
      max_depth: self.max_depth,
      bytes: self.bytes,
      max_bytes: self.max_bytes,
      tokens: self.tokens,
      max_tokens: self.max_tokens,
    })
  }

  /// Accounts for `added_bytes` and `added_tokens`, returning `Err` if either would exceed its
  /// bound.
  ///
  /// # Errors
  ///
  /// Returns [`BudgetError::BytesExceeded`] or [`BudgetError::TokensExceeded`] for the bound that
  /// would be exceeded; bytes are checked first.
  pub fn consume(self, added_bytes: u64, added_tokens: u64) -> Result<Self, BudgetError> {
    if self.bytes > self.max_bytes || added_bytes > self.max_bytes - self.bytes {
      return Err(BudgetError::BytesExceeded);
    }
    if self.tokens > self.max_tokens || added_tokens > self.max_tokens - self.tokens {
      return Err(BudgetError::TokensExceeded);
    }
    Ok(Self {
      depth: self.depth,
      max_depth: self.max_depth,
      bytes: self.bytes + added_bytes,
      max_bytes: self.max_bytes,
      tokens: self.tokens + added_tokens,
      max_tokens: self.max_tokens,
    })
  }
}
