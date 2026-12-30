// SPDX-License-Identifier: Apache-2.0

//! Who shares what a reference to a field without a value has read, as observed on config 1.4.9 (#3527).

/// Whether a reference shares the omissions that other references have read.
///
/// A nested field that comes to nothing hides the variable of the same name until the object around it is resolved,
/// which no longer has the field. Whoever reads the path first settles it for every later reference. A reference that
/// is an operand of a merge layer takes no part in that, and neither does anything that it leads to. A list or an
/// object that is written in the layer does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OmissionMemory {
  /// Omissions are read from and left to the others.
  Shared,
  /// In a merge layer, outside every list and object of it.
  Layer,
  /// Behind a reference of a merge layer.
  Apart,
}

impl OmissionMemory {
  /// Enters a layer of a merge stack.
  #[must_use]
  pub const fn enter_layer(self) -> Self {
    match self {
      | Self::Apart => Self::Apart,
      | Self::Shared | Self::Layer => Self::Layer,
    }
  }

  /// Enters a list or an object.
  #[must_use]
  pub const fn enter_container(self) -> Self {
    match self {
      | Self::Apart => Self::Apart,
      | Self::Shared | Self::Layer => Self::Shared,
    }
  }

  /// Follows a reference that stands here.
  #[must_use]
  pub const fn follow(self) -> Self {
    match self {
      | Self::Shared => Self::Shared,
      | Self::Layer | Self::Apart => Self::Apart,
    }
  }

  /// Whether an omission found here is the one of every later reference.
  #[must_use]
  pub const fn is_shared(self) -> bool {
    matches!(self, Self::Shared)
  }

  /// Whether a reference standing here passes over the definition of a nested field. `is_gone` tells that the resolved
  /// object around the field lacks it, and `settled` is what the first reader that shares its omissions was told.
  #[must_use]
  pub const fn passes_over(self, is_gone: bool, settled: Option<bool>) -> bool {
    match (self, settled) {
      | (Self::Shared, Some(first)) => first,
      | _ => is_gone,
    }
  }
}
