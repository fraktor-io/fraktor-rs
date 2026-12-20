// SPDX-License-Identifier: Apache-2.0
/// Whether a multi-segment path's leading segment resolves inside the file or to a foreign path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathOrigin {
  /// Local item, reserved relative root (`self`/`super`/`crate`), or glob-shadowed name.
  Unseen,
  /// External crate or explicitly imported foreign module.
  Foreign,
}
