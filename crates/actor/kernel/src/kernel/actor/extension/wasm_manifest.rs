// SPDX-License-Identifier: Apache-2.0

//! The external registrations collected by Wasm constructors.

use alloc::{boxed::Box, vec::Vec};
use core::{iter, ptr};

use portable_atomic::{AtomicPtr, Ordering};

use super::{ExtensionError, LibraryExtension};
use crate::kernel::{actor::actor_system::ActorSystem, sync::SetOnce};

#[cfg(test)]
#[path = "wasm_manifest_test.rs"]
mod tests;

/// External library registrations for one Wasm module.
///
/// A host can preflight a named set on native targets with the same address
/// checks that guard Wasm startup. Only the final module supplies the list.
/// Collection order need not match declaration order.
///
/// No call waits for another context: an entry is linked with one
/// compare-and-set, which is tried again only when another entry was linked
/// first, and an entry is never unlinked.
pub struct WasmManifest {
  latest: AtomicPtr<Collected>,
  expected: SetOnce<&'static [&'static LibraryExtension]>,
}

/// One collected entry, and the one collected before it. Nothing changes a
/// node once it is linked.
struct Collected {
  entry: &'static LibraryExtension,
  previous: *mut Self,
}

impl Collected {
  /// Walks the entries from `latest` back to the one collected first.
  fn back_from(latest: Option<&Self>) -> impl Iterator<Item = &'static LibraryExtension> + '_ {
    // SAFETY: a linked node's `previous` is null or was linked before it. The
    // manifest frees its nodes together, so while one is borrowed the ones
    // before it live too.
    iter::successors(latest, |node| unsafe { node.previous.as_ref() }).map(|node| node.entry)
  }
}

impl WasmManifest {
  /// Creates an empty registry without a declaration.
  pub const fn new() -> Self {
    Self { latest: AtomicPtr::new(ptr::null_mut()), expected: SetOnce::new() }
  }

  /// Returns the distinct static entries in collection order.
  pub fn collected(&self) -> Vec<&'static LibraryExtension> {
    // SAFETY: as in `collect`.
    let latest = unsafe { self.latest.load(Ordering::Acquire).as_ref() };
    let mut entries: Vec<_> = Collected::back_from(latest).collect();
    entries.reverse();
    entries
  }

  /// Returns the declared list, distinguishing an empty list from a missing one.
  pub fn expected(&self) -> Option<&'static [&'static LibraryExtension]> {
    self.expected.get().copied()
  }

  /// Collects an entry once, even when constructors run repeatedly.
  pub fn collect(&self, entry: &'static LibraryExtension) {
    let mut unlinked: Option<Box<Collected>> = None;
    loop {
      let previous = self.latest.load(Ordering::Acquire);
      // SAFETY: the pointer is null, or came from a box that was linked before
      // this `Acquire` read. A linked node is freed only in the drop of
      // `self`, which cannot run while `self` is borrowed.
      let latest = unsafe { previous.as_ref() };
      if Collected::back_from(latest).any(|seen| ptr::eq(seen, entry)) {
        return;
      }
      let mut node = unlinked.take().unwrap_or_else(|| Box::new(Collected { entry, previous }));
      node.previous = previous;
      let node = Box::into_raw(node);
      // It succeeds only when nothing was linked since the search above, so
      // two contexts cannot both link one entry.
      if self.latest.compare_exchange(previous, node, Ordering::Release, Ordering::Relaxed).is_ok() {
        return;
      }
      // SAFETY: `node` came from a box just above and was not linked, so no
      // other context has seen it.
      unlinked = Some(unsafe { Box::from_raw(node) });
    }
  }

  /// Records the declaration from the final module.
  ///
  /// # Panics
  ///
  /// Panics if a different static list has already been declared.
  pub fn expect_entries(&self, entries: &'static [&'static LibraryExtension]) {
    if self.expected.set(Box::new(entries)).is_err() {
      assert!(self.expected().is_some_and(|previous| ptr::eq(previous, entries)), "multiple Wasm library manifests");
    }
  }

  /// Validates the whole list before evaluating the first extension ID.
  ///
  /// # Errors
  ///
  /// Returns an error for a missing, incomplete or duplicate declaration,
  /// or the first error from a library registration.
  pub fn load_into(&self, system: &mut ActorSystem) -> Result<(), ExtensionError> {
    let expected = self.expected().ok_or_else(|| {
      ExtensionError::new("LibraryExtensionsMissing", "run the final Wasm manifest constructor before startup")
    })?;
    let collected = self.collected();
    if expected.len() != collected.len()
      || collected.iter().any(|actual| expected.iter().filter(|candidate| ptr::eq(**candidate, *actual)).count() != 1)
    {
      return Err(ExtensionError::new(
        "LibraryExtensionsMismatch",
        "Wasm library manifest differs from collected entries",
      ));
    }
    for entry in collected {
      entry.register_into(system)?;
    }
    Ok(())
  }
}

impl Default for WasmManifest {
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for WasmManifest {
  fn drop(&mut self) {
    let mut next = self.latest.load(Ordering::Relaxed);
    while !next.is_null() {
      // SAFETY: a linked node came from a box, and `&mut self` says that
      // nobody walks the list any more. Each node is linked once.
      let node = unsafe { Box::from_raw(next) };
      next = node.previous;
    }
  }
}
