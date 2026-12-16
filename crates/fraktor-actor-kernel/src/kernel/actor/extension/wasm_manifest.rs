// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Snapshot of the external registrations collected by Wasm constructors.

use alloc::vec::Vec;
use core::ptr;

use super::{ExtensionError, LibraryExtension};
use crate::kernel::actor::actor_system::ActorSystem;

/// External library registrations for one Wasm module.
///
/// A host can preflight a named set on native targets with the same address
/// checks that guard Wasm startup. Only the final module supplies the list.
/// Collection order need not match declaration order.
#[derive(Clone, Default)]
pub struct WasmManifest {
  collected: Vec<&'static LibraryExtension>,
  expected: Option<&'static [&'static LibraryExtension]>,
}

impl WasmManifest {
  /// Creates an empty registry without a declaration.
  pub const fn new() -> Self {
    Self { collected: Vec::new(), expected: None }
  }

  /// Returns the distinct static entries in collection order.
  pub fn collected(&self) -> &[&'static LibraryExtension] {
    &self.collected
  }

  /// Returns the declared list, distinguishing an empty list from a missing one.
  pub fn expected(&self) -> Option<&'static [&'static LibraryExtension]> {
    self.expected
  }

  /// Collects an entry once, even when constructors run repeatedly.
  pub fn collect(&mut self, entry: &'static LibraryExtension) {
    if !self.collected.iter().any(|seen| ptr::eq(*seen, entry)) {
      self.collected.push(entry);
    }
  }

  /// Records the declaration from the final module.
  ///
  /// # Panics
  ///
  /// Panics if a different static list has already been declared.
  pub fn expect_entries(&mut self, entries: &'static [&'static LibraryExtension]) {
    let previous = self.expected.get_or_insert(entries);
    assert!(ptr::eq(*previous, entries), "multiple Wasm library manifests");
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
    if expected.len() != self.collected.len()
      || self
        .collected
        .iter()
        .any(|actual| expected.iter().filter(|candidate| ptr::eq(**candidate, *actual)).count() != 1)
    {
      return Err(ExtensionError::new(
        "LibraryExtensionsMismatch",
        "Wasm library manifest differs from collected entries",
      ));
    }
    for entry in self.collected() {
      entry.register_into(system)?;
    }
    Ok(())
  }
}
