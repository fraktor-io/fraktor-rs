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

//! One extension a library registers at link time, the column that
//! collects them, and the macro that registers one.
//!
//! The name of [`LIBRARY_EXTENSIONS`] fixes the linker sections the column
//! is collected from. `build.rs` reads the name from this file to write the
//! embedded linker script, so renaming the slice renames the script's
//! sections with it.

use alloc::format;
use core::ptr;

use linkme::distributed_slice;

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::extension::ExtensionError;
use crate::kernel::serialization::SerializationExtension;

#[cfg(test)]
#[path = "library_extension_test.rs"]
mod tests;

/// Every extension registered with
/// [`library_extension!`](crate::library_extension) in the final binary.
/// Not part of the API: the macro names it.
#[doc(hidden)]
#[distributed_slice]
pub static LIBRARY_EXTENSIONS: [LibraryExtension];

/// The column's element is the type [`library_extension!`](crate::library_extension)
/// writes into it. The macro bypasses linkme's element check, so a change of
/// the column's element type fails here instead.
const _: fn() -> &'static linkme::DistributedSlice<[LibraryExtension]> = || &LIBRARY_EXTENSIONS;

/// fraktor's own registration, whose mark a starting system reads to
/// check that the collected registrations are readable. It registers
/// nothing.
#[distributed_slice(LIBRARY_EXTENSIONS)]
static SENTINEL: LibraryExtension = LibraryExtension::registered_by_fraktor(|_system| Ok(()));

/// The entry corresponding to SerializationExtension in Pekko's reference.conf.
#[distributed_slice(LIBRARY_EXTENSIONS)]
static SERIALIZATION: LibraryExtension =
  LibraryExtension::registered_by_fraktor(|system| system.register_extension(&SerializationExtension).map(|_| ()));

/// The number of registrations fraktor itself makes, including the sentinel.
const EXPECTED_FROM_FRAKTOR: usize = 2;

/// The step that registers one extension in a starting system.
type RegisterFn = fn(&mut ActorSystem) -> Result<(), ExtensionError>;

/// The mark of a registration fraktor itself makes.
const FRAKTOR_MARK: u32 = 0x4652_4B46;

/// The mark of a registration [`library_extension!`] makes.
const LIBRARY_MARK: u32 = 0x4652_4B4C;

/// One extension a library registers at link time, written with
/// [`library_extension!`](crate::library_extension).
///
/// Mirrors one entry of Pekko's `pekko.library-extensions`, which a library
/// adds from its own `reference.conf`. Every system collects these entries
/// when it starts, before the columns of an
/// [`ExtensionStartup`](crate::kernel::actor::extension::ExtensionStartup).
///
/// Each entry carries a mark next to its registration step. A system reads
/// every mark before it runs any step, so an entry whose memory was never
/// initialised is refused instead of being called. That is the failure an
/// embedded binary shows when its link does not place the entries in
/// flash (see [`library_extension!`](crate::library_extension)).
pub struct LibraryExtension {
  mark: u32,
  register: RegisterFn,
}

impl LibraryExtension {
  /// The entry [`library_extension!`](crate::library_extension) builds.
  /// Not part of the API: write the macro instead.
  #[doc(hidden)]
  pub const fn registered_by_library(register: RegisterFn) -> Self {
    Self { mark: LIBRARY_MARK, register }
  }

  /// An entry fraktor itself registers.
  pub(crate) const fn registered_by_fraktor(register: RegisterFn) -> Self {
    Self { mark: FRAKTOR_MARK, register }
  }

  /// Reads this entry's mark from memory.
  ///
  /// The read is volatile, so the compiler cannot answer it from the
  /// static's initial value: it sees what the running binary holds.
  fn mark(&self) -> u32 {
    // SAFETY: `self.mark` is a valid, aligned `u32` behind a shared
    // reference.
    unsafe { ptr::read_volatile(&self.mark) }
  }

  /// Checks the collected `entries` before any of them runs.
  ///
  /// Every entry must carry one of the two marks, `sentinel` (fraktor's
  /// own entry) must be one of the entries, and exactly
  /// `expected_from_fraktor` entries must come from fraktor itself.
  ///
  /// # Errors
  ///
  /// Returns an [`ExtensionError`] naming the first check that failed.
  fn verify(entries: &[Self], sentinel: &Self, expected_from_fraktor: usize) -> Result<(), ExtensionError> {
    if entries.iter().any(|entry| !matches!(entry.mark(), FRAKTOR_MARK | LIBRARY_MARK)) {
      return Err(ExtensionError::new(
        "LibraryExtensionsUnreadable",
        "a link-time extension registration holds no mark; an embedded binary links with -Tfraktor-ext.x",
      ));
    }
    if !entries.as_ptr_range().contains(&ptr::from_ref(sentinel)) {
      return Err(ExtensionError::new(
        "LibraryExtensionsUnreadable",
        "fraktor's own link-time registration is not among the collected ones",
      ));
    }
    let from_fraktor = entries.iter().filter(|entry| entry.mark() == FRAKTOR_MARK).count();
    if from_fraktor != expected_from_fraktor {
      return Err(ExtensionError::new(
        "LibraryExtensionsMismatch",
        format!("{from_fraktor} link-time registrations come from fraktor, {expected_from_fraktor} were expected"),
      ));
    }
    Ok(())
  }

  /// Checks the registrations collected in the final binary, then runs
  /// each against `system`, stopping at the first failure.
  ///
  /// The check reads the sentinel through its own static, which keeps the
  /// sentinel in every binary that starts a system.
  ///
  /// # Errors
  ///
  /// Returns the failed check, or the first registration's failure.
  pub(crate) fn load_all_into(system: &mut ActorSystem) -> Result<(), ExtensionError> {
    Self::load(&LIBRARY_EXTENSIONS, &SENTINEL, EXPECTED_FROM_FRAKTOR, system)
  }

  /// Checks `entries` as [`verify`](Self::verify) does, then runs each
  /// against `system`: no step runs unless every entry passed.
  fn load(
    entries: &[Self],
    sentinel: &Self,
    expected_from_fraktor: usize,
    system: &mut ActorSystem,
  ) -> Result<(), ExtensionError> {
    Self::verify(entries, sentinel, expected_from_fraktor)?;
    for entry in entries {
      (entry.register)(system)?;
    }
    Ok(())
  }
}

/// Registers an extension that every actor system of the final binary
/// creates when it starts.
///
/// Mirrors a library's `reference.conf` entry
/// `pekko.library-extensions += "..."`. The argument is an expression of an
/// [`ExtensionId`](crate::kernel::actor::extension::ExtensionId) type, evaluated
/// each time a system starts:
///
/// ```
/// use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
/// use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
///
/// struct Metrics;
/// impl Extension for Metrics {}
///
/// struct MetricsId;
/// impl ExtensionId for MetricsId {
///   type Ext = Metrics;
///
///   fn create_extension(&self, _system: &mut ActorSystem) -> Result<Metrics, ExtensionError> {
///     Ok(Metrics)
///   }
/// }
///
/// fraktor_actor_kernel::library_extension!(MetricsId);
/// ```
///
/// The registration is collected at link time, so it reaches a system
/// only when the registering crate is linked into the final binary. A
/// crate none of whose items the binary uses is dropped whole, with its
/// registration; a binary that wants such a crate's extension writes
/// `use that_crate as _;`.
///
/// Registering the same id several times, or also listing it in an
/// [`ExtensionStartup`](crate::kernel::actor::extension::ExtensionStartup),
/// creates it once: the registry is keyed by the id's type. The order
/// among link-time registrations follows the link and is not guaranteed;
/// all of them run before the startup columns.
///
/// An embedded binary built with `cortex-m-rt` adds `-Tfraktor-ext.x` to
/// its link arguments, next to `-Tlink.x`. fraktor-actor writes that
/// linker script and puts it on the search path; it places the
/// registrations in flash. Without it the registrations sit in RAM that
/// start-up never initialises, and every system refuses to start: the
/// fallible constructor returns the error, and the others panic with it.
#[macro_export]
macro_rules! library_extension {
  ($id:expr $(,)?) => {
    const _: () = {
      $crate::kernel::actor::extension::LIBRARY_EXTENSIONS! {
        #![linkme_macro = $crate::kernel::actor::extension::LIBRARY_EXTENSIONS]
        static REGISTRATION: $crate::kernel::actor::extension::LibraryExtension =
          $crate::kernel::actor::extension::LibraryExtension::registered_by_library(|system| {
            system.register_extension(&$id).map(|_| ())
          });
      }
    };
  };
}
