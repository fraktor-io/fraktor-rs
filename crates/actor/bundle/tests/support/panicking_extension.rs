// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Extensions, and an adapter, that panic as they are dropped (#4019).

use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// What goes with a system.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Gone {
  Extension {
    number: usize,
    /// Whether the extension found the map of the extensions locked.
    under_lock: bool,
  },
  Adapter,
}

#[derive(Default)]
struct Seen {
  gone: Vec<Gone>,
  caught: usize,
}

/// The drops of the extensions and of the adapter, in their order.
#[derive(Clone, Default)]
pub struct DropLog(Arc<(Mutex<Seen>, Condvar)>);

impl DropLog {
  fn note(&self, change: impl FnOnce(&mut Seen)) {
    change(&mut self.0 .0.lock().unwrap_or_else(PoisonError::into_inner));
    self.0 .1.notify_all();
  }

  /// Waits until `count` drops have panicked and their panics are caught, and returns what is gone by
  /// then. The last owner of the extensions may be a thread of the system.
  pub fn after(&self, count: usize) -> Vec<Gone> {
    let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
    let seen = self.0 .0.lock().unwrap_or_else(PoisonError::into_inner);
    let seen = self.0 .1.wait_timeout_while(seen, limit, |seen| seen.caught < count);
    seen.unwrap_or_else(PoisonError::into_inner).0.gone.clone()
  }

  fn panic_after(&self, gone: Gone) -> ! {
    self.note(|seen| seen.gone.push(gone));
    panic_any(DropPanic(self.clone()))
  }
}

/// The panic of a drop. Whoever catches it lets go of it.
struct DropPanic(DropLog);

impl Drop for DropPanic {
  fn drop(&mut self) {
    self.0.note(|seen| seen.caught += 1);
  }
}

/// An extension that looks for another one and then panics as it is dropped.
pub struct PanickingExtension {
  number: usize,
  system: WeakActorSystem,
  log: DropLog,
}

impl PanickingExtension {
  /// Returns whether the map of the extensions is locked. The lock tells a thread that takes it twice,
  /// and a system that is gone fails the call in another way.
  fn finds_the_map_locked(&self) -> bool {
    let missing = PanickingExtensionId::new(0, &self.log);
    let found = catch_unwind(AssertUnwindSafe(|| self.system.extension(&missing).is_ok()));
    found.is_err_and(|payload| payload.downcast_ref::<String>().is_some_and(|text| text.contains("re-entrant lock")))
  }
}

impl Extension for PanickingExtension {}

impl Drop for PanickingExtension {
  fn drop(&mut self) {
    let under_lock = self.finds_the_map_locked();
    self.log.panic_after(Gone::Extension { number: self.number, under_lock });
  }
}

/// The id of one extension. Each number is an id of its own.
pub struct PanickingExtensionId {
  name: String,
  number: usize,
  refused: bool,
  log: DropLog,
}

impl PanickingExtensionId {
  pub fn new(number: usize, log: &DropLog) -> Self {
    Self { name: number.to_string(), number, refused: false, log: log.clone() }
  }

  /// An id that fails because its extension asks for it too early.
  pub fn refused(number: usize, log: &DropLog) -> Self {
    Self { refused: true, ..Self::new(number, log) }
  }

  /// The failure of a refused id.
  pub fn failure() -> ExtensionError {
    ExtensionError::new("TestException", "asked for while it is created")
  }
}

impl ExtensionId for PanickingExtensionId {
  type Ext = PanickingExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<PanickingExtension, ExtensionError> {
    if self.refused {
      assert_eq!(system.extension(self).err(), Some(Self::failure()));
    }
    Ok(PanickingExtension { number: self.number, system: system.downgrade(), log: self.log.clone() })
  }

  fn instance_name(&self) -> &str {
    &self.name
  }

  fn fail_on_creation_access(&self) -> Option<ExtensionError> {
    self.refused.then(Self::failure)
  }
}

/// An adapter that panics as it is dropped, as the typed layer would install it.
pub struct PanickingAdapter(DropLog);

impl PanickingAdapter {
  /// Gives an adapter to `system`, which keeps it.
  pub fn install(system: &ActorSystem, log: &DropLog) {
    let log = log.clone();
    assert!(system.cached_adapter(|_view| Self(log)).is_ok(), "the system has no adapter yet");
  }
}

impl Drop for PanickingAdapter {
  fn drop(&mut self) {
    self.0.panic_after(Gone::Adapter);
  }
}
