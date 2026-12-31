// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The set of setups an actor system is created with.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::any::{Any, TypeId};
use core::fmt;

use crate::kernel::actor::setup::Setup;
use crate::kernel::dispatch::Dispatchers;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::runtime_setup::RuntimeSource;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "actor_system_setup_test.rs"]
mod tests;

/// An immutable set of [`Setup`] values, at most one of each concrete type.
///
/// Mirrors `org.apache.pekko.actor.setup.ActorSystemSetup`. Pekko keys each
/// setup by its runtime class; the port keys it by the [`TypeId`] of its
/// concrete type. The values are shared, so cloning a setup copies no setup
/// value.
///
/// At most one of them brings a [runtime](Setup::runtime_source). The one that is
/// added last takes the place of the one before, as a setup does with an earlier
/// one of its type.
///
/// The last set that holds a setup drops it. Pekko leaves the setups to the garbage collector,
/// which fails nobody (`ActorSystemSetup.scala:64-86`). So each setup is dropped by itself, and a
/// panic of its `Drop` stays inside.
#[derive(Clone, Default)]
pub struct ActorSystemSetup {
  setups: DropOneByOne<BTreeMap<TypeId, Arc<dyn Setup>>>,
}

impl ActorSystemSetup {
  /// Returns a setup holding no setup values.
  ///
  /// Mirrors `ActorSystemSetup.empty`, and `ActorSystemSetup()` or the Java
  /// `ActorSystemSetup.create()` called with no setups.
  pub fn empty() -> Self {
    Self::default()
  }

  /// Returns a setup holding each of `setups`, keyed by its concrete type.
  ///
  /// Mirrors `ActorSystemSetup(settings*)` and the Java `create(settings*)`.
  /// When two of `setups` have the same concrete type, or both bring a
  /// [runtime](Setup::runtime_source), the later one is kept.
  pub fn from_setups<I>(setups: I) -> Self
  where
    I: IntoIterator<Item = Arc<dyn Setup>>,
  {
    // A setup may panic as it joins the set. Those behind it then go one by one as well.
    let mut given = DropOneByOne(Vec::new());
    given.extend(setups);
    let mut set = Self::empty();
    for setup in given {
      set.insert(Any::type_id(setup.as_ref()), setup);
    }
    set
  }

  /// Returns the setup of concrete type `T`, if this set holds one.
  ///
  /// Mirrors both `get[T]` and the Java `get(Class<T>)`.
  pub fn get<T: Setup>(&self) -> Option<&T> {
    let setup: &dyn Any = self.setups.get(&TypeId::of::<T>())?.as_ref();
    setup.downcast_ref::<T>()
  }

  /// Returns this set with `setup` added, replacing the setup of the same
  /// concrete type if there is one, and the one that brings a
  /// [runtime](Setup::runtime_source) if `setup` brings one as well.
  ///
  /// Mirrors `withSetup`.
  pub fn with_setup<T: Setup>(mut self, setup: T) -> Self {
    self.insert(TypeId::of::<T>(), Arc::from(Box::new(setup) as Box<dyn Setup>));
    self
  }

  /// Adds `setup`, and drops each setup that it replaces by itself.
  ///
  /// `setup` joins first. So the set owns it when the code of the user runs, and drops it with
  /// care if that code panics.
  fn insert(&mut self, key: TypeId, setup: Arc<dyn Setup>) {
    ignore_unwind(|| drop(self.setups.insert(key, setup)));
    if self.setups.get(&key).is_some_and(|added| added.runtime_source().is_some()) {
      let replaced = self.setups.extract_if(.., |held, setup| *held != key && setup.runtime_source().is_some());
      replaced.for_each(|(_, setup)| ignore_unwind(|| drop(setup)));
    }
  }

  /// Returns this set with `setup` added, as [`with_setup`](Self::with_setup)
  /// does.
  ///
  /// Mirrors `and`, the alias for `withSetup` that allows `a and b and c`.
  pub fn and<T: Setup>(self, setup: T) -> Self {
    self.with_setup(setup)
  }

  /// Returns this set with the [`Setup::default_dispatchers`] of its setups added
  /// to its [`Dispatchers`], whose own definitions go ahead. A set whose setups
  /// bring no dispatchers stays as it is.
  pub(crate) fn with_module_dispatchers(self) -> Self {
    let Some(defaults) =
      self.iter().filter_map(Setup::default_dispatchers).reduce(|merged, next| merged.with_fallback(&next))
    else {
      return self;
    };
    let own = self.get::<Dispatchers>().cloned().unwrap_or_default();
    self.with_setup(own.with_fallback(&defaults))
  }

  /// Returns the runtime that a setup of this set brings, if one does.
  pub fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    self.iter().find_map(Setup::runtime_source)
  }

  /// Returns the setups this set holds.
  pub(crate) fn iter(&self) -> impl Iterator<Item = &dyn Setup> {
    self.setups.values().map(|setup| setup.as_ref())
  }
}

impl<S: Setup> From<S> for ActorSystemSetup {
  /// Returns a set that holds `setup` alone, as `ActorSystemSetup(setup)` does
  /// (`ActorSystemSetup.scala:48-49`).
  fn from(setup: S) -> Self {
    Self::empty().with_setup(setup)
  }
}

impl fmt::Debug for ActorSystemSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("ActorSystemSetup").field("len", &self.setups.len()).finish()
  }
}
