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
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Programmatic setups an actor system is created with.

mod actor_protocol;
mod actor_system_setup;
mod bootstrap_setup;
mod clock_setup;
mod scheduler_setup;

pub use actor_protocol::ActorProtocol;
pub use actor_system_setup::ActorSystemSetup;
pub use bootstrap_setup::BootstrapSetup;
pub use clock_setup::ClockSetup;
pub use scheduler_setup::SchedulerSetup;

use core::any::Any;
use core::fmt;

use crate::kernel::dispatch::Dispatchers;
use crate::kernel::runtime_setup::RuntimeSource;
use crate::kernel::sync::{arc_dyn, Arc};

/// A setup part that can be put inside an [`ActorSystemSetup`].
///
/// Mirrors `org.apache.pekko.actor.setup.Setup`. The concrete type of a setup
/// is its key: an [`ActorSystemSetup`] holds at most one value of each type.
/// No setup is mandatory, so a system created without one uses its defaults.
///
/// A setup is part of the configuration the system's
/// [`Settings`](crate::kernel::actor::actor_system::configuration::Settings) render, and its
/// `Debug` form is how it appears there.
pub trait Setup: Any + Send + Sync + fmt::Debug {
  /// Returns a setup holding this setup and `other`, which replaces this one
  /// when both have the same concrete type.
  ///
  /// Mirrors `Setup.and`, which allows `a and b and c` together with
  /// [`ActorSystemSetup::and`].
  fn and<S: Setup>(self, other: S) -> ActorSystemSetup
  where
    Self: Sized,
  {
    let setups: [Arc<dyn Setup>; 2] = [arc_dyn(self, |setup| setup), arc_dyn(other, |setup| setup)];
    ActorSystemSetup::from_setups(setups)
  }

  /// Returns the dispatchers that the module of this setup brings along, or
  /// `None` when it brings none, which is the default.
  ///
  /// They stand for the dispatcher sections of the module's `reference.conf`,
  /// which Pekko merges into the configuration before it builds its `Dispatchers`
  /// (`ActorSystem.scala:857`). A system adds them to its own [`Dispatchers`] when
  /// it starts, and whatever the application defines there or in its
  /// [`DispatchSettings`](crate::kernel::actor::dispatch_settings::DispatchSettings)
  /// goes ahead, setting by setting. Two modules should not define the same dispatcher: which of them
  /// goes ahead is not specified.
  fn default_dispatchers(&self) -> Option<Dispatchers> {
    None
  }

  /// Returns the runtime that this setup chooses for the system, or `None` when
  /// it chooses none, which is the default.
  ///
  /// An [`ActorSystemSetup`] holds at most one setup that chooses a runtime:
  /// adding a second one removes the first, whatever their types are.
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    None
  }
}
