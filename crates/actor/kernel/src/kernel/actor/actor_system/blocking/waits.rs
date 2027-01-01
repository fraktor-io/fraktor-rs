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

//! The blocking waits of an actor system: a context that drives the system
//! while it waits, and `close`.

use crate::kernel::actor::actor_system::blocking::{TerminationWaitError, WaitDeadline};
use crate::kernel::actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings;
use crate::kernel::actor::actor_system::ActorSystem;

impl ActorSystem {
  /// Lets the blocking waits of the calling context drive this system.
  ///
  /// The port drives a system from one context at a time, so a ported test
  /// that asks an actor and waits for the reply on its own thread has to run
  /// the system while it waits. After this call, a wait of this context on
  /// the system - `AskFuture::await_result` for an actor of the system,
  /// [`TerminationFuture::await_result`](crate::kernel::actor::actor_system::termination::TerminationFuture::await_result)
  /// for its end - steps the system one
  /// message at a time until it completes or its limit passes. A context that
  /// did not attach only waits, so another context has to drive the system.
  /// While a [`SystemDriver`](crate::kernel::actor::system_driver::SystemDriver)
  /// is attached, every wait only waits, and no driver can attach during a step.
  /// Attaching again from the same context changes nothing.
  pub fn attach_wait_driver(&self) {
    self.when_terminated().wait_drivers().attach(&self.downgrade());
  }

  /// Terminates the system and waits for it to end.
  ///
  /// Mirrors `ActorSystem.close` (`ActorSystem.scala:1137-1141`), the
  /// `AutoCloseable` side of the system: `terminate()`, and then a wait of at
  /// most `pekko.coordinated-shutdown.close-actor-system-timeout` for
  /// `whenTerminated`. The limit is read from the
  /// [`CoordinatedShutdownSettings`] of the system's setup, 60 seconds by
  /// default, and measured on the execution host's wait clock. Once it
  /// returns `Ok`, the future of [`when_terminated`](ActorSystem::when_terminated)
  /// is complete. After a failure of the root guardian that future never
  /// completes, so `close` waits for the whole limit and fails.
  ///
  /// The original's dispatcher threads finish the termination while `close`
  /// waits, and so do those of a system whose runtime
  /// [runs it](crate::kernel::runtime_setup::PreparedBoundary::running_itself).
  /// Elsewhere the wait drives the system itself, one message at a time, so
  /// an end that `terminate()` does not finish, such as one whose termination
  /// hook answers later from another thread, is finished by the wait.
  /// Dropping the system only terminates it, as before.
  ///
  /// # Errors
  ///
  /// Returns [`TerminationWaitError::WaitTimedOut`] when the system has not
  /// ended within the limit, where the original throws `TimeoutException`, and
  /// [`TerminationWaitError::Failed`] when its end failed, where the original
  /// throws that failure.
  pub fn close(&mut self) -> Result<(), TerminationWaitError> {
    let limit = self.setup().get::<CoordinatedShutdownSettings>().map_or_else(
      || CoordinatedShutdownSettings::defaults().close_actor_system_timeout(),
      CoordinatedShutdownSettings::close_actor_system_timeout,
    );
    let future = self.terminate();
    let system = self.downgrade();
    WaitDeadline::after(limit).drive(|| system.step_while_waiting(), || future.is_completed());
    match future.result() {
      | Some(Ok(_)) => Ok(()),
      | Some(Err(failure)) => Err(TerminationWaitError::Failed(failure)),
      | None => Err(TerminationWaitError::WaitTimedOut),
    }
  }
}
