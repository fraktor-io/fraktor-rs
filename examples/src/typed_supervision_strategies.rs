// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Counter actor and supervision strategies of the typed supervision strategies example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/supervision/SupervisionCompileOnly.scala`
//! (`#restart`, `#resume`, `#restart-limit`, `#multiple`, `#wrap`, `#top-level`).

mod command;

use std::{io, num::TryFromIntError, time::Duration};

pub use command::Command;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, SupervisorStrategy};

/// Counts up from `count`.
///
/// [`Command::Increment`] with a negative amount fails with [`TryFromIntError`], and
/// [`Command::Fail`] fails with [`io::Error`].
#[must_use]
pub fn counter(count: u64) -> Behavior<Command> {
  Behaviors::try_receive_message(move |command| match command {
    | Command::Increment(amount) => {
      let amount = u64::try_from(amount)?;
      let next = count.checked_add(amount).ok_or_else(|| io::Error::other("counter overflow"))?;
      Ok(counter(next))
    },
    | Command::Read(reply_to) => {
      reply_to.tell(count);
      Ok(Behaviors::same())
    },
    | Command::Fail => Err(io::Error::other("counter interrupted").into()),
  })
}

/// Restarts the counter from `1` on [`io::Error`] and stops it on [`TryFromIntError`]
/// (`#restart`, `#multiple`).
#[must_use]
pub fn restarting_counter() -> Behavior<Command> {
  Behaviors::supervise(counter(1))
    .on_failure::<io::Error>(SupervisorStrategy::restart())
    .on_failure::<TryFromIntError>(SupervisorStrategy::stop())
}

/// Keeps the counter's state on [`io::Error`] (`#resume`).
#[must_use]
pub fn resuming_counter() -> Behavior<Command> {
  Behaviors::supervise(counter(1)).on_failure::<io::Error>(SupervisorStrategy::resume())
}

/// Restarts the counter on [`io::Error`] at most twice within `window`, then stops it
/// (`#restart-limit`).
#[must_use]
pub fn limited_counter(window: Duration) -> Behavior<Command> {
  Behaviors::supervise(counter(1)).on_failure::<io::Error>(SupervisorStrategy::restart().with_limit(2, window))
}
