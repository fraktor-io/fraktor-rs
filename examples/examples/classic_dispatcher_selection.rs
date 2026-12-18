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

//! Choose a classic child's dispatcher with `Props::with_dispatcher` and compare the workers that
//! handle its messages.
//!
//! Teaches:
//! - Naming a dispatcher in code with `Props::with_dispatcher`, and registering the executor behind
//!   that name with `Dispatchers::with_executor`
//! - A classic child created without a dispatcher name runs on the default dispatcher, even when
//!   its parent runs on another one (Pekko's `Props.dispatcher` falls back to the default
//!   dispatcher id)
//! - Naming `DEFAULT_DISPATCHER_ID` explicitly selects the same default dispatcher
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/dispatcher/DispatcherDocSpec.scala:362-366`
//!   (`#defining-dispatcher-in-code`)
//! - `actor/src/main/scala/org/apache/pekko/actor/Props.scala:159-161` (`Props.dispatcher` default)
//!
//! Each dispatcher gets one worker thread, so equal thread identities mean the same dispatcher.
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_dispatcher_selection`

use std::{io, num::NonZeroUsize, sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_examples::{classic_dispatcher_selection::observe_dispatcher_selection, run_example};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

fn main() -> io::Result<()> {
  let workers = observe_dispatcher_selection(
    Arc::new(ChannelBoundary::new()),
    Arc::new(CondvarSignalFactory),
    Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN)),
    TestTimeFactor::from_env().dilated(Duration::from_secs(3)),
  )
  .map_err(io::Error::other)?;

  run_example(|out| {
    let default = workers["system-default"];
    let parent = workers["parent"];
    writeln!(out, "parent (my-dispatcher) and system default use different workers: {}", parent != default)?;
    writeln!(out, "implicit default uses the system default worker: {}", workers["implicit-default"] == default)?;
    writeln!(out, "explicit default uses the system default worker: {}", workers["explicit-default"] == default)?;
    writeln!(out, "my-dispatcher child uses the parent worker: {}", workers["from-config"] == parent)
  })
}
