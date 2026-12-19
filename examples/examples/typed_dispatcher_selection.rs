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

//! Choose a typed child's dispatcher and compare the workers that handle its messages.
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/DispatchersDocSpec.scala:58-66`
//! (`#spawn-dispatcher`) and `:72-84` (`#interoperability-with-mailbox`). This example covers the
//! implicit default, explicit default, same-as-parent, and named selectors, and a same-as-parent
//! child that also selects a bounded mailbox of capacity one.
//! It gives each dispatcher one worker and compares thread identities.
//!
//! Run with `cargo run -p fraktor-examples --example typed_dispatcher_selection`.

use std::{io, num::NonZeroUsize, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_examples::{
  run_example,
  typed_props::{observe_dispatcher_selection, observe_dispatcher_with_mailbox},
};
use fraktor_testkit_typed::TestKitSettings;

fn main() -> io::Result<()> {
  let workers = observe_dispatcher_selection(
    Arc::new(ChannelBoundary::new()),
    Arc::new(CondvarSignalFactory),
    Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN)),
    TestKitSettings::new().default_timeout(),
  )
  .map_err(io::Error::other)?;
  let deliveries = observe_dispatcher_with_mailbox(
    Arc::new(ChannelBoundary::new()),
    Arc::new(CondvarSignalFactory),
    Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN)),
    TestKitSettings::new().default_timeout(),
  )
  .map_err(io::Error::other)?;
  let parent_thread = deliveries[0].2;
  let child_deliveries: Vec<_> = deliveries.iter().filter(|(name, ..)| *name == "child").collect();

  run_example(|out| {
    let default = workers["system-default"];
    let parent = workers["parent"];
    writeln!(out, "parent and system default use different workers: {}", parent != default)?;
    writeln!(out, "implicit default uses the system default worker: {}", workers["implicit-default"] == default)?;
    writeln!(out, "explicit default uses the system default worker: {}", workers["explicit-default"] == default)?;
    writeln!(out, "same as parent uses the parent worker: {}", workers["same-as-parent"] == parent)?;
    writeln!(out, "named dispatcher uses the parent worker: {}", workers["from-config"] == parent)?;
    let on_parent_worker = child_deliveries.iter().all(|(_, _, thread)| *thread == parent_thread);
    writeln!(out, "same as parent with your-mailbox uses the parent worker: {on_parent_worker}")?;
    let numbers: Vec<u32> = child_deliveries.iter().map(|(_, number, _)| *number).collect();
    writeln!(out, "same as parent with your-mailbox received {numbers:?} of [1, 2, 3] then [4]")
  })
}
