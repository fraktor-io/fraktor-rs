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
//! (`#spawn-dispatcher`). This example covers the implicit default, explicit
//! default, same-as-parent, and named selectors.
//! It gives each dispatcher one worker and compares thread identities.
//!
//! Run with `cargo run -p fraktor-examples --example typed_dispatcher_selection`.

use std::{io, num::NonZeroUsize, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_examples::{run_example, typed_props::observe_dispatcher_selection};
use fraktor_testkit_typed::TestKitSettings;

fn main() -> io::Result<()> {
  let workers = observe_dispatcher_selection(
    Arc::new(ChannelBoundary::new()),
    Arc::new(CondvarSignalFactory),
    Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN)),
    TestKitSettings::new().default_timeout(),
  )
  .map_err(io::Error::other)?;

  run_example(|out| {
    let default = workers["system-default"];
    let parent = workers["parent"];
    writeln!(out, "parent and system default use different workers: {}", parent != default)?;
    writeln!(out, "implicit default uses the system default worker: {}", workers["implicit-default"] == default)?;
    writeln!(out, "explicit default uses the system default worker: {}", workers["explicit-default"] == default)?;
    writeln!(out, "same as parent uses the parent worker: {}", workers["same-as-parent"] == parent)?;
    writeln!(out, "named dispatcher uses the parent worker: {}", workers["from-config"] == parent)
  })
}
