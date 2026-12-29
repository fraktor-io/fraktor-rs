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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/MailboxSelectorTest.java`.
//!
//! Upstream only compiles three calls of the selector factories. The port
//! spawns an actor with each selector and observes how many messages its
//! mailbox holds.

mod support {
  mod dispatching;
  #[expect(dead_code, reason = "the module also defines the unbounded mailbox of other specs")]
  mod mailbox_fill;

  pub(crate) use dispatching::{dispatchers, setup, thread_name};
  pub(crate) use mailbox_fill::{assert_mailbox_holds, define_non_blocking_bounded_mailbox};
}

use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_typed_kernel::props::MailboxSelector;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use support::{assert_mailbox_holds, define_non_blocking_bounded_mailbox, dispatchers, setup};

const SOME_PATH: &str = "somepath";

// `def`, `bounded` and `conf` (MailboxSelectorTest.java:20-22).
#[test]
fn mailbox_factories_are_accessible() {
  let def = MailboxSelector::default_mailbox();
  let bounded = MailboxSelector::bounded(1000);
  let conf = MailboxSelector::from_config(SOME_PATH);

  let mut settings = DispatchSettings::new();
  define_non_blocking_bounded_mailbox(&mut settings, SOME_PATH, 4);
  let mut kit = ActorTestKit::with_setup("MailboxSelectorTest", setup(dispatchers()).with_setup(settings));

  assert_mailbox_holds(&kit, def, 2000, 2000);
  assert_mailbox_holds(&kit, bounded, 1002, 1000);
  assert_mailbox_holds(&kit, conf, 6, 4);
  kit.shutdown_test_kit();
}
