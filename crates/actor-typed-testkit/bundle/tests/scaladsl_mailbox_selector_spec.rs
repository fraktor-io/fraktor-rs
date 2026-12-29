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

//! Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
//! actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/MailboxSelectorSpec.scala.
//!
//! The original asks the actor's cell for its message queue, checks the
//! queue's class and capacity, and reads the id of the cell's dispatcher. The
//! port observes what the mailbox does instead, with
//! [`assert_mailbox_holds`](crate::support::assert_mailbox_holds), and reads
//! the dispatcher from the name of the thread the actor runs on.

use crate::support::{assert_mailbox_holds, define_non_blocking_bounded_mailbox, dispatchers, setup};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_typed_kernel::props::{DispatcherSelector, MailboxSelector, Props};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const SPECIFIC_MAILBOX: &str = "specific-mailbox";

/// The test kit whose config defines `specific-mailbox`, a
/// `NonBlockingBoundedMailbox` of capacity 4.
fn spec_test_kit() -> ActorTestKit {
  let mut settings = DispatchSettings::new();
  define_non_blocking_bounded_mailbox(&mut settings, SPECIFIC_MAILBOX, 4);
  ActorTestKit::with_setup("MailboxSelectorSpec", setup(dispatchers()).with_setup(settings))
}

// "MailboxSelectorSpec" must "default is unbounded"
// (MailboxSelectorSpec.scala:105-109).
//
// The original checks for a `NodeMessageQueue`, the queue of Pekko's
// unbounded default mailbox. The port checks that the default mailbox holds
// 2000 messages.
#[test]
fn mailbox_selector_spec_must_default_is_unbounded() {
  let mut kit = spec_test_kit();
  assert_mailbox_holds(&kit, Props::empty(), 2000, 2000);
  kit.shutdown_test_kit();
}

// "MailboxSelectorSpec" must "select an specific mailbox from MailboxSelector "
// (MailboxSelectorSpec.scala:111-116).
#[test]
fn mailbox_selector_spec_must_select_an_specific_mailbox_from_mailbox_selector() {
  let mut kit = spec_test_kit();
  assert_mailbox_holds(&kit, MailboxSelector::from_config(SPECIFIC_MAILBOX), 6, 4);
  kit.shutdown_test_kit();
}

// "MailboxSelectorSpec" must "select an specific mailbox from empty Props "
// (MailboxSelectorSpec.scala:118-123).
#[test]
fn mailbox_selector_spec_must_select_an_specific_mailbox_from_empty_props() {
  let mut kit = spec_test_kit();
  assert_mailbox_holds(&kit, Props::empty().with_mailbox_from_config(SPECIFIC_MAILBOX), 6, 4);
  kit.shutdown_test_kit();
}

// "MailboxSelectorSpec" must "select an specific mailbox from DispatcherSelector "
// (MailboxSelectorSpec.scala:125-133).
//
// The original's `DispatcherSelector.blocking().withMailboxFromConfig` is
// `Props::from(DispatcherSelector::blocking()).with_mailbox_from_config`, as
// a selector is `Props` through `From`.
#[test]
fn mailbox_selector_spec_must_select_an_specific_mailbox_from_dispatcher_selector() {
  let mut kit = spec_test_kit();
  let props = Props::from(DispatcherSelector::blocking()).with_mailbox_from_config(SPECIFIC_MAILBOX);
  let thread = assert_mailbox_holds(&kit, props, 6, 4);
  assert!(
    thread.starts_with(&format!("MailboxSelectorSpec-{}", DispatcherSelector::DEFAULT_BLOCKING_IO_DISPATCHER)),
    "unexpected thread: {thread}"
  );
  kit.shutdown_test_kit();
}
