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
//! actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/MailboxDocSpec.scala.
//!
//! The original loads `mailbox-config-sample.conf`, whose
//! `my-app.my-special-mailbox` is a `SingleConsumerOnlyUnboundedMailbox`. The
//! port defines it in the test kit's `DispatchSettings`.

use crate::support::define_single_consumer_only_unbounded_mailbox;
use fraktor_actor_kernel::kernel::{
  actor::{dispatch_settings::DispatchSettings, setup::ActorSystemSetup},
  dispatch::DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::{MailboxSelector, Props},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const MY_SPECIAL_MAILBOX: &str = "my-app.my-special-mailbox";

/// The test kit whose config is `mailbox-config-sample.conf`.
fn spec_test_kit() -> ActorTestKit {
  let mut settings = DispatchSettings::new();
  define_single_consumer_only_unbounded_mailbox(&mut settings, MY_SPECIAL_MAILBOX);
  ActorTestKit::with_setup("MailboxDocSpec", ActorSystemSetup::empty().with_setup(settings))
}

/// Spawns a parent that spawns two children on `bounded` and `from_config`,
/// tells the probe it did, and stops; waits for the probe.
fn spawns_children_on(bounded: Props, from_config: Props) {
  let mut kit = spec_test_kit();
  let probe = kit.create_test_probe::<()>();
  let done = probe.actor_ref().clone();
  let parent: Behavior<()> = Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    let child_behavior: Behavior<String> = Behaviors::empty();
    context.spawn_with_props(child_behavior.clone(), "bounded-mailbox-child", bounded.clone());
    context.spawn_with_props(child_behavior, "from-config-mailbox-child", from_config.clone());
    done.tell(());
    Behaviors::stopped()
  });
  kit.spawn(parent);

  probe.receive_message();
  kit.shutdown_test_kit();
}

// "Specifying mailbox through props" must "work" (MailboxDocSpec.scala:33-50).
#[test]
fn specifying_mailbox_through_props_must_work() {
  spawns_children_on(MailboxSelector::bounded(100).into(), MailboxSelector::from_config(MY_SPECIAL_MAILBOX).into());
}

// "Specifying mailbox through props" must "interoperability with
// DispatcherSelector" (MailboxDocSpec.scala:52-73).
//
// The original's `MailboxSelector.bounded(100).withDispatcherDefault` is
// `Props::from(MailboxSelector::bounded(100)).with_dispatcher_default()`, as a
// selector is `Props` through `From`.
#[test]
fn specifying_mailbox_through_props_must_interoperability_with_dispatcher_selector() {
  spawns_children_on(
    Props::from(MailboxSelector::bounded(100)).with_dispatcher_default(),
    Props::from(MailboxSelector::from_config(MY_SPECIAL_MAILBOX)).with_dispatcher_from_config(DEFAULT_DISPATCHER_ID),
  );
}
