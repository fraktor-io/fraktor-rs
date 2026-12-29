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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/MailboxDocTest.java`.
//!
//! The original loads `mailbox-config-sample.conf`, whose
//! `my-app.my-special-mailbox` is a `SingleConsumerOnlyUnboundedMailbox`. The
//! port defines it in the test kit's `DispatchSettings`, as
//! `mailbox_doc_spec.rs` does. `()` stands for `Done`.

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

use crate::support::define_single_consumer_only_unbounded_mailbox;

const MY_SPECIAL_MAILBOX: &str = "my-app.my-special-mailbox";

/// Spawns an actor that spawns two children on `bounded` and `from_config`,
/// tells a probe, and stops; waits for the probe.
fn starts_children_on(bounded: Props, from_config: Props) {
  let mut settings = DispatchSettings::new();
  define_single_consumer_only_unbounded_mailbox(&mut settings, MY_SPECIAL_MAILBOX);
  let kit = ActorTestKit::with_setup("MailboxDocTest", ActorSystemSetup::empty().with_setup(settings));
  let test_probe = kit.create_test_probe::<()>();
  let done = test_probe.actor_ref().clone();

  let setup: Behavior<()> = Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    let child_behavior: Behavior<String> = Behaviors::empty();
    context.spawn_with_props(child_behavior.clone(), "bounded-mailbox-child", bounded.clone());
    context.spawn_with_props(child_behavior, "from-config-mailbox-child", from_config.clone());
    done.tell(());
    Behaviors::stopped()
  });
  kit.spawn(setup);
  test_probe.receive_message();
}

// `startSomeActorsWithDifferentMailboxes` (MailboxDocTest.java:42-65).
#[test]
fn start_some_actors_with_different_mailboxes() {
  starts_children_on(MailboxSelector::bounded(100).into(), MailboxSelector::from_config(MY_SPECIAL_MAILBOX).into());
}

// `startSomeActorsWithMailboxSelectorInteroperability` (MailboxDocTest.java:67-94).
#[test]
fn start_some_actors_with_mailbox_selector_interoperability() {
  starts_children_on(
    Props::from(MailboxSelector::bounded(100)).with_dispatcher_default(),
    Props::from(MailboxSelector::from_config(MY_SPECIAL_MAILBOX)).with_dispatcher_from_config(DEFAULT_DISPATCHER_ID),
  );
}
