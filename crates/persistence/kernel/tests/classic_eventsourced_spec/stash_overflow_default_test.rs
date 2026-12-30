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

//! The configured default of the internal stash overflow strategy reaches a persistent actor
//! that does not choose one (`Persistence.scala:124-125,255-261`, `Eventsourced.scala:222-235`).
//! The capacity comes from the mailbox, the dispatcher, or the default mailbox of the actor
//! (`Stash.scala:150-151`, `Mailboxes.scala:314-321`).

use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{CapacityLimit, DispatchSettings, MailboxDefinition};

use super::*;

struct DefaultOverflowActor;

impl PersistentActorBehavior for DefaultOverflowActor {
  fn persistence_id(&self) -> &str {
    "default-overflow"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, _: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

const DEFAULT_MAILBOX: &str = "pekko.actor.default-mailbox";
const DEFAULT_DISPATCHER: &str = "pekko.actor.default-dispatcher";

fn holds(count: usize) -> MailboxDefinition {
  MailboxDefinition::new(None, Some(CapacityLimit::from_count(count)))
}

/// Sends three commands before the recovery ends, and returns the answers of the overflow strategy.
fn overflow_replies(mailboxes: DispatchSettings, configure: impl FnOnce(Props) -> Props) -> Vec<String> {
  deployed_overflow_replies(mailboxes, DeploymentSection::empty(), configure)
}

/// As [`overflow_replies`], with a deployment for the path of the actor.
fn deployed_overflow_replies(
  mailboxes: DispatchSettings,
  deployment: DeploymentSection,
  configure: impl FnOnce(Props) -> Props,
) -> Vec<String> {
  let deployer = Deployer::from_sections([("/persistent".to_string(), deployment)]).expect("the deployment is valid");
  let journal = MemJournal::default();
  let persistence_setup = PersistenceSetup::new()
    .with_plugin(
      JOURNAL,
      PluginSettings::new(move |_, _| {
        let journal = journal.clone();
        Ok(AsyncWriteJournal::props(move || journal.clone()))
      }),
    )
    .with_default_journal(JOURNAL)
    .with_default_internal_stash_overflow_strategy(InternalStashOverflowStrategy::ReplyTo(Message::new(
      "busy".to_string(),
    )));
  let setup = ActorSystemSetup::empty()
    .with_setup(mailboxes)
    .with_setup(deployer)
    .with_setup(persistence_setup)
    .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
  let mut system =
    ActorSystem::with_setup("StashOverflowDefault", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
  let replies = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&replies);
  let sender = system.actor_of(Props::new(move || Recorder(Arc::clone(&recorded))));
  let actor = system
    .actor_of_named(configure(EventsourcedActor::props(|| DefaultOverflowActor)), "persistent")
    .expect("the actor starts");

  for command in ["first", "second", "third"] {
    actor.tell(command.to_string(), sender.clone());
  }
  system.run_until_idle();

  let replies = replies.lock().expect("replies").clone();
  replies
}

fn busy(count: usize) -> Vec<String> {
  vec!["busy".to_string(); count]
}

#[test]
fn configured_default_answers_a_stash_overflow() {
  let mut mailboxes = DispatchSettings::new();
  mailboxes.define_mailbox(DEFAULT_MAILBOX, holds(1));
  assert_eq!(overflow_replies(mailboxes, |props| props), busy(2));
}

#[test]
fn without_a_capacity_the_internal_stash_has_no_bound() {
  assert_eq!(overflow_replies(DispatchSettings::new(), |props| props), busy(0));
}

#[test]
fn the_dispatcher_goes_ahead_of_the_default_mailbox() {
  let mut mailboxes = DispatchSettings::new();
  mailboxes.define_mailbox(DEFAULT_MAILBOX, holds(1)).define_dispatcher("own-dispatcher", holds(2));
  assert_eq!(overflow_replies(mailboxes, |props| props.with_dispatcher("own-dispatcher")), busy(1));
}

#[test]
fn the_mailbox_goes_ahead_of_the_dispatcher() {
  let mut mailboxes = DispatchSettings::new();
  mailboxes.define_dispatcher("own-dispatcher", holds(1)).define_mailbox("own-mailbox", holds(2));
  let configure = |props: Props| props.with_dispatcher("own-dispatcher").with_mailbox("own-mailbox");
  assert_eq!(overflow_replies(mailboxes, configure), busy(1));
}

#[test]
fn an_alias_of_a_dispatcher_without_a_capacity_leaves_the_default_mailbox() {
  let mut mailboxes = DispatchSettings::new();
  mailboxes.define_mailbox(DEFAULT_MAILBOX, holds(1)).alias_dispatcher("alias", DEFAULT_DISPATCHER);
  assert_eq!(overflow_replies(mailboxes, |props| props.with_dispatcher("alias")), busy(2));
}

#[test]
fn a_deployed_mailbox_goes_ahead_of_the_mailbox_of_the_props() {
  let mut mailboxes = DispatchSettings::new();
  mailboxes.define_mailbox("own-mailbox", holds(1)).define_mailbox("deployed-mailbox", holds(2));
  let deployment = DeploymentSection { mailbox: "deployed-mailbox".to_string().into(), ..DeploymentSection::empty() };
  assert_eq!(deployed_overflow_replies(mailboxes, deployment, |props| props.with_mailbox("own-mailbox")), busy(1));
}

#[test]
fn a_deployed_dispatcher_same_as_parent_sets_the_capacity_of_the_parents_dispatcher() {
  let mut mailboxes = DispatchSettings::new();
  mailboxes.define_mailbox(DEFAULT_MAILBOX, holds(1)).define_dispatcher(DEFAULT_DISPATCHER, holds(2));
  let deployment = DeploymentSection { dispatcher: "..".to_string().into(), ..DeploymentSection::empty() };
  assert_eq!(deployed_overflow_replies(mailboxes, deployment, |props| props), busy(1));
}
