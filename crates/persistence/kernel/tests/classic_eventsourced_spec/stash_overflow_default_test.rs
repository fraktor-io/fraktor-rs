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

#[test]
fn configured_default_answers_a_stash_overflow() {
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
  let mut mailboxes = DispatchSettings::new();
  mailboxes
    .define_mailbox("pekko.actor.default-mailbox", MailboxDefinition::new(None, Some(CapacityLimit::from_count(1))));
  let setup = ActorSystemSetup::empty()
    .with_setup(mailboxes)
    .with_setup(persistence_setup)
    .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
  let mut system =
    ActorSystem::with_setup("StashOverflowDefault", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
  let replies = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&replies);
  let sender = system.actor_of(Props::new(move || Recorder(Arc::clone(&recorded))));
  let actor = system.actor_of(EventsourcedActor::props(|| DefaultOverflowActor));

  // Both commands arrive before the recovery ends: the first fills the stash, the second overflows.
  actor.tell("first".to_string(), sender.clone());
  actor.tell("second".to_string(), sender);
  system.run_until_idle();

  assert_eq!(*replies.lock().expect("replies"), vec!["busy".to_string()]);
}
