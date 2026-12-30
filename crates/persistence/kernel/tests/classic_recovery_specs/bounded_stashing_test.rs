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

//! `persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorBoundedStashingSpec.scala`.

use std::num::NonZeroUsize;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dead_letter::DeadLetter,
    dispatch_settings::{CapacityLimit, DispatchSettings, MailboxDefinition},
    setup::ActorSystemSetup,
    supervision::{ActorError, GuardianSupervisorStrategy, SupervisorStrategy},
  },
  event::EventClass,
  message::Message,
};
use fraktor_persistence_kernel::classic::{
  CommandContext, EventsourcedActor, InternalStashOverflowStrategy, PersistentActorBehavior, RecoveryContext,
  RecoveryEvent,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::{
  fixture::{expect, single_expect, GetState},
  stepping_journal::{stepping_setup, Stepper, STEPPING_JOURNAL},
};

const CAPACITY: usize = 10;

#[derive(Clone, Debug, PartialEq)]
struct Cmd(String);

type Events = Vec<String>;

/// The number of a command is its text.
fn cmd(number: usize) -> Cmd {
  Cmd(number.to_string())
}

struct StashOverflowStrategyFromConfigPersistentActor {
  events: Events,
}

impl StashOverflowStrategyFromConfigPersistentActor {
  fn update_state(&mut self, event: &Message) {
    self.events.push(event.downcast_ref::<String>().expect("an event").clone());
  }
}

impl PersistentActorBehavior for StashOverflowStrategyFromConfigPersistentActor {
  fn persistence_id(&self) -> &str {
    "bounded-stashing"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    if let RecoveryEvent::Event(event) = event {
      self.update_state(&event.payload);
    }
    Ok(())
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    if message.is::<GetState>() {
      context.sender().tell(self.events.clone(), context.self_ref());
    } else if let Some(Cmd(data)) = message.downcast_ref::<Cmd>() {
      context.persist(Message::new(data.clone()), |this, _, event| {
        this.update_state(&event);
        Ok(())
      })?;
    }
    Ok(())
  }
}

/// A spec whose persistent actor persists "a" and stashes what follows.
struct BoundedStashing {
  spec: FraktorSpec,
  probe: TestProbe,
  journal: Stepper,
  actor: ActorRef,
}

impl BoundedStashing {
  /// `templateConfig` with `internal-stash-overflow-strategy`, and the first lines of each case.
  fn with(strategy: InternalStashOverflowStrategy) -> Self {
    let capacity = NonZeroUsize::new(CAPACITY).map(CapacityLimit::Limited);
    let mut mailboxes = DispatchSettings::new();
    mailboxes.define_mailbox("pekko.actor.default-mailbox", MailboxDefinition::new(None, capacity));
    let setup = ActorSystemSetup::empty()
      .with_setup(mailboxes)
      .with_setup(GuardianSupervisorStrategy::new(SupervisorStrategy::stopping_strategy))
      .with_setup(stepping_setup().with_default_internal_stash_overflow_strategy(strategy));
    let mut spec = FraktorSpec::with_setup("SteppingInMemPersistentActorBoundedStashingSpec", setup);
    let mut probe = TestProbe::new(spec.system_mut());
    spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<DeadLetter>());
    let create = || StashOverflowStrategyFromConfigPersistentActor { events: Events::new() };
    let actor = spec.system_mut().actor_of(EventsourcedActor::props(create));
    let mut journal = Stepper::of(&mut spec, STEPPING_JOURNAL);

    // The initial read of the highest sequence number.
    journal.step();
    // Make sure that the actor has fully started.
    probe.send(&actor, GetState);
    expect(&mut probe, &Events::new());

    // The barrier for the stash.
    probe.send(&actor, Cmd("a".into()));
    Self { spec, probe, journal, actor }
  }

  fn send(&self, numbers: impl IntoIterator<Item = usize>) {
    numbers.into_iter().for_each(|number| self.probe.send(&self.actor, cmd(number)));
  }

  fn expect_dead_letter(&mut self, number: usize) {
    let dead = self.probe.expect_msg_type_within::<DeadLetter>(single_expect());
    assert_eq!(dead.message().downcast_ref::<Cmd>(), Some(&cmd(number)));
    assert_eq!(dead.sender(), &self.probe.ref_handle(), "the sender of {number}");
    assert_eq!(dead.recipient(), &self.actor, "the recipient of {number}");
  }

  /// Lets the writes of "a" and of the stashed commands end, and expects their events.
  fn expect_stashed_events(&mut self) {
    for _ in 0..=CAPACITY {
      self.journal.step();
    }
    self.probe.send(&self.actor, GetState);
    let events: Events = ["a".to_string()].into_iter().chain((1..=CAPACITY).map(|n| n.to_string())).collect();
    expect(&mut self.probe, &events);
  }
}

impl Drop for BoundedStashing {
  fn drop(&mut self) {
    self.spec.system().event_stream().unsubscribe(Some(self.probe.ref_handle()), EventClass::of::<DeadLetter>());
  }
}

// Stashing with ThrowOverflowExceptionStrategy in a persistence actor should: throws stash overflow exception
#[test]
fn throws_stash_overflow_exception() {
  let mut stashing = BoundedStashing::with(InternalStashOverflowStrategy::ThrowOverflowException);
  // The internal stash overflows.
  stashing.send(1..=CAPACITY + 1);

  // The actor stops, and all stashed messages go to dead letters. The message that overflows is lost.
  for number in 1..=CAPACITY {
    stashing.expect_dead_letter(number);
  }

  // Another message to the dead actor goes to dead letters.
  stashing.send([CAPACITY + 2]);
  stashing.expect_dead_letter(CAPACITY + 2);
}

// Stashing with DiscardToDeadLetterStrategy in a persistence actor should: discard to deadletter
#[test]
fn discard_to_deadletter() {
  let mut stashing = BoundedStashing::with(InternalStashOverflowStrategy::DiscardToDeadLetter);
  // The internal stash overflows after 10.
  stashing.send(1..=2 * CAPACITY);
  for number in CAPACITY + 1..=2 * CAPACITY {
    stashing.expect_dead_letter(number);
  }
  stashing.expect_stashed_events();
}

// Stashing with DiscardToDeadLetterStrategy in a persistence actor should: reply to request with custom message
#[test]
fn reply_to_request_with_custom_message() {
  let reply = InternalStashOverflowStrategy::ReplyTo(Message::new("RejectToStash"));
  let mut stashing = BoundedStashing::with(reply);
  // The internal stash overflows after 10.
  stashing.send(1..=2 * CAPACITY);
  for _ in CAPACITY + 1..=2 * CAPACITY {
    expect(&mut stashing.probe, &"RejectToStash");
  }
  stashing.expect_stashed_events();
}
