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

//! `persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliveryFailureSpec.scala`, with
//! the journal of `persistence/src/test/scala/org/apache/pekko/persistence/journal/chaos/ChaosJournal.scala`.

use std::{collections::BTreeSet, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath, actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props, Terminated,
  },
  message::Message,
  serialization::setup::SerializationSetup,
};
use fraktor_actor_port::execution_host;
use fraktor_persistence_kernel::classic::{
  AtLeastOnceDeliveryConfig, CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback};
use fraktor_persistence_testkit::{fault::JournalFault, memory::InMemoryJournal};
use fraktor_testkit::test_kit::TestProbe;
use serde::{Deserialize, Serialize};

use crate::fixture::{DeliverySpec, JsonSerializer, TestError};

const LIVE_PROCESSING_FAILURE_RATE: f64 = 0.3;
const REPLAY_PROCESSING_FAILURE_RATE: f64 = 0.1;
const CONFIRM_FAILURE_RATE: f64 = 0.3;
const WRITE_FAILURE_RATE: f64 = 0.3;
const REPLAY_FAILURE_RATE: f64 = 0.25;
const READ_HIGHEST_FAILURE_RATE: f64 = 0.1;

const NUM_MESSAGES: usize = 10;

struct Start;

#[derive(Clone, Debug)]
struct Done {
  by: String,
  ints: Vec<usize>,
}

struct Ack(usize);

#[derive(Clone, Copy)]
struct Msg {
  delivery_id: u64,
  i: usize,
}

struct Confirm {
  delivery_id: u64,
  i: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
enum Evt {
  MsgSent(usize),
  MsgConfirmed { delivery_id: u64, i: usize },
}

fn random_below(bound: usize) -> usize {
  let bound = u64::try_from(bound).expect("a small bound");
  usize::try_from(execution_host().random_u64() % bound).expect("less than the bound")
}

fn should_fail(rate: f64) -> bool {
  const STEPS: usize = 1_000_000;
  (random_below(STEPS) as f64) < rate * STEPS as f64
}

/// The journal fails at random. The events survive it, as those of `ChaosJournalMessages` do.
#[derive(Clone, Default)]
struct ChaosJournal(InMemoryJournal);

impl JournalPort for ChaosJournal {
  type DeleteFuture<'a> = <InMemoryJournal as JournalPort>::DeleteFuture<'a>;
  type HighestSeqNrFuture<'a> = <InMemoryJournal as JournalPort>::HighestSeqNrFuture<'a>;
  type ReplayFuture<'a> = <InMemoryJournal as JournalPort>::ReplayFuture<'a>;
  type WriteFuture<'a> = <InMemoryJournal as JournalPort>::WriteFuture<'a>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    if should_fail(WRITE_FAILURE_RATE) {
      self.0.inject_fault(JournalFault::WriteFail(JournalError::Unavailable("write failed".into())));
    }
    self.0.write_messages(batches)
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    if should_fail(REPLAY_FAILURE_RATE) {
      let prefix_len = random_below(self.0.raw_record_count(persistence_id) + 1);
      let cause = JournalError::Unavailable(format!("recovery failed after replaying {prefix_len} events").into());
      self.0.inject_fault(JournalFault::ReplayFailAfter { prefix_len, cause });
    }
    self.0.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback)
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    if should_fail(READ_HIGHEST_FAILURE_RATE) {
      let cause = JournalError::Unavailable("recovery failed when reading highest sequence number".into());
      self.0.inject_fault(JournalFault::ReadHighestFail(cause));
    }
    self.0.read_highest_sequence_nr(persistence_id, from_sequence_nr)
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    self.0.delete_messages_to(persistence_id, to_sequence_nr)
  }
}

/// `ChaosSupport`.
struct Received {
  probe: ActorRef,
  state: Vec<usize>,
}

impl Received {
  fn new(probe: ActorRef) -> Self {
    Self { probe, state: Vec::new() }
  }

  fn add(&mut self, i: usize, own: ActorRef) {
    self.state.push(i);
    if self.state.len() == NUM_MESSAGES {
      let by = own.path().to_string_without_address();
      self.probe.tell(Done { by, ints: self.state.clone() }, own);
    }
  }
}

struct ChaosSender {
  destination: ActorPath,
  received: Received,
}

impl PersistentActorBehavior for ChaosSender {
  fn persistence_id(&self) -> &str {
    "chaosSender"
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(AtLeastOnceDeliveryConfig { redeliver_interval: Duration::from_millis(500), ..defaults })
  }

  fn receive_recover(
    &mut self,
    context: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    let RecoveryEvent::Event(event) = event else {
      return Ok(());
    };
    let event = event.payload.downcast_ref::<Evt>().expect("an event of the sender");
    match *event {
      | Evt::MsgSent(i) => {
        self.received.add(i, context.self_ref());
        context.deliver(self.destination.clone(), |delivery_id| Message::new(Msg { delivery_id, i }))?;
      },
      | Evt::MsgConfirmed { delivery_id, .. } => {
        context.confirm_delivery(delivery_id);
      },
    }
    if should_fail(REPLAY_PROCESSING_FAILURE_RATE) {
      return Err(TestError(format!("replay failed at event {event:?}")).into());
    }
    Ok(())
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    if let Some(&i) = message.downcast_ref::<usize>() {
      if self.received.state.contains(&i) {
        context.sender().tell(Ack(i), context.self_ref());
        return Ok(());
      }
      return context.persist(Message::new(Evt::MsgSent(i)), move |this, context, _| {
        this.received.add(i, context.self_ref());
        context.deliver(this.destination.clone(), |delivery_id| Message::new(Msg { delivery_id, i }))?;
        context.sender().tell(Ack(i), context.self_ref());
        if should_fail(LIVE_PROCESSING_FAILURE_RATE) {
          return Err(TestError(format!("failed at payload {i}")).into());
        }
        Ok(())
      });
    }
    if let Some(&Confirm { delivery_id, i }) = message.downcast_ref() {
      return context.persist(Message::new(Evt::MsgConfirmed { delivery_id, i }), move |_, context, _| {
        context.confirm_delivery(delivery_id);
        Ok(())
      });
    }
    Ok(())
  }
}

struct ChaosDestination(Received);

impl Actor for ChaosDestination {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(&Msg { delivery_id, i }) = message.downcast_ref() else {
      return Ok(());
    };
    if should_fail(CONFIRM_FAILURE_RATE) {
      return Ok(());
    }
    if !self.0.state.contains(&i) {
      self.0.add(i, context.self_ref());
    }
    context.sender().tell(Confirm { delivery_id, i }, context.self_ref());
    Ok(())
  }
}

struct ChaosApp {
  probe: ActorRef,
  destination: Option<ActorRef>,
  sender: Option<ActorRef>,
  acks: BTreeSet<usize>,
}

impl ChaosApp {
  fn props(probe: ActorRef) -> Props {
    Props::new(move || Self { probe: probe.clone(), destination: None, sender: None, acks: BTreeSet::new() })
  }

  fn create_sender(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let (destination, probe) = (self.destination.as_ref().expect("the destination").path(), self.probe.clone());
    let props = EventsourcedActor::props(move || ChaosSender {
      destination: destination.clone(),
      received: Received::new(probe.clone()),
    });
    let sender = context.actor_of(props, "sender")?;
    context.watch(&sender)?;
    self.sender = Some(sender);
    Ok(())
  }

  fn send_unacknowledged(&self, context: &ActorContext<'_>) {
    let sender = self.sender.as_ref().expect("the sender");
    for i in (1..=NUM_MESSAGES).filter(|i| !self.acks.contains(i)) {
      sender.tell(i, context.self_ref());
    }
  }
}

impl Actor for ChaosApp {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let probe = self.probe.clone();
    let props = Props::new(move || ChaosDestination(Received::new(probe.clone())));
    self.destination = Some(context.actor_of(props, "destination")?);
    self.create_sender(context)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Start>() {
      self.send_unacknowledged(context);
    } else if let Some(&Ack(i)) = message.downcast_ref() {
      self.acks.insert(i);
    } else if message.is::<Terminated>() {
      // The sender stops when its recovery or a write fails.
      self.create_sender(context)?;
      self.send_unacknowledged(context);
    }
    Ok(())
  }
}

/// `expectDone` of the actor at `path`. A sender that recovers reports again, so the original may take
/// two reports of the sender for those of the sender and the destination.
fn expect_done(test_actor: &mut TestProbe, path: &str) {
  let max = Duration::from_secs(u64::try_from(NUM_MESSAGES).expect("a small number"));
  loop {
    let Done { by, mut ints } = test_actor.expect_msg_type_within(max);
    ints.sort_unstable();
    assert_eq!(ints, (1..=NUM_MESSAGES).collect::<Vec<_>>(), "{by}");
    if by == path {
      return;
    }
  }
}

/// `AtLeastOnceDelivery must tolerate and recover from random failures`
/// (`AtLeastOnceDeliveryFailureSpec.scala:189-197`).
#[test]
fn tolerate_and_recover_from_random_failures() {
  let types = SerializationSetup::new(|cx| {
    let event = cx.types().register::<Evt>("example.ChaosEvt");
    vec![JsonSerializer::<Evt>::details("chaos", 5_193, event)]
  });
  let mut spec = DeliverySpec::new("AtLeastOnceDeliveryFailureSpec", ChaosJournal::default(), types);
  let mut test_actor = spec.probe();
  let app = ChaosApp::props(test_actor.ref_handle());
  let app = spec.system.actor_of_named(app, "chaosApp").expect("the first app");
  app.tell(Start, app.no_sender());
  expect_done(&mut test_actor, "/user/chaosApp/sender");
  expect_done(&mut test_actor, "/user/chaosApp/destination");

  // The recovery of a new instance has the same outcome.
  let app = ChaosApp::props(test_actor.ref_handle());
  spec.system.actor_of_named(app, "chaosApp2").expect("the second app");
  expect_done(&mut test_actor, "/user/chaosApp2/sender");
  spec.stop();
}
