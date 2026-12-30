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

//! The configured defaults of at-least-once delivery reach a persistent actor that enables delivery,
//! and the actor may override each of them (`AtLeastOnceDelivery.scala:181-241`).

use fraktor_actor_kernel::kernel::actor::actor_selection::ActorSelection;
use fraktor_persistence_kernel::{classic::UnconfirmedWarning, delivery::DeliveryError};

use super::*;

const SYSTEM_DEFAULTS: AtLeastOnceDeliveryConfig = AtLeastOnceDeliveryConfig {
  redeliver_interval: Duration::from_millis(100),
  redelivery_burst_limit: 1,
  warn_after_number_of_unconfirmed_attempts: 1,
  max_unconfirmed_messages: 2,
};

type Choose = fn(AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig>;

struct Deliver;
struct Fail;

struct DeliveringActor {
  choose: Choose,
  destination: ActorPath,
  log: Arc<Mutex<Vec<String>>>,
}

impl DeliveringActor {
  fn note(&self, entry: String) {
    self.log.lock().expect("log").push(entry);
  }
}

impl PersistentActorBehavior for DeliveringActor {
  fn persistence_id(&self) -> &str {
    "delivery-defaults"
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    (self.choose)(defaults)
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if message.is::<Fail>() {
      return Err(IllegalStateError::new("restart".into()).into());
    }
    if let Some(warning) = message.downcast_ref::<UnconfirmedWarning>() {
      let ids: Vec<u64> = warning.unconfirmed_deliveries.iter().map(|delivery| delivery.delivery_id).collect();
      self.note(format!("warning {ids:?}"));
      if ctx.sender() != ctx.self_ref() {
        self.note("a warning from another sender".to_owned());
      }
    } else if message.is::<Deliver>() {
      let delivered = ctx.deliver(self.destination.clone(), |id| Message::new(format!("m{id}")));
      if let Err(DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed }) = delivered {
        self.note(format!("refused at {max_unconfirmed}"));
      }
    }
    Ok(())
  }
}

/// Delivers three messages, optionally after a restart, lets 50 ms (half of the configured interval)
/// pass twice, and returns what the destination and the actor saw.
fn run(choose: Choose, restart: bool) -> (Vec<String>, Vec<String>) {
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
    .with_at_least_once_delivery(SYSTEM_DEFAULTS);
  let clock = HandClock::default();
  let setup =
    ActorSystemSetup::empty().with_setup(persistence_setup).with_setup(ClockSetup::new(KernelArc::new(clock.clone())));
  let mut system = ActorSystem::with_setup("DeliveryDefaults", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
  let (delivered, log) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
  let (recorded, noted) = (Arc::clone(&delivered), Arc::clone(&log));
  let destination = system.actor_of(Props::new(move || Recorder(Arc::clone(&recorded)))).path();
  let actor = system.actor_of(EventsourcedActor::props(move || DeliveringActor {
    choose,
    destination: destination.clone(),
    log: Arc::clone(&noted),
  }));
  system.run_until_idle();
  if restart {
    actor.tell(Fail, actor.no_sender());
    system.run_until_idle();
  }
  for _ in 0..3 {
    actor.tell(Deliver, actor.no_sender());
  }
  system.run_until_idle();
  for _ in 0..2 {
    clock.0.fetch_add(50, Ordering::SeqCst);
    system.run_until_idle();
  }
  let seen = (delivered.lock().expect("delivered").clone(), log.lock().expect("log").clone());
  seen
}

#[test]
fn configured_defaults_apply_to_an_actor_that_enables_delivery() {
  for restart in [false, true] {
    let (delivered, log) = run(Some, restart);
    // The cap refuses the third message; one interval later the burst limit lets one be sent again.
    assert_eq!(delivered, ["m1", "m2", "m1"], "restart: {restart}");
    assert_eq!(log, ["refused at 2", "warning [1]"], "restart: {restart}");
  }
}

#[test]
fn an_actor_overrides_single_defaults_and_keeps_the_others() {
  let cases: [(Choose, &[&str], &[&str]); 5] = [
    (
      |defaults| Some(AtLeastOnceDeliveryConfig { max_unconfirmed_messages: 3, ..defaults }),
      &["m1", "m2", "m3", "m1"],
      &["warning [1]"],
    ),
    (
      |defaults| Some(AtLeastOnceDeliveryConfig { redeliver_interval: Duration::from_secs(60), ..defaults }),
      &["m1", "m2"],
      &["refused at 2"],
    ),
    (
      |defaults| Some(AtLeastOnceDeliveryConfig { redelivery_burst_limit: 2, ..defaults }),
      &["m1", "m2", "m1", "m2"],
      &["refused at 2", "warning [1, 2]"],
    ),
    (
      |defaults| Some(AtLeastOnceDeliveryConfig { warn_after_number_of_unconfirmed_attempts: 5, ..defaults }),
      &["m1", "m2", "m1"],
      &["refused at 2"],
    ),
    // An actor may ignore the defaults and choose every value itself.
    (|_| Some(AtLeastOnceDeliveryConfig::new()), &["m1", "m2", "m3"], &[]),
  ];
  for (case, (choose, expected_delivered, expected_log)) in cases.into_iter().enumerate() {
    let (delivered, log) = run(choose, false);
    assert_eq!(delivered, expected_delivered, "case {case}");
    assert_eq!(log, expected_log, "case {case}");
  }
}

#[test]
fn configured_defaults_do_not_enable_delivery() {
  let (delivered, log) = run(|_| None, false);
  assert_eq!(delivered, Vec::<String>::new());
  assert_eq!(log, ["refused at 0"; 3]);
}

/// Tries to deliver to each selection and notes the answer.
struct SelectingActor(Arc<Mutex<Vec<String>>>);

impl PersistentActorBehavior for SelectingActor {
  fn persistence_id(&self) -> &str {
    "selecting"
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(defaults)
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    for element in ["a%zz", "a b", "*", "a"] {
      let selection = ActorSelection::from_elements(ctx.self_ref(), [element]);
      let answer = ctx.deliver_to_selection(&selection, Message::new::<u64>);
      let count = ctx.number_of_unconfirmed();
      self.0.lock().expect("log").push(match answer {
        | Ok(()) => format!("{element}: delivered, {count}"),
        | Err(refusal) => format!("{element}: {refusal:?}, {count}"),
      });
    }
    Ok(())
  }
}

/// `AtLeastOnceDelivery.scala:300`: `ActorPath.fromString` throws before a delivery id is taken.
#[test]
fn a_selection_that_is_no_actor_path_is_refused() {
  let journal = MemJournal::default();
  let persistence_setup = PersistenceSetup::new()
    .with_plugin(
      JOURNAL,
      PluginSettings::new(move |_, _| {
        let journal = journal.clone();
        Ok(AsyncWriteJournal::props(move || journal.clone()))
      }),
    )
    .with_default_journal(JOURNAL);
  let setup = ActorSystemSetup::empty()
    .with_setup(persistence_setup)
    .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
  let mut system = ActorSystem::with_setup("Selecting", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
  let log = Arc::new(Mutex::new(Vec::new()));
  let noted = Arc::clone(&log);
  let actor = system.actor_of(EventsourcedActor::props(move || SelectingActor(Arc::clone(&noted))));
  actor.tell(Deliver, actor.no_sender());
  system.run_until_idle();

  let answers = log.lock().expect("log");
  let expected =
    ["a%zz: MalformedSelection, 0", "a b: MalformedSelection, 0", "*: WildcardSelection, 0", "a: delivered, 1"];
  assert_eq!(answers.len(), expected.len());
  for (answer, expected) in answers.iter().zip(expected) {
    assert_eq!(answer, expected);
  }
}
