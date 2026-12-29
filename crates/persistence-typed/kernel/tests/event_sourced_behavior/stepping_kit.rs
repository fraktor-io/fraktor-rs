// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Drives the journal of `SteppingInmemJournal.scala` from a typed test kit.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, setup::ActorSystemSetup};
use fraktor_actor_typed_kernel::{adapter::typed::TypedActorRefOps, behavior::Behaviors};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::JournalSettings,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use super::stepping_journal::{SteppingJournal, Token, TokenConsumed};

const PLUGIN: &str = "stepping-inmem";

/// Starts a system whose default journal waits for a token before each operation.
pub(crate) fn stepping_test_kit(name: &str, journal: JournalSettings) -> ActorTestKit {
  let journal = PluginSettings::new(|_, _| Ok(SteppingJournal::props())).with_journal(journal);
  let persistence = PersistenceSetup::new().with_plugin(PLUGIN, journal).with_default_journal(PLUGIN);
  ActorTestKit::with_setup(name, ActorSystemSetup::empty().with_setup(persistence))
}

/// `SteppingInmemJournal.getRef`.
pub(crate) fn stepping_journal(kit: &ActorTestKit) -> ActorRef {
  let persistence = Persistence::get(&kit.system().classic().downgrade()).expect("the extension");
  persistence.journal_for(PLUGIN).expect("the journal")
}

/// Lets the journal do one operation, and waits for its end (`SteppingInmemJournal.step`).
pub(crate) fn step(kit: &ActorTestKit, journal: &ActorRef) {
  let consumed = kit.create_test_probe();
  let done = consumed.actor_ref().clone();
  // The journal answers with a classic message, which the reference of a probe does not take.
  let consumer = kit.spawn(Behaviors::receive_message(move |TokenConsumed| {
    done.tell(());
    Behaviors::stopped()
  }));
  journal.tell(Token, consumer.to_classic().expect("a classic reference"));
  consumed.receive_message_within(Duration::from_secs(10));
}
