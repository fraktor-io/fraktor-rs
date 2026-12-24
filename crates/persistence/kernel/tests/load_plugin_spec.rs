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

//! Port of Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/LoadPluginSpec.scala`.
//!
//! Both cases are ported here. The journal of the original keeps its messages
//! in memory; no case looks at them, so a plain actor stands for it.

use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props},
  event::EventClass,
  message::Message,
};
use fraktor_persistence_kernel::extension::{Persistence, PersistenceSetup, PluginSettings};
use fraktor_testkit::fraktorspec::FraktorSpec;

const INMEM: &str = "pekko.persistence.journal.inmem";

struct GetConfig;

/// Answers with the property that only this plugin knows.
struct JournalWithConfig {
  extra_property: i32,
}

impl Actor for JournalWithConfig {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<GetConfig>().is_some() {
      let sender = context.sender();
      sender.tell(self.extra_property, context.self_ref());
    }
    Ok(())
  }
}

#[derive(Clone, Debug, PartialEq)]
struct Started(String);

/// Tells the event stream that it was created.
struct JournalWithStartupNotification;

impl Actor for JournalWithStartupNotification {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn spec() -> FraktorSpec {
  let setup = PersistenceSetup::new()
    .with_default_journal(INMEM)
    .with_plugin(INMEM, PluginSettings::new(|_, _| Ok(Props::new(|| JournalWithConfig { extra_property: 17 }))))
    .with_plugin(
      "test-plugin",
      PluginSettings::new(|_, config_path| {
        let started = Started(config_path.into());
        Ok(Props::with_context(move |context| {
          context.event_stream().expect("the system runs").publish(started.clone());
          JournalWithStartupNotification
        }))
      }),
    );
  FraktorSpec::with_setup("LoadPluginSpec", ActorSystemSetup::empty().with_setup(setup))
}

// A journal must: be created with plugin config
#[test]
fn a_journal_is_created_with_plugin_config() {
  let mut spec = spec();
  let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
  let journal = persistence.journal_for(INMEM).expect("the journal");
  journal.tell(GetConfig, spec.test_actor());
  assert_eq!(spec.expect_msg_type::<i32>(), 17);
}

// A journal must: not be created via eventAdapter
#[test]
fn a_journal_is_not_created_via_event_adapter() {
  let mut spec = spec();
  spec.system().event_stream().subscribe(Some(spec.test_actor()), EventClass::of::<Started>());
  let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
  persistence.adapters_for("test-plugin").expect("the adapters");
  let max = spec.test_kit_settings().expect_no_message_default_timeout();
  spec.test_kit_mut().expect_no_message(max);
  persistence.journal_for("test-plugin").expect("the journal");
  assert_eq!(spec.expect_msg_type::<Started>(), Started("test-plugin".into()));
}
