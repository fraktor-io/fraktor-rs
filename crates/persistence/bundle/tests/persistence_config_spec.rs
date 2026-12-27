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

//! End-to-end HOCON `fraktor.persistence.*` integration tests against a real [`ActorSystem`]
//! covering plugin fallback resolution, `explicitSetupWins`, and `RuntimePluginConfig` (#1029,
//! #2800).

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_config_kernel::Config;
use fraktor_persistence::config::{PersistenceSetupConfigExt, PersistenceSetupOverrides, PluginConfigResolver};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  classic::{
    AtLeastOnceDeliveryConfig, CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext,
    RecoveryEvent,
  },
  delivery::DeliveryError,
  extension::{Persistence, PersistenceSetup},
  journal::{
    protocol::{AtomicWrite, PersistentEnvelope, ReplayMessages, ReplayResponse, WriteMessages, WriteResponse},
    AsyncWriteJournal,
  },
  snapshot::{
    protocol::{LoadSnapshot, LoadSnapshotResult, SaveSnapshot, SaveSnapshotSuccess, SnapshotMetadata},
    SnapshotStore,
  },
};
use fraktor_persistence_port::snapshot::SnapshotSelection;
use fraktor_persistence_testkit::memory::{InMemoryJournal, InMemorySnapshotStore};
use fraktor_testkit::test_kit::TestProbe;

fn system_with_persistence(name: &str, persistence: PersistenceSetup) -> ActorSystem {
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn hocon_configured_plugins_wire_into_actor_system_and_preserve_explicit_setup_precedence() {
  let hocon = Config::parse_str(
    r#"
    fraktor.persistence {
      max-concurrent-recoveries = 20
      journal.plugin = "hocon.journal"
      snapshot-store.plugin = "hocon.snapshot"
      at-least-once-delivery.redeliver-interval = 3s
    }
    hocon.journal {
      replay-batch-size = 128
      recovery-event-timeout = 12s
    }
    hocon.snapshot {
      snapshot-is-optional = true
      only-one-snapshot = true
    }
    "#,
  )
  .expect("parse hocon");

  let journal_settings = PluginConfigResolver::journal_plugin_settings(&hocon, "hocon.journal", None, |_, _| {
    Ok(AsyncWriteJournal::props(InMemoryJournal::new))
  })
  .expect("journal plugin settings");
  let snapshot_settings =
    PluginConfigResolver::snapshot_store_plugin_settings(&hocon, "hocon.snapshot", None, |_, _| {
      Ok(SnapshotStore::props(InMemorySnapshotStore::new))
    })
    .expect("snapshot plugin settings");

  // Explicit setup overrides win over HOCON config (explicitSetupWins).
  let overrides = PersistenceSetupOverrides::new()
    .with_max_concurrent_recoveries(8)
    .with_plugin("hocon.journal", journal_settings)
    .with_plugin("hocon.snapshot", snapshot_settings);

  let setup = PersistenceSetup::from_config_with_overrides(&hocon, &overrides).expect("build setup");
  let mut system = system_with_persistence("HoconPersistence", setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");

  assert_eq!(persistence.max_concurrent_recoveries(), 8);
  assert_eq!(persistence.settings().at_least_once_delivery().redeliver_interval, Duration::from_secs(3));
  assert_eq!(persistence.journal_settings_for("").expect("journal settings").replay_batch_size(), 128);
  assert_eq!(
    persistence.journal_settings_for("").expect("journal settings").recovery_event_timeout(),
    Duration::from_secs(12)
  );
  assert!(persistence.snapshot_store_settings_for("").expect("snapshot settings").snapshot_is_optional());
  assert!(persistence.snapshot_store_settings_for("").expect("snapshot settings").only_one_snapshot());

  let journal = persistence.journal_for("").expect("default journal actor");
  let snapshot_store = persistence.snapshot_store_for("").expect("default snapshot actor");
  let mut probe = TestProbe::new(&mut system);

  let repr = PersistentRepr {
    persistence_id: "hocon-entity-1".into(),
    sequence_nr: 1,
    writer_uuid: "w1".into(),
    timestamp_millis: 0,
    manifest: Default::default(),
    tags: Vec::new(),
    deleted: false,
    payload: Message::new("event-1".to_string()),
    sender: None,
  };
  let batch = AtomicWrite::new(vec![Arc::new(repr)]).expect("atomic write");
  journal.tell(
    WriteMessages {
      messages: vec![PersistentEnvelope::Atomic(batch)],
      persistent_actor: probe.ref_handle(),
      actor_instance_id: 1,
      bypass_circuit_breaker: false,
    },
    probe.ref_handle(),
  );
  assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessagesSuccessful));
  assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessageSuccess { .. }));

  journal.tell(
    ReplayMessages {
      from_sequence_nr: 1,
      to_sequence_nr: u64::MAX,
      max: u64::MAX,
      persistence_id: "hocon-entity-1".into(),
      persistent_actor: probe.ref_handle(),
    },
    probe.ref_handle(),
  );
  assert!(matches!(probe.expect_msg_type::<ReplayResponse>(), ReplayResponse::ReplayedMessage(_)));
  assert!(matches!(
    probe.expect_msg_type::<ReplayResponse>(),
    ReplayResponse::RecoverySuccess { highest_sequence_nr: 1 }
  ));

  snapshot_store.tell(
    SaveSnapshot {
      metadata: SnapshotMetadata { persistence_id: "hocon-entity-1".into(), sequence_nr: 1, timestamp_millis: 5 },
      snapshot: Message::new("snap-1".to_string()),
    },
    probe.ref_handle(),
  );
  assert_eq!(probe.expect_msg_type::<SaveSnapshotSuccess>().metadata.sequence_nr, 1);

  snapshot_store.tell(
    LoadSnapshot {
      persistence_id: "hocon-entity-1".into(),
      criteria: SnapshotSelection::latest(),
      to_sequence_nr: u64::MAX,
    },
    probe.ref_handle(),
  );
  let loaded = probe.expect_msg_type::<LoadSnapshotResult>();
  assert_eq!(loaded.snapshot.expect("snapshot").metadata.sequence_nr, 1);

  system.terminate();
}

#[test]
fn runtime_hocon_config_overrides_system_plugin_section() {
  // The runtime section wins over the system section, and that over journal-plugin-fallback.
  for (in_system, in_runtime, expected) in [
    ("", "", 30),
    ("recovery-event-timeout = 20s", "", 20),
    ("", "recovery-event-timeout = 3s", 3),
    ("recovery-event-timeout = 20s", "recovery-event-timeout = 3s", 3),
  ] {
    let system_hocon =
      Config::parse_str(&format!("rt.journal {{\n replay-batch-size = 500\n {in_system}\n}}")).expect("parse system");
    let runtime_hocon = Config::parse_str(&format!("rt.journal {{\n {in_runtime}\n}}")).expect("parse runtime");
    let runtime_settings =
      PluginConfigResolver::journal_plugin_settings(&system_hocon, "rt.journal", Some(&runtime_hocon), |_, _| {
        Ok(AsyncWriteJournal::props(InMemoryJournal::new))
      })
      .expect("runtime journal settings");

    let system = system_with_persistence("RuntimeHocon", PersistenceSetup::new());
    let persistence = Persistence::get(&system.downgrade()).expect("persistence");
    let resolved =
      persistence.journal_settings_for_with_config("rt.journal", Some(&runtime_settings)).expect("resolved");
    assert_eq!(resolved.replay_batch_size(), 500);
    assert_eq!(resolved.recovery_event_timeout(), Duration::from_secs(expected));
    system.terminate();
  }
}

struct DeliveringActor {
  own_maximum: Option<u64>,
  destination: ActorPath,
}

impl PersistentActorBehavior for DeliveringActor {
  fn persistence_id(&self) -> &str {
    "hocon-delivery"
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    let max_unconfirmed_messages = self.own_maximum.unwrap_or(defaults.max_unconfirmed_messages);
    Some(AtLeastOnceDeliveryConfig { max_unconfirmed_messages, ..defaults })
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  /// Delivers until the maximum refuses a message, and answers with that maximum.
  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    for _ in 0..10 {
      if let Err(DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed }) =
        ctx.deliver(self.destination.clone(), Message::new)
      {
        ctx.sender().tell((max_unconfirmed, ctx.number_of_unconfirmed()), ctx.self_ref());
        return Ok(());
      }
    }
    ctx.sender().tell((u64::MAX, ctx.number_of_unconfirmed()), ctx.self_ref());
    Ok(())
  }
}

/// `AtLeastOnceDelivery.scala:228-241`: the configuration gives the default, the actor may override it.
#[test]
fn hocon_delivery_settings_reach_a_persistent_actor_that_does_not_override_them() {
  let hocon = Config::parse_str(
    r#"
    fraktor.persistence {
      journal.plugin = "hocon.journal"
      at-least-once-delivery.max-unconfirmed-messages = 2
    }
    hocon.journal {}
    "#,
  )
  .expect("parse hocon");
  for (own_maximum, expected) in [(None, 2_u64), (Some(4), 4)] {
    let journal = PluginConfigResolver::journal_plugin_settings(&hocon, "hocon.journal", None, |_, _| {
      Ok(AsyncWriteJournal::props(InMemoryJournal::new))
    })
    .expect("journal plugin settings");
    let overrides = PersistenceSetupOverrides::new().with_plugin("hocon.journal", journal);
    let setup = PersistenceSetup::from_config_with_overrides(&hocon, &overrides).expect("build setup");
    let mut system = system_with_persistence("HoconDelivery", setup);
    let mut probe = TestProbe::new(&mut system);
    let destination = TestProbe::new(&mut system).ref_handle().path();
    let actor = system
      .actor_of(EventsourcedActor::props(move || DeliveringActor { own_maximum, destination: destination.clone() }));
    actor.tell("fill".to_string(), probe.ref_handle());
    assert_eq!(probe.expect_msg_type::<(u64, u64)>(), (expected, expected));
    system.terminate();
  }
}
