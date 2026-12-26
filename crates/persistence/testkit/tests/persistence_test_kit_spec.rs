// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Apache Pekko v2.0.0
//! `persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/
//! CommonTestKitTests.scala` and `MultipleJournalsSpec.scala` exercising the actor-backed
//! [`PersistenceTestKit`].

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
};
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::PersistenceSetup,
  journal::protocol::{DeleteMessagesFailure, DeleteMessagesSuccess},
};
use fraktor_persistence_testkit::{
  dilated,
  kit::{
    JournalOperation, PersistenceTestKit, PersistenceTestKitPlugin, PersistenceTestKitSettings, ProcessingPolicy,
    ProcessingResult, TestKitError,
  },
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

struct Cmd(String);
struct DeleteAll;

struct EchoPersistentActor {
  pid: String,
  journal_id: String,
  recovered: Vec<String>,
  reply_to: Option<ActorRef>,
}

impl PersistentActorBehavior for EchoPersistentActor {
  fn persistence_id(&self) -> &str {
    &self.pid
  }

  fn journal_plugin_id(&self) -> &str {
    &self.journal_id
  }

  fn receive_recover(
    &mut self,
    _ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::Event(repr) => {
        if let Some(text) = repr.payload.downcast_ref::<String>() {
          self.recovered.push(text.clone());
        }
      },
      | RecoveryEvent::RecoveryCompleted => {
        if let Some(target) = &self.reply_to {
          target.tell(self.recovered.clone(), target.no_sender());
        }
      },
      | RecoveryEvent::SnapshotOffer(_) => {},
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(Cmd(text)) = message.downcast_ref::<Cmd>() {
      let event = text.clone();
      ctx.persist(Message::new(event), |actor, _ctx, persisted| {
        if let Some(text) = persisted.downcast_ref::<String>() {
          actor.recovered.push(text.clone());
        }
        Ok(())
      })?;
    } else if message.downcast_ref::<DeleteAll>().is_some() {
      ctx.delete_messages(ctx.last_sequence_nr());
    } else if let Some(success) = message.downcast_ref::<DeleteMessagesSuccess>() {
      if let Some(target) = &self.reply_to {
        target.tell(*success, ctx.self_ref());
      }
    } else if let Some(failure) = message.downcast_ref::<DeleteMessagesFailure>() {
      if let Some(target) = &self.reply_to {
        target.tell(failure.clone(), ctx.self_ref());
      }
    }
    Ok(())
  }
}

fn spec_with_testkit(name: &str) -> (FraktorSpec, PersistenceTestKit) {
  let setup = PersistenceTestKitPlugin::persistence_setup();
  let spec = FraktorSpec::with_setup(name, ActorSystemSetup::empty().with_setup(setup));
  let settings = PersistenceTestKitSettings::new().with_assert_timeout(Duration::from_millis(300));
  let kit = PersistenceTestKit::with_settings(spec.system(), settings).expect("persistence testkit");
  (spec, kit)
}

fn spawn_actor(spec: &mut FraktorSpec, pid: &str, reply_to: Option<ActorRef>) -> ActorRef {
  let pid = pid.to_owned();
  spec.system_mut().actor_of(EventsourcedActor::props(move || EchoPersistentActor {
    pid: pid.clone(),
    journal_id: String::new(),
    recovered: Vec::new(),
    reply_to: reply_to.clone(),
  }))
}

#[test]
fn expect_next_persisted_type_and_receive_persisted_in_order() {
  let (mut spec, mut kit) = spec_with_testkit("ExpectNextPersisted");
  let pid = "pid-expect-1";
  let actor = spawn_actor(&mut spec, pid, None);

  actor.tell(Cmd("e1".into()), spec.test_actor());
  actor.tell(Cmd("e2".into()), spec.test_actor());
  actor.tell(Cmd("e3".into()), spec.test_actor());
  actor.tell(Cmd("e4".into()), spec.test_actor());

  assert_eq!(kit.expect_next_persisted(pid, "e1".to_string()), "e1");
  // Mismatched expectation panics without consuming the cursor.
  assert!(catch_unwind(AssertUnwindSafe(|| {
    kit.expect_next_persisted_with_timeout(pid, "wrong".to_string(), Duration::from_millis(80));
  }))
  .is_err());
  assert_eq!(kit.expect_next_persisted_type::<String>(pid), "e2");

  // Asking for wrong type panics without consuming the cursor.
  assert!(catch_unwind(AssertUnwindSafe(|| {
    kit.expect_next_persisted_type_with_timeout::<i32>(pid, Duration::from_millis(80));
  }))
  .is_err());

  let batch: Vec<String> = kit.receive_persisted(pid, 2);
  assert_eq!(batch, vec!["e3".to_string(), "e4".to_string()]);
  kit.expect_nothing_persisted_with_timeout(pid, Duration::from_millis(80));
}

#[test]
fn reject_next_persisted_stacks_and_keeps_actor_alive() {
  let (mut spec, mut kit) = spec_with_testkit("RejectNextPersisted");
  let pid = "pid-reject-1";
  let actor = spawn_actor(&mut spec, pid, None);

  // Consecutive calls stack (`CommonTestKitTests.scala:163-185`).
  kit.reject_next_persisted();
  kit.reject_next_persisted();

  actor.tell(Cmd("e1".into()), spec.test_actor());
  kit.expect_nothing_persisted_with_timeout(pid, Duration::from_millis(80));

  actor.tell(Cmd("e2".into()), spec.test_actor());
  kit.expect_nothing_persisted_with_timeout(pid, Duration::from_millis(80));

  actor.tell(Cmd("e3".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted(pid, "e3".to_string()), "e3");
}

#[test]
fn fail_next_persisted_stops_actor_and_stacks() {
  let (mut spec, mut kit) = spec_with_testkit("FailNextPersisted");
  let pid = "pid-fail-1";

  kit.fail_next_persisted();
  kit.fail_next_persisted();

  let a = spawn_actor(&mut spec, pid, None);
  let mut watcher = TestProbe::new(spec.system_mut());
  watcher.watch(&a);
  a.tell(Cmd("e1".into()), spec.test_actor());
  assert_eq!(watcher.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &a);

  let b = spawn_actor(&mut spec, pid, None);
  watcher.watch(&b);
  b.tell(Cmd("e2".into()), spec.test_actor());
  assert_eq!(watcher.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &b);

  let c = spawn_actor(&mut spec, pid, None);
  c.tell(Cmd("e3".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted(pid, "e3".to_string()), "e3");
}

#[test]
fn persist_for_recovery_persisted_in_storage_and_fail_next_read() {
  let (mut spec, mut kit) = spec_with_testkit("RecoveryAndReadFail");
  let pid = "pid-rec-1";
  let preload = vec![Message::new("p1".to_string()), Message::new("p2".to_string())];
  kit.persist_for_recovery(pid, preload);

  let stored: Vec<String> = kit
    .persisted_in_storage(pid)
    .into_iter()
    .map(|msg| msg.downcast_ref::<String>().expect("string").clone())
    .collect();
  assert_eq!(stored, vec!["p1".to_string(), "p2".to_string()]);

  // Failing a different persistence id does not affect `pid`.
  kit.fail_next_read_for("other-pid");
  let mut probe = TestProbe::new(spec.system_mut());
  let _ok_actor = spawn_actor(&mut spec, pid, Some(probe.ref_handle()));
  assert_eq!(probe.expect_msg_type::<Vec<String>>(), vec!["p1".to_string(), "p2".to_string()]);

  // Failing `pid` terminates the recovering actor.
  kit.reset_policy();
  kit.fail_next_read_for(pid);
  let failing = spawn_actor(&mut spec, pid, Some(probe.ref_handle()));
  probe.watch(&failing);
  assert_eq!(probe.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &failing);
}

#[test]
fn fail_next_delete_and_custom_policy_work() {
  struct AllowOnlyMagic;
  impl ProcessingPolicy<JournalOperation> for AllowOnlyMagic {
    fn try_process(&self, _persistence_id: &str, op: &JournalOperation) -> ProcessingResult {
      match op {
        | JournalOperation::WriteEvents(events) => {
          if events.iter().any(|e| e.downcast_ref::<String>().is_some_and(|s| s == "magic")) {
            ProcessingResult::Success
          } else {
            ProcessingResult::StorageFailure(TestKitError::custom("BOOM!"))
          }
        },
        | _ => ProcessingResult::Success,
      }
    }
  }

  let (mut spec, mut kit) = spec_with_testkit("DeleteAndCustomPolicy");
  let pid = "pid-del-1";
  kit.persist_for_recovery(pid, vec![Message::new("e1".to_string())]);

  let mut probe = TestProbe::new(spec.system_mut());
  let actor = spawn_actor(&mut spec, pid, Some(probe.ref_handle()));
  assert_eq!(probe.expect_msg_type::<Vec<String>>(), vec!["e1".to_string()]);

  kit.fail_next_delete_with(TestKitError::custom("del-boom"));
  actor.tell(DeleteAll, spec.test_actor());
  let failure = probe.expect_msg_type::<DeleteMessagesFailure>();
  assert!(failure.cause.to_string().contains("del-boom"));

  actor.tell(DeleteAll, spec.test_actor());
  let success = probe.expect_msg_type::<DeleteMessagesSuccess>();
  assert_eq!(success.to_sequence_nr, 1);

  // Custom policy fails non-"magic" writes and passes "magic".
  kit.with_policy(Arc::new(AllowOnlyMagic));
  let a = spawn_actor(&mut spec, "pid-pol", None);
  probe.watch(&a);
  a.tell(Cmd("nope".into()), spec.test_actor());
  assert_eq!(probe.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &a);

  let b = spawn_actor(&mut spec, "pid-pol", None);
  b.tell(Cmd("magic".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted("pid-pol", "magic".to_string()), "magic");
  kit.reset_policy();
}

#[test]
fn clear_operations_and_multiple_journals_are_isolated() {
  let setup = PersistenceSetup::new()
    .with_plugin("journal-a", PersistenceTestKitPlugin::plugin_settings())
    .with_plugin("journal-b", PersistenceTestKitPlugin::plugin_settings())
    .with_default_journal("journal-a");
  let mut spec = FraktorSpec::with_setup("MultipleJournals", ActorSystemSetup::empty().with_setup(setup));
  let settings = PersistenceTestKitSettings::new().with_assert_timeout(Duration::from_millis(300));
  let mut kit_a = PersistenceTestKit::with_plugin_id(spec.system(), "journal-a", settings).expect("kit a");
  let mut kit_b = PersistenceTestKit::with_plugin_id(spec.system(), "journal-b", settings).expect("kit b");

  let actor_a = spec.system_mut().actor_of(EventsourcedActor::props(|| EchoPersistentActor {
    pid: "shared-pid".into(),
    journal_id: "journal-a".into(),
    recovered: Vec::new(),
    reply_to: None,
  }));
  let actor_b = spec.system_mut().actor_of(EventsourcedActor::props(|| EchoPersistentActor {
    pid: "shared-pid".into(),
    journal_id: "journal-b".into(),
    recovered: Vec::new(),
    reply_to: None,
  }));

  actor_a.tell(Cmd("from-a".into()), spec.test_actor());
  actor_b.tell(Cmd("from-b".into()), spec.test_actor());

  assert_eq!(kit_a.expect_next_persisted("shared-pid", "from-a".to_string()), "from-a");
  assert_eq!(kit_b.expect_next_persisted("shared-pid", "from-b".to_string()), "from-b");

  // Clear preserving sequence numbers empties storage while keeping sequence numbers advancing.
  kit_a.clear_by_persistence_id_preserving_seq_numbers("shared-pid");
  assert!(kit_a.persisted_in_storage("shared-pid").is_empty());
  assert_eq!(kit_b.persisted_in_storage("shared-pid").len(), 1);
  kit_b.clear_all();
  assert!(kit_b.persisted_in_storage("shared-pid").is_empty());
}

#[test]
fn empty_plugin_id_observes_the_default_journal() {
  let (mut spec, _) = spec_with_testkit("EmptyJournalPluginId");
  let settings = PersistenceTestKitSettings::new().with_assert_timeout(Duration::from_millis(300));
  let mut kit = PersistenceTestKit::with_plugin_id(spec.system(), "", settings).expect("default journal kit");
  let actor = spawn_actor(&mut spec, "pid-default-journal", None);

  actor.tell(Cmd("e1".into()), spec.test_actor());

  assert_eq!(kit.expect_next_persisted("pid-default-journal", "e1".to_string()), "e1");
}

/// Pekko asks only the policy that was added last. The one below it takes over again when the
/// count of the last one is used up (`ProcessingPolicy.scala:68,75,93-130`, `TestOps.scala:44-48,87-91`).
#[test]
fn an_operation_the_last_policy_does_not_match_bypasses_the_earlier_policy() {
  let (mut spec, mut kit) = spec_with_testkit("StackedPolicies");
  let pid = "pid-stacked";
  let actor = spawn_actor(&mut spec, pid, None);
  kit.fail_next_persisted();
  kit.fail_next_read_for("other-pid");

  actor.tell(Cmd("e1".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted(pid, "e1".to_string()), "e1");

  let mut watcher = TestProbe::new(spec.system_mut());
  let other = spawn_actor(&mut spec, "other-pid", None);
  watcher.watch(&other);
  assert_eq!(watcher.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &other);

  watcher.watch(&actor);
  actor.tell(Cmd("e2".into()), spec.test_actor());
  assert_eq!(watcher.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &actor);
}
