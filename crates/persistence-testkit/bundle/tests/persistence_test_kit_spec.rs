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
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props},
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
  for received in 0..=3 {
    let pid = format!("pid-expect-{received}");
    let actor = spawn_actor(&mut spec, &pid, None);
    let batch: Vec<String> = (0..received).map(|n| format!("batch-{n}")).collect();
    for event in ["e1", "e2"].into_iter().map(String::from).chain(batch.iter().cloned()) {
      actor.tell(Cmd(event), spec.test_actor());
    }

    assert_eq!(kit.expect_next_persisted(&pid, "e1".to_string()), "e1");
    // Mismatched expectation panics without consuming the cursor.
    assert!(catch_unwind(AssertUnwindSafe(|| {
      kit.expect_next_persisted_with_timeout(&pid, "wrong".to_string(), Duration::from_millis(80));
    }))
    .is_err());
    // Asking for wrong type panics without consuming the cursor.
    assert!(catch_unwind(AssertUnwindSafe(|| {
      kit.expect_next_persisted_type_with_timeout::<i32>(&pid, Duration::from_millis(80));
    }))
    .is_err());
    assert_eq!(kit.expect_next_persisted_type::<String>(&pid), "e2");

    assert_eq!(kit.receive_persisted::<String>(&pid, received), batch);
    kit.expect_nothing_persisted_with_timeout(&pid, Duration::from_millis(80));
  }
}

#[test]
fn reject_next_persisted_stacks_and_keeps_actor_alive() {
  let (mut spec, mut kit) = spec_with_testkit("RejectNextPersisted");
  for rejections in 0..=3 {
    let pid = format!("pid-reject-{rejections}");
    let actor = spawn_actor(&mut spec, &pid, None);

    // Consecutive calls stack (`CommonTestKitTests.scala:163-185`).
    for _ in 0..rejections {
      kit.reject_next_persisted();
    }
    for n in 0..rejections {
      actor.tell(Cmd(format!("rejected-{n}")), spec.test_actor());
      kit.expect_nothing_persisted_with_timeout(&pid, Duration::from_millis(80));
    }

    actor.tell(Cmd("accepted".into()), spec.test_actor());
    assert_eq!(kit.expect_next_persisted(&pid, "accepted".to_string()), "accepted");
  }
}

#[test]
fn fail_next_persisted_stops_actor_and_stacks() {
  let (mut spec, mut kit) = spec_with_testkit("FailNextPersisted");
  let mut watcher = TestProbe::new(spec.system_mut());
  for failures in 0..=3 {
    let pid = format!("pid-fail-{failures}");
    for _ in 0..failures {
      kit.fail_next_persisted();
    }

    for n in 0..failures {
      let failing = spawn_actor(&mut spec, &pid, None);
      watcher.watch(&failing);
      failing.tell(Cmd(format!("failed-{n}")), spec.test_actor());
      assert_eq!(watcher.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &failing);
    }

    let actor = spawn_actor(&mut spec, &pid, None);
    actor.tell(Cmd("stored".into()), spec.test_actor());
    assert_eq!(kit.expect_next_persisted(&pid, "stored".to_string()), "stored");
  }
}

#[test]
fn persist_for_recovery_persisted_in_storage_and_fail_next_read() {
  let (mut spec, mut kit) = spec_with_testkit("RecoveryAndReadFail");
  let mut probe = TestProbe::new(spec.system_mut());
  for preloaded in 0..=3 {
    let pid = format!("pid-rec-{preloaded}");
    let events: Vec<String> = (0..preloaded).map(|n| format!("p{n}")).collect();
    kit.persist_for_recovery(&pid, events.iter().cloned().map(Message::new).collect());

    let stored: Vec<String> = kit
      .persisted_in_storage(&pid)
      .into_iter()
      .map(|msg| msg.downcast_ref::<String>().expect("string").clone())
      .collect();
    assert_eq!(stored, events);

    // Failing a different persistence id does not affect `pid`.
    kit.fail_next_read_for("other-pid");
    let _ok_actor = spawn_actor(&mut spec, &pid, Some(probe.ref_handle()));
    assert_eq!(probe.expect_msg_type::<Vec<String>>(), events);

    // Failing `pid` terminates the recovering actor.
    kit.reset_policy();
    kit.fail_next_read_for(&pid);
    let failing = spawn_actor(&mut spec, &pid, Some(probe.ref_handle()));
    probe.watch(&failing);
    assert_eq!(probe.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &failing);
  }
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
  let mut probe = TestProbe::new(spec.system_mut());
  for failures in 0..=2 {
    let pid = format!("pid-del-{failures}");
    kit.persist_for_recovery(&pid, vec![Message::new("e1".to_string())]);
    let actor = spawn_actor(&mut spec, &pid, Some(probe.ref_handle()));
    assert_eq!(probe.expect_msg_type::<Vec<String>>(), vec!["e1".to_string()]);

    for _ in 0..failures {
      kit.fail_next_delete_with(TestKitError::custom("del-boom"));
    }
    for _ in 0..failures {
      actor.tell(DeleteAll, spec.test_actor());
      assert!(probe.expect_msg_type::<DeleteMessagesFailure>().cause.to_string().contains("del-boom"));
    }
    actor.tell(DeleteAll, spec.test_actor());
    assert_eq!(probe.expect_msg_type::<DeleteMessagesSuccess>().to_sequence_nr, 1);
  }

  // Custom policy fails non-"magic" writes and passes "magic".
  kit.with_policy(Arc::new(AllowOnlyMagic));
  for (event, allowed) in [("nope", false), ("magic", true), ("magic!", false)] {
    let pid = format!("pid-pol-{event}");
    let actor = spawn_actor(&mut spec, &pid, None);
    probe.watch(&actor);
    actor.tell(Cmd(event.into()), spec.test_actor());
    if allowed {
      assert_eq!(kit.expect_next_persisted(&pid, event.to_string()), event);
    } else {
      assert_eq!(probe.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &actor);
      assert!(kit.persisted_in_storage(&pid).is_empty());
    }
  }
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

  let journals = [("journal-a", "from-a"), ("journal-b", "from-b")];
  for (journal_id, event) in journals {
    let actor = spec.system_mut().actor_of(EventsourcedActor::props(move || EchoPersistentActor {
      pid: "shared-pid".into(),
      journal_id: journal_id.into(),
      recovered: Vec::new(),
      reply_to: None,
    }));
    actor.tell(Cmd(event.into()), spec.test_actor());
  }
  assert_eq!(kit_a.expect_next_persisted("shared-pid", "from-a".to_string()), "from-a");
  assert_eq!(kit_b.expect_next_persisted("shared-pid", "from-b".to_string()), "from-b");

  // Each way to clear journal a empties what it names, and leaves journal b alone.
  type Clear = fn(&mut PersistenceTestKit);
  let clears: [(Clear, bool); 4] = [
    (|kit| kit.clear_by_persistence_id("shared-pid"), false),
    (|kit| kit.clear_by_persistence_id_preserving_seq_numbers("shared-pid"), false),
    (PersistenceTestKit::clear_all, true),
    (PersistenceTestKit::clear_all_preserving_seq_numbers, true),
  ];
  for (clear, clears_other_ids) in clears {
    kit_a.clear_all();
    for pid in ["shared-pid", "other-pid"] {
      kit_a.persist_for_recovery(pid, vec![Message::new("stored".to_string())]);
    }
    clear(&mut kit_a);
    assert!(kit_a.persisted_in_storage("shared-pid").is_empty());
    assert_eq!(kit_a.persisted_in_storage("other-pid").is_empty(), clears_other_ids);
    assert_eq!(kit_b.persisted_in_storage("shared-pid").len(), 1);
  }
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

/// A policy for 0 operations refuses none, and it hides the policy below it for good, because
/// only an operation that is counted can use the count up (`ProcessingPolicy.scala:118-128`).
#[test]
fn a_policy_for_no_operation_hides_the_earlier_policy() {
  let (mut spec, mut kit) = spec_with_testkit("PolicyForNothing");
  let pid = "pid-nothing";
  let actor = spawn_actor(&mut spec, pid, None);
  kit.reject_next_persisted();
  kit.reject_next_n_persisted_with(0, TestKitError::ExpectedRejection);

  for event in ["e1", "e2"] {
    actor.tell(Cmd(event.into()), spec.test_actor());
    assert_eq!(kit.expect_next_persisted(pid, event.to_string()), event);
  }
}

/// The position of the next expected event is an index into the stored events, and a deletion
/// does not move it (`TestOps.scala:147-163,325-348`, `TestKitStorage.scala:69-76,158-162`).
#[test]
fn a_deletion_does_not_move_the_position_of_the_next_expected_event() {
  let (mut spec, mut kit) = spec_with_testkit("PositionAfterDelete");
  let mut probe = TestProbe::new(spec.system_mut());
  let pid = "pid-position";
  let actor = spawn_actor(&mut spec, pid, Some(probe.ref_handle()));
  assert_eq!(probe.expect_msg_type::<Vec<String>>(), Vec::<String>::new());
  for event in ["e1", "e2"] {
    actor.tell(Cmd(event.into()), spec.test_actor());
    assert_eq!(kit.expect_next_persisted(pid, event.to_string()), event);
  }
  actor.tell(DeleteAll, spec.test_actor());
  probe.expect_msg_type::<DeleteMessagesSuccess>();

  for event in ["e3", "e4"] {
    actor.tell(Cmd(event.into()), spec.test_actor());
  }
  kit.expect_nothing_persisted_with_timeout(pid, Duration::from_millis(80));
  assert_eq!(kit.persisted_in_storage(pid).len(), 2);
  actor.tell(Cmd("e5".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted(pid, "e5".to_string()), "e5");
}

/// Blocks the thread that runs it, as a logger does that writes a long stack trace.
struct Busy;

impl Actor for Busy {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(time) = message.downcast_ref::<Duration>() {
      thread::sleep(dilated(*time));
    }
    Ok(())
  }
}

/// The actors of Pekko run on threads of their own, so what another actor does takes nothing from
/// the time of the assertion (`TestOps.scala:153-164`, `TestKit.scala:329-358`, #3780).
#[test]
fn the_work_of_another_actor_does_not_use_up_the_time_of_an_expectation() {
  let window = Duration::from_millis(300);
  let setup = ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup());
  let mut spec = FraktorSpec::with_setup("BusyNeighbour", setup);
  let settings = PersistenceTestKitSettings::new().with_assert_timeout(window);
  let mut kit = PersistenceTestKit::with_settings(spec.system(), settings).expect("persistence testkit");
  let busy = spec.system_mut().actor_of(Props::new(|| Busy));

  busy.tell(window * 2, spec.test_actor());
  spawn_actor(&mut spec, "pid-value", None).tell(Cmd("e1".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted("pid-value", "e1".to_string()), "e1");

  busy.tell(window * 2, spec.test_actor());
  spawn_actor(&mut spec, "pid-type", None).tell(Cmd("e1".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted_type::<String>("pid-type"), "e1");

  busy.tell(window * 2, spec.test_actor());
  spawn_actor(&mut spec, "pid-many", None).tell(Cmd("e1".into()), spec.test_actor());
  assert_eq!(kit.receive_persisted::<String>("pid-many", 1), ["e1"]);
}

/// Sends the text to the target after two turns of its own, each asked for by another thread, as
/// the plugins hand their answers over.
struct Relay {
  target: ActorRef,
}

impl Actor for Relay {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&turns) = message.downcast_ref::<u8>() {
      let (relay, target) = (context.self_ref(), self.target.clone());
      thread::spawn(move || {
        thread::sleep(dilated(Duration::from_millis(20)));
        match turns {
          | 0 => target.tell(Cmd("e1".into()), relay),
          | _ => relay.tell(turns - 1, relay.no_sender()),
        }
      });
    }
    Ok(())
  }
}

/// The actors go on while `awaitAssert` sleeps between two looks at the storage, so how often one
/// thread hands over to another costs no interval each (`TestKit.scala:352-353`, #3780).
#[test]
fn the_actors_go_on_between_two_looks_at_the_storage() {
  let setup = ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup());
  let mut spec = FraktorSpec::with_setup("OneInterval", setup);
  let one_interval = PersistenceTestKitSettings::new().with_poll_interval(dilated(Duration::from_secs(3)));
  let mut kit = PersistenceTestKit::with_settings(spec.system(), one_interval).expect("persistence testkit");
  let mut write_through_threads = |pid: &str| {
    let target = spawn_actor(&mut spec, pid, None);
    let relay = spec.system_mut().actor_of(Props::new(move || Relay { target: target.clone() }));
    relay.tell(2_u8, spec.test_actor());
  };

  write_through_threads("pid-value");
  assert_eq!(kit.expect_next_persisted("pid-value", "e1".to_string()), "e1");
  write_through_threads("pid-many");
  assert_eq!(kit.receive_persisted::<String>("pid-many", 1), ["e1"]);
}

/// Works for the time it is told and starts again as soon as another thread asks for it, for ever.
struct Restless {
  turns: Arc<AtomicU32>,
}

impl Actor for Restless {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&work) = message.downcast_ref::<Duration>() {
      self.turns.fetch_add(1, Ordering::Relaxed);
      thread::sleep(work);
      let restless = context.self_ref();
      thread::spawn(move || {
        thread::sleep(work / 10);
        restless.tell(work, restless.no_sender());
      });
    }
    Ok(())
  }
}

/// `assertForDuration` ends when its time is up, also in a system that never comes to rest
/// (`TestKit.scala:371-396`).
#[test]
fn an_expectation_ends_in_a_system_that_never_comes_to_rest() {
  const TURNS: u32 = 20;
  let window = Duration::from_millis(400);
  let (mut spec, kit) = spec_with_testkit("Restless");
  let turns = Arc::new(AtomicU32::new(0));
  let counted = Arc::clone(&turns);
  let restless = spec.system_mut().actor_of(Props::new(move || Restless { turns: Arc::clone(&counted) }));
  restless.tell(dilated(window) / TURNS, spec.test_actor());

  kit.expect_nothing_persisted_with_timeout("pid-none", window);

  let turns = turns.load(Ordering::Relaxed);
  assert!(turns <= TURNS + 2, "{turns} turns, each of a {TURNS}th of the time");
}
