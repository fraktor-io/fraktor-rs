// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Apache Pekko v2.0.0
//! `persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/
//! CommonSnapshotTests.scala` exercising the actor-backed [`SnapshotTestKit`].

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_persistence_domain::event_sourcing::SnapshotSelectionCriteria;
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  snapshot::protocol::{SaveSnapshotFailure, SaveSnapshotSuccess},
};
use fraktor_persistence_testkit::{
  dilated,
  kit::{
    PersistenceTestKitPlugin, PersistenceTestKitSettings, ProcessingPolicy, ProcessingResult, SnapshotMeta,
    SnapshotOperation, SnapshotTestKit, TestKitError,
  },
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

struct SaveSnap(String);
/// Deletes every snapshot.
struct DeleteSnaps;

struct SnapshotActor {
  pid: String,
  state: String,
  reply_to: Option<ActorRef>,
}

impl PersistentActorBehavior for SnapshotActor {
  fn persistence_id(&self) -> &str {
    &self.pid
  }

  fn receive_recover(
    &mut self,
    _ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::SnapshotOffer(selected) => {
        if let Some(text) = selected.snapshot.downcast_ref::<String>() {
          self.state = text.clone();
        }
      },
      | RecoveryEvent::RecoveryCompleted => {
        if let Some(target) = &self.reply_to {
          target.tell(format!("recovered:{}", self.state), target.no_sender());
        }
      },
      | RecoveryEvent::Event(_) => {},
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(SaveSnap(val)) = message.downcast_ref::<SaveSnap>() {
      self.state = val.clone();
      ctx.save_snapshot(Message::new(val.clone()));
    } else if message.downcast_ref::<DeleteSnaps>().is_some() {
      ctx.delete_snapshots(SnapshotSelectionCriteria::LATEST);
    } else if let Some(success) = message.downcast_ref::<SaveSnapshotSuccess>() {
      if let Some(target) = &self.reply_to {
        target.tell(success.clone(), ctx.self_ref());
      }
    } else if let Some(failure) = message.downcast_ref::<SaveSnapshotFailure>() {
      if let Some(target) = &self.reply_to {
        target.tell(failure.clone(), ctx.self_ref());
      }
    }
    Ok(())
  }
}

fn spec_with_snapshot_kit(name: &str) -> (FraktorSpec, SnapshotTestKit) {
  let setup = PersistenceTestKitPlugin::persistence_setup();
  let spec = FraktorSpec::with_setup(name, ActorSystemSetup::empty().with_setup(setup));
  let settings = PersistenceTestKitSettings::new().with_assert_timeout(Duration::from_millis(300));
  let kit = SnapshotTestKit::with_settings(spec.system(), settings).expect("snapshot testkit");
  (spec, kit)
}

fn spawn_actor(spec: &mut FraktorSpec, pid: &str, reply_to: Option<ActorRef>) -> ActorRef {
  let pid = pid.to_owned();
  spec.system_mut().actor_of(EventsourcedActor::props(move || SnapshotActor {
    pid: pid.clone(),
    state: String::new(),
    reply_to: reply_to.clone(),
  }))
}

#[test]
fn snapshot_expect_next_type_and_nothing_persisted() {
  let (mut spec, mut kit) = spec_with_snapshot_kit("SnapshotExpectNext");
  for saved in 0..=3 {
    let pid = format!("snap-pid-{saved}");
    let actor = spawn_actor(&mut spec, &pid, None);
    kit.expect_nothing_persisted_with_timeout(&pid, Duration::from_millis(80));

    for n in 0..saved {
      let snapshot = format!("s{n}");
      actor.tell(SaveSnap(snapshot.clone()), spec.test_actor());
      // Wrong expectation fails without advancing cursor.
      assert!(catch_unwind(AssertUnwindSafe(|| {
        kit.expect_next_persisted_with_timeout(&pid, "wrong".to_string(), Duration::from_millis(80));
      }))
      .is_err());
      if n == 0 {
        assert_eq!(kit.expect_next_persisted(&pid, snapshot.clone()), snapshot);
      } else {
        assert_eq!(kit.expect_next_persisted_type::<String>(&pid), snapshot);
      }
    }
    kit.expect_nothing_persisted_with_timeout(&pid, Duration::from_millis(80));
  }
}

#[test]
fn snapshot_fail_next_persisted_stacks_and_notifies_actor() {
  let (mut spec, mut kit) = spec_with_snapshot_kit("SnapshotFailPersisted");
  let mut probe = TestProbe::new(spec.system_mut());
  for failures in 0..=3 {
    let pid = format!("snap-fail-{failures}");
    for n in 0..failures {
      kit.fail_next_persisted_with(TestKitError::custom(format!("snap-err-{n}")));
    }

    let actor = spawn_actor(&mut spec, &pid, Some(probe.ref_handle()));
    assert_eq!(probe.expect_msg_type::<String>(), "recovered:");

    // The failure that was added last comes first.
    for n in (0..failures).rev() {
      actor.tell(SaveSnap("refused".into()), spec.test_actor());
      assert!(probe.expect_msg_type::<SaveSnapshotFailure>().cause.to_string().contains(&format!("snap-err-{n}")));
    }

    actor.tell(SaveSnap("saved".into()), spec.test_actor());
    let _ok = probe.expect_msg_type::<SaveSnapshotSuccess>();
    assert_eq!(kit.expect_next_persisted(&pid, "saved".to_string()), "saved");
  }
}

#[test]
fn snapshot_persist_for_recovery_fail_read_and_custom_policy() {
  struct AllowOnly777;
  impl ProcessingPolicy<SnapshotOperation> for AllowOnly777 {
    fn try_process(&self, _persistence_id: &str, op: &SnapshotOperation) -> ProcessingResult {
      match op {
        | SnapshotOperation::WriteSnapshot { snapshot, .. } => {
          if snapshot.downcast_ref::<String>().is_some_and(|s| s == "777") {
            ProcessingResult::Success
          } else {
            ProcessingResult::StorageFailure(TestKitError::custom("ONLY_777"))
          }
        },
        | _ => ProcessingResult::Success,
      }
    }
  }

  let (mut spec, mut kit) = spec_with_snapshot_kit("SnapshotRecoveryPolicy");
  let mut probe = TestProbe::new(spec.system_mut());
  for preloaded in 1..=3_u64 {
    let pid = format!("snap-rec-{preloaded}");
    let snapshots =
      (1..=preloaded).map(|n| (SnapshotMeta::new(n, n * 1000), Message::new(format!("preloaded-{n}")))).collect();
    kit.persist_for_recovery(&pid, snapshots);
    assert_eq!(kit.persisted_in_storage(&pid).len() as u64, preloaded);

    let _recovered = spawn_actor(&mut spec, &pid, Some(probe.ref_handle()));
    assert_eq!(probe.expect_msg_type::<String>(), format!("recovered:preloaded-{preloaded}"));

    // Failing next read terminates recovering actor.
    kit.fail_next_read_for(&pid);
    let failing = spawn_actor(&mut spec, &pid, Some(probe.ref_handle()));
    probe.watch(&failing);
    assert_eq!(probe.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &failing);
  }

  // Custom policy rejects non-"777" and accepts "777".
  kit.with_policy(Arc::new(AllowOnly777));
  let pol_pid = "snap-pol-1";
  let actor = spawn_actor(&mut spec, pol_pid, Some(probe.ref_handle()));
  assert_eq!(probe.expect_msg_type::<String>(), "recovered:");
  for (snapshot, allowed) in [("nope", false), ("777", true), ("7777", false)] {
    actor.tell(SaveSnap(snapshot.into()), spec.test_actor());
    if allowed {
      let _ok = probe.expect_msg_type::<SaveSnapshotSuccess>();
      assert_eq!(kit.expect_next_persisted(pol_pid, snapshot.to_string()), snapshot);
    } else {
      assert!(probe.expect_msg_type::<SaveSnapshotFailure>().cause.to_string().contains("ONLY_777"));
    }
  }
  kit.reset_policy();
  kit.clear_by_persistence_id(pol_pid);
  assert!(kit.persisted_in_storage(pol_pid).is_empty());
}

#[test]
fn empty_plugin_id_observes_the_default_snapshot_store() {
  let (mut spec, _) = spec_with_snapshot_kit("EmptySnapshotPluginId");
  let settings = PersistenceTestKitSettings::new().with_assert_timeout(Duration::from_millis(300));
  let mut kit = SnapshotTestKit::with_plugin_id(spec.system(), "", settings).expect("default snapshot kit");
  let actor = spawn_actor(&mut spec, "pid-default-snapshot", None);

  actor.tell(SaveSnap("s1".into()), spec.test_actor());

  assert_eq!(kit.expect_next_persisted("pid-default-snapshot", "s1".to_string()), "s1");
}

/// The next snapshot comes from a queue of its own, which a deletion does not touch
/// (`PersistenceTestKit.scala:343-351`, `TestKitStorage.scala:46-90`).
#[test]
fn the_next_expected_snapshot_does_not_move_when_snapshots_are_deleted() {
  let (mut spec, mut kit) = spec_with_snapshot_kit("SnapshotQueue");
  let pid = "snap-pid-queue";
  let actor = spawn_actor(&mut spec, pid, None);
  actor.tell(SaveSnap("s1".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted(pid, "s1".to_string()), "s1");
  actor.tell(DeleteSnaps, spec.test_actor());
  actor.tell(SaveSnap("s2".into()), spec.test_actor());

  assert_eq!(kit.expect_next_persisted(pid, "s2".to_string()), "s2");
}

/// Only the expectation without a limit of its own takes the snapshot out of the queue
/// (`PersistenceTestKit.scala:347-351`, `TestOps.scala:144-164`).
#[test]
fn an_expectation_with_its_own_limit_leaves_the_snapshot_in_the_queue() {
  let (mut spec, mut kit) = spec_with_snapshot_kit("SnapshotQueuePeek");
  let pid = "snap-pid-peek";
  let actor = spawn_actor(&mut spec, pid, None);
  actor.tell(SaveSnap("s1".into()), spec.test_actor());

  let limit = Duration::from_millis(300);
  assert_eq!(kit.expect_next_persisted_with_timeout(pid, "s1".to_string(), limit), "s1");
  assert_eq!(kit.expect_next_persisted(pid, "s1".to_string()), "s1");
}

/// The expectations by type and by number read the stored snapshots by index and leave the queue
/// alone (`TestOps.scala:187-199,241-263`), and only the expectation by value takes from the queue
/// (`PersistenceTestKit.scala:343-351`).
#[test]
fn expectations_by_type_and_by_number_leave_the_snapshots_in_the_queue() {
  let (mut spec, mut kit) = spec_with_snapshot_kit("SnapshotQueueByIndex");
  let pid = "snap-pid-by-index";
  let actor = spawn_actor(&mut spec, pid, None);
  for snapshot in ["s1", "s2", "s3"] {
    actor.tell(SaveSnap(snapshot.into()), spec.test_actor());
  }
  assert_eq!(kit.expect_next_persisted_type::<String>(pid), "s1");
  assert_eq!(kit.receive_persisted::<String>(pid, 2), ["s2", "s3"]);

  for snapshot in ["s1", "s2", "s3"] {
    assert_eq!(kit.expect_next_persisted(pid, snapshot.to_string()), snapshot);
  }
}

/// A snapshot for recovery enters the queue as every other one does, although the index moves past
/// it (`PersistenceTestKit.scala:384-389`, `TestKitStorage.scala:78-90`).
#[test]
fn a_snapshot_for_recovery_enters_the_queue_and_moves_the_index() {
  let (mut spec, mut kit) = spec_with_snapshot_kit("SnapshotQueuePreload");
  let pid = "snap-pid-preload";
  kit.persist_for_recovery(pid, vec![(SnapshotMeta::new(0, 0), Message::new("preloaded".to_string()))]);
  kit.expect_nothing_persisted_with_timeout(pid, Duration::from_millis(80));

  let actor = spawn_actor(&mut spec, pid, None);
  actor.tell(SaveSnap("s1".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted_type::<String>(pid), "s1");
  assert_eq!(kit.expect_next_persisted(pid, "preloaded".to_string()), "preloaded");
  assert_eq!(kit.expect_next_persisted(pid, "s1".to_string()), "s1");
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
  let mut spec = FraktorSpec::with_setup("BusyNeighbourOfSnapshots", setup);
  let settings = PersistenceTestKitSettings::new().with_assert_timeout(window);
  let mut kit = SnapshotTestKit::with_settings(spec.system(), settings).expect("snapshot testkit");
  let busy = spec.system_mut().actor_of(Props::new(|| Busy));

  busy.tell(window * 2, spec.test_actor());
  spawn_actor(&mut spec, "snap-value", None).tell(SaveSnap("s1".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted("snap-value", "s1".to_string()), "s1");

  busy.tell(window * 2, spec.test_actor());
  spawn_actor(&mut spec, "snap-type", None).tell(SaveSnap("s1".into()), spec.test_actor());
  assert_eq!(kit.expect_next_persisted_type::<String>("snap-type"), "s1");

  busy.tell(window * 2, spec.test_actor());
  spawn_actor(&mut spec, "snap-many", None).tell(SaveSnap("s1".into()), spec.test_actor());
  assert_eq!(kit.receive_persisted::<String>("snap-many", 1), ["s1"]);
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
          | 0 => target.tell(SaveSnap("s1".into()), relay),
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
  let mut spec = FraktorSpec::with_setup("OneIntervalOfSnapshots", setup);
  let one_interval = PersistenceTestKitSettings::new().with_poll_interval(dilated(Duration::from_secs(3)));
  let mut kit = SnapshotTestKit::with_settings(spec.system(), one_interval).expect("snapshot testkit");
  let mut write_through_threads = |pid: &str| {
    let target = spawn_actor(&mut spec, pid, None);
    let relay = spec.system_mut().actor_of(Props::new(move || Relay { target: target.clone() }));
    relay.tell(2_u8, spec.test_actor());
  };

  write_through_threads("snap-value");
  assert_eq!(kit.expect_next_persisted("snap-value", "s1".to_string()), "s1");
  write_through_threads("snap-many");
  assert_eq!(kit.receive_persisted::<String>("snap-many", 1), ["s1"]);
}
