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

//! Accepted work that takes more than one storage call, on real threads: a replay in batches
//! (`AsyncWriteJournal.scala:201-225,378-424`) and the cleanup after a failed save
//! (`SnapshotStore.scala:66-84`).

use std::{
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::channel,
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    extension::ExtensionError,
    setup::ActorSystemSetup,
    supervision::{ActorError, Directive, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::protocol::ReplayResponse,
  replay::ReplayFilterMode,
  snapshot::SnapshotStore,
};
use fraktor_testkit::{test_kit::TestProbe, test_kit_extension::TestTimeFactor};

use super::{
  batched_replay::{BatchedReplay, FIRST_BATCH, LOOKUP, SECOND_BATCH},
  discarded_save::DiscardedSave,
  gated_store::{submit, wait, GatedStore},
};

/// Goes from the lookup to the end of the second batch, and starts the end of the system when
/// the call `straddled` is open, or before the acknowledgement when that is `None`.
fn replay_across_termination(filter: ReplayFilterMode, straddled: Option<u64>) {
  let mut world = BatchedReplay::threaded(filter);
  world.request();
  let mut events = Vec::new();
  for call in [LOOKUP, FIRST_BATCH, SECOND_BATCH] {
    assert_eq!(world.next_call(), Some(call), "the accepted replay goes on");
    if straddled == Some(call) {
      world.begin_termination();
    }
    world.end_call(call, true);
    if call == FIRST_BATCH {
      events.extend(world.batch_end());
      if straddled.is_none() {
        world.begin_termination();
      }
      assert!(straddled == Some(SECOND_BATCH) || !world.terminated_early(), "no call is open, but the replay is");
      world.acknowledge();
    }
  }
  assert!(world.terminated(), "the replay has ended");
  let (rest, answer) = world.answer_so_far();
  events.extend(rest);
  assert_eq!(events, [1, 2, 3], "every event came before the system ended");
  assert!(matches!(answer, ReplayResponse::RecoverySuccess { highest_sequence_nr: 3 }), "the replay succeeds");
}

#[test]
fn batched_replay_ends_before_the_system_does() {
  for filter in [ReplayFilterMode::Off, ReplayFilterMode::RepairByDiscardOld] {
    for straddled in [Some(LOOKUP), Some(FIRST_BATCH), None, Some(SECOND_BATCH)] {
      replay_across_termination(filter, straddled);
    }
  }
}

#[test]
fn the_system_waits_for_the_last_response_in_the_relay() {
  let mut world = BatchedReplay::threaded(ReplayFilterMode::Off);
  world.request();
  let go_on = world.pause_at_last_event();
  for call in [LOOKUP, FIRST_BATCH, SECOND_BATCH] {
    assert_eq!(world.next_call(), Some(call));
    if call == SECOND_BATCH {
      world.begin_termination();
    }
    world.end_call(call, true);
    if call == FIRST_BATCH {
      assert_eq!(world.batch_end(), [1, 2]);
      world.acknowledge();
    }
  }
  assert!(!world.terminated_early(), "the relay still has the end of the replay");
  go_on.send(()).expect("the relay waits");
  assert!(world.terminated());
  let (events, answer) = world.answer_so_far();
  assert_eq!(events, [3]);
  assert!(matches!(answer, ReplayResponse::RecoverySuccess { .. }), "the replay succeeds");
}

#[test]
fn an_unfinished_batched_replay_gives_its_admission_back() {
  for filter in [ReplayFilterMode::Off, ReplayFilterMode::RepairByDiscardOld] {
    for end in [BatchedReplay::cancel, BatchedReplay::stop_journal, BatchedReplay::await_requester_end] {
      let mut world = BatchedReplay::threaded(filter);
      world.request();
      for call in [LOOKUP, FIRST_BATCH] {
        assert_eq!(world.next_call(), Some(call));
        world.end_call(call, true);
      }
      world.batch_end();
      world.begin_termination();
      end(&mut world);
      assert!(world.terminated(), "nobody waits for the replay any more");
    }
  }
}

/// Ends the call `lost` while the mailbox of the journal is full, so that the journal never hears of it.
fn lose_progress(filter: ReplayFilterMode, lost: u64, closed: bool) -> BatchedReplay {
  let mut world = BatchedReplay::bounded(filter);
  world.request();
  for call in LOOKUP..=lost {
    assert_eq!(world.next_call(), Some(call), "the replay goes on");
    if call == lost {
      if closed {
        world.begin_termination();
      }
      world.hold_full();
    }
    world.end_call(call, true);
    if call == FIRST_BATCH && lost != FIRST_BATCH {
      world.batch_end();
      world.acknowledge();
    }
  }
  world.await_refusal();
  world
}

#[test]
fn a_refused_progress_gives_the_admission_of_its_replay_back() {
  for filter in [ReplayFilterMode::Off, ReplayFilterMode::RepairByDiscardOld] {
    for lost in [LOOKUP, FIRST_BATCH, SECOND_BATCH] {
      for closed in [false, true] {
        let mut world = lose_progress(filter, lost, closed);
        world.go_on();
        world.begin_shutdown();
        assert!(world.terminated(), "call {lost} held the system, admission closed before: {closed}");
      }
    }
  }
}

#[test]
fn a_replay_without_admission_starts_nothing_and_ends_cleanly() {
  let ends = [
    BatchedReplay::acknowledge,
    BatchedReplay::cancel,
    BatchedReplay::stop_journal,
    BatchedReplay::await_requester_end,
  ];
  for end in ends {
    let mut world = lose_progress(ReplayFilterMode::RepairByDiscardOld, SECOND_BATCH, false);
    world.go_on();
    world.acknowledge();
    end(&mut world);
    assert!(!world.terminated_early(), "nobody has ended the system");
    assert!(!world.has_open_call(), "a late acknowledgement started a batch");
    world.begin_shutdown();
    assert!(world.terminated());
  }
}

/// Runs `world` up to the end of the call `lost`, whose outcome a full mailbox refuses on its way to the requester.
fn lose_response(mut world: BatchedReplay, lost: u64, succeeds: bool) {
  world.request();
  for call in LOOKUP..=lost {
    assert_eq!(world.next_call(), Some(call), "the replay goes on");
    if call == lost {
      world.hold_full();
    }
    world.end_call(call, call != lost || succeeds);
    if call == FIRST_BATCH && lost != FIRST_BATCH {
      world.batch_end();
      world.acknowledge();
    }
  }
  world.await_refusal();
  world.go_on();
  world.begin_shutdown();
  assert!(world.terminated(), "the lost response of call {lost} held the system");
}

#[test]
fn a_relay_that_refuses_the_last_response_does_not_hold_the_system() {
  for filter in [ReplayFilterMode::Off, ReplayFilterMode::RepairByDiscardOld] {
    lose_response(BatchedReplay::small_relay(filter, 3), FIRST_BATCH, true);
    lose_response(BatchedReplay::small_relay(filter, 2), SECOND_BATCH, true);
    for lost in [LOOKUP, FIRST_BATCH, SECOND_BATCH] {
      lose_response(BatchedReplay::small_relay(filter, 2), lost, false);
    }
  }
}

#[test]
fn a_relay_that_refuses_the_failure_of_the_filter_does_not_hold_the_system() {
  lose_response(BatchedReplay::small_failing_relay(), SECOND_BATCH, true);
}

#[test]
fn a_refused_batch_end_does_not_hold_the_system() {
  for filter in [ReplayFilterMode::Off, ReplayFilterMode::RepairByDiscardOld] {
    lose_response(BatchedReplay::small_relay(filter, 2), FIRST_BATCH, true);
  }
  lose_response(BatchedReplay::small_requester(), FIRST_BATCH, true);
}

/// Goes to the end of the first batch, which waits for its acknowledgement.
fn await_acknowledgement(filter: ReplayFilterMode) -> BatchedReplay {
  let mut world = BatchedReplay::bounded(filter);
  world.request();
  for call in [LOOKUP, FIRST_BATCH] {
    assert_eq!(world.next_call(), Some(call));
    world.end_call(call, true);
  }
  world.batch_end();
  world
}

#[test]
fn a_refused_word_of_the_requester_does_not_hold_the_system() {
  for filter in [ReplayFilterMode::Off, ReplayFilterMode::RepairByDiscardOld] {
    for word in [BatchedReplay::acknowledge, BatchedReplay::cancel, BatchedReplay::ask_again] {
      let mut world = await_acknowledgement(filter);
      world.hold_full();
      word(&mut world);
      world.await_refusal();
      world.go_on();
      world.begin_shutdown();
      assert!(world.terminated(), "the journal never heard the requester");
      assert!(!world.has_open_call(), "nobody asked for another batch");
    }
  }
}

#[test]
fn a_refused_notice_of_an_end_does_not_hold_the_system() {
  let mut world = await_acknowledgement(ReplayFilterMode::Off);
  world.hold_full();
  world.await_requester_end();
  world.go_on();
  world.begin_shutdown();
  assert!(world.terminated(), "the journal never heard of the end of the requester");

  // The relay ends while the journal cannot take the notice of that.
  let pause = TestTimeFactor::from_env().dilated(Duration::from_millis(100));
  let mut world = await_acknowledgement(ReplayFilterMode::Off);
  let relay = world.pause_at_last_event();
  world.acknowledge();
  assert_eq!(world.next_call(), Some(SECOND_BATCH));
  world.end_call(SECOND_BATCH, true);
  thread::sleep(pause);
  world.hold_full();
  relay.send(()).expect("the relay waits");
  let (events, answer) = world.next_answer();
  assert_eq!(events, [3]);
  assert!(matches!(answer, ReplayResponse::RecoverySuccess { .. }), "the replay succeeds");
  thread::sleep(pause);
  world.go_on();
  world.begin_shutdown();
  assert!(world.terminated(), "the journal never heard of the end of the relay");
}

#[test]
fn retained_failed_save_dead_letters_never_hold_the_termination_hook() {
  for queued in [false, true] {
    let mut world = DiscardedSave::new();
    world.submit_save();
    assert_eq!(world.storage_entry(), 1);
    if queued {
      world.queue_failure();
    } else {
      world.stop_before_failure();
    }
    world.discard();
    assert!(world.retained(), "diagnostic listener retained the failure");
    assert!(world.terminate(), "retained failure pinned shutdown (queued = {queued})");
    assert!(world.retained(), "diagnostics must outlive termination");
  }
}

#[test]
fn full_mailbox_does_not_strand_failed_save_cleanup() {
  let mut world = DiscardedSave::bounded();
  world.submit_save();
  assert_eq!(world.storage_entry(), 1);
  world.overflow_failure();
  world.finish_cleanup();
  assert!(world.terminate(), "rejected cleanup token pinned shutdown");
  assert!(world.retained());
}

#[test]
fn a_restarted_snapshot_store_still_cleans_up_after_a_failed_save() {
  let mut world = DiscardedSave::unbounded();
  world.submit_save();
  assert_eq!(world.storage_entry(), 1);
  world.restart();
  assert!(world.fail_after_restart(), "the failed save has no cleanup");
  world.expect_answer();
  world.finish_cleanup();
  assert!(world.restarted());
  assert!(world.terminate(), "the restart left an admission behind");
  let mut world = DiscardedSave::slow_restart();
  world.submit_save();
  assert_eq!(world.storage_entry(), 1);
  world.overflow_during_restart();
  world.finish_cleanup();
  assert!(world.restarted());
  assert!(world.terminate(), "the restart left an admission behind");
  // The failure is queued in the mailbox, or refused by it, when the store restarts.
  for mut world in [DiscardedSave::unbounded(), DiscardedSave::bounded()] {
    world.submit_save();
    assert_eq!(world.storage_entry(), 1);
    world.restart_after_failure();
    world.finish_cleanup();
    assert!(world.terminate(), "the restart left an admission behind");
  }
}

/// Fails for every message.
struct Failing;

impl Actor for Failing {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Err(ActorError::message("the child fails"))
  }
}

/// The incarnation that ends the store has never had a backend, so its `post_stop` knows of no
/// failed save. Only the hook can give that one up.
#[test]
fn a_store_that_cannot_restart_does_not_hold_the_system() {
  let (started, entries) = channel();
  let (finished, returns) = channel();
  let store = GatedStore::new(started, finished);
  let (lend, lent) = channel();
  let backend = store.clone();
  let plugin = PluginSettings::new(move |_, _| {
    let (lend, backend, starts) = (lend.clone(), backend.clone(), AtomicUsize::new(0));
    Ok(SnapshotStore::props_with_context(move |context| {
      if starts.fetch_add(1, Ordering::Relaxed) > 0 {
        return Err(ExtensionError::new("StoreUnavailable", "the backend is gone"));
      }
      let escalate = SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Escalate);
      lend.send(context.actor_of_with_strategy(Props::new(|| Failing), escalate)).expect("the test waits");
      Ok(backend.clone())
    }))
  });
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(1)))
    .with_setup(PersistenceSetup::new().with_plugin("snapshots", plugin));
  let mut system = ActorSystem::with_setup("BrokenRestart", Arc::new(ChannelBoundary::new()), setup);
  let actor = Persistence::get(&system.downgrade()).expect("extension").snapshot_store_for("snapshots").expect("store");
  submit(&actor, 1, true);
  assert_eq!(entries.recv_timeout(wait()), Ok(1), "the save is in the storage");
  let mut watcher = TestProbe::new(&mut system);
  watcher.watch(&actor);
  let child = lent.recv_timeout(wait()).expect("the store has started");
  child.tell("fail", child.no_sender());
  assert_eq!(watcher.expect_msg_terminated_within(wait()).target(), &actor);
  store.fail_save(1);
  assert_eq!(returns.recv_timeout(wait()), Ok(1), "the save failed");
  assert!(system.terminate().try_await_result(wait()).is_ok(), "nobody is left to claim the failed save");
}
