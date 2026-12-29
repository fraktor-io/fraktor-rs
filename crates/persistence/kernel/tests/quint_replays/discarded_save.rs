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

//! Stop the snapshot actor on either side of enqueue and keep the discarded delivery alive.

use std::{
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dead_letter::DeadLetter,
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
    Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
  },
  event::EventClass,
  message::{Envelope, Message},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup, PluginSettings},
  snapshot::{protocol::SaveSnapshotFailure, SnapshotStore},
};
use fraktor_testkit::test_kit::TestProbe;

use super::gated_store::{submit_to, wait, GatedStore, CLEANUP};

const MAILBOX: &str = "observed-snapshot-queue";

struct QueueFactory(Sender<()>);

impl MessageQueueFactory for QueueFactory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(ObservedQueue { inner: UnboundedQueue::new(locks), queued: self.0.clone() })
  }
}

struct ObservedQueue {
  inner: UnboundedQueue,
  queued: Sender<()>,
}

impl MessageQueue for ObservedQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.inner.enqueue_classified(envelope)?;
    self.queued.send(()).expect("observe enqueue");
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.inner.enqueue_first(envelopes)
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.inner.closes_on_drain()
  }
}

struct Diagnostics {
  letters: Arc<Mutex<Vec<DeadLetter>>>,
  observed: Sender<()>,
  target: ActorRef,
}

impl Actor for Diagnostics {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      self.letters.lock().expect("letters").push(letter.clone());
      if letter.recipient() == &self.target {
        self.observed.send(()).expect("record dead letter");
      }
    }
    Ok(())
  }
}

struct HoldTurn;
struct FillQueue;
struct Crash;

pub(crate) struct DiscardedSave {
  letters: Arc<Mutex<Vec<DeadLetter>>>,
  watcher: TestProbe,
  system: ActorSystem,
  actor: ActorRef,
  store: GatedStore,
  entries: Receiver<u64>,
  returns: Receiver<u64>,
  queued: Receiver<()>,
  held: Receiver<()>,
  stop: Sender<()>,
  observed: Receiver<()>,
  starts: Arc<AtomicUsize>,
  bounded: bool,
}

/// What the store does at the end of a turn that the test held, and where it keeps its messages.
#[derive(Clone, Copy, PartialEq)]
struct Shape {
  stops: bool,
  bounded: bool,
  /// Whether the test also holds the start after a restart.
  slow_restart: bool,
}

fn settings(
  store: GatedStore,
  hold: Sender<()>,
  release: Receiver<()>,
  shape: Shape,
  starts: &Arc<AtomicUsize>,
) -> PluginSettings {
  let starts = Arc::clone(starts);
  let release = Arc::new(Mutex::new(release));
  PluginSettings::new(move |_, _| {
    let (store, hold, release, starts) = (store.clone(), hold.clone(), Arc::clone(&release), Arc::clone(&starts));
    let (restarting, restart) = (hold.clone(), Arc::clone(&release));
    Ok(
      SnapshotStore::props_with_plugin_internal(
        move || {
          if starts.fetch_add(1, Ordering::Relaxed) > 0 && shape.slow_restart {
            restarting.send(()).expect("observe the restart");
            restart.lock().expect("gate").recv_timeout(wait()).expect("release the restart");
          }
          store.clone()
        },
        move |_, context, message| {
          if message.is::<HoldTurn>() {
            hold.send(()).expect("observe actor turn");
            release.lock().expect("gate").recv_timeout(wait()).expect("release actor");
            if shape.stops {
              context.stop(&context.self_ref());
            }
            return Ok(None);
          }
          if message.is::<Crash>() {
            return Err(ActorError::message("the plugin fails"));
          }
          if message.is::<FillQueue>() {
            return Ok(None);
          }
          Ok(Some(message))
        },
      )
      .with_mailbox(if shape.bounded { "bounded-capacity:1" } else { MAILBOX }),
    )
  })
}

impl DiscardedSave {
  pub(crate) fn new() -> Self {
    Self::build(Shape { stops: true, bounded: false, slow_restart: false })
  }

  pub(crate) fn bounded() -> Self {
    Self::build(Shape { stops: false, bounded: true, slow_restart: false })
  }

  pub(crate) fn slow_restart() -> Self {
    Self::build(Shape { stops: false, bounded: true, slow_restart: true })
  }

  /// A store that goes on after a held turn, with room for every message.
  pub(crate) fn unbounded() -> Self {
    Self::build(Shape { stops: false, bounded: false, slow_restart: false })
  }

  fn build(shape: Shape) -> Self {
    let (started, entries) = channel();
    let (finished, returns) = channel();
    let store = GatedStore::new(started, finished);
    let (hold, held) = channel();
    let (stop, release) = channel();
    let (enqueued, queued) = channel();
    let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(3).expect("workers")));
    let mut dispatch = DispatchSettings::new();
    dispatch
      .set_mailbox_kind(MAILBOX, MailboxKind::Custom(Arc::new(QueueFactory(enqueued)), MailboxSemantics::Unbounded));
    let starts = Arc::new(AtomicUsize::new(0));
    let plugin = settings(store.clone(), hold, release, shape, &starts);
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(dispatch)
      .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(1)))
      .with_setup(PersistenceSetup::new().with_plugin("snapshots", plugin));
    let mut system = ActorSystem::with_setup("DiscardedSave", Arc::new(ChannelBoundary::new()), setup);
    let actor =
      Persistence::get(&system.downgrade()).expect("extension").snapshot_store_for("snapshots").expect("store");
    let letters = Arc::new(Mutex::new(Vec::new()));
    let (recorded, observed) = channel();
    let (log, target) = (Arc::clone(&letters), actor.clone());
    let listener = system.actor_of(Props::new(move || Diagnostics {
      letters: Arc::clone(&log),
      observed: recorded.clone(),
      target: target.clone(),
    }));
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
    let mut watcher = TestProbe::new(&mut system);
    watcher.watch(&actor);
    Self {
      system,
      actor,
      store,
      entries,
      returns,
      queued,
      held,
      stop,
      observed,
      letters,
      watcher,
      starts,
      bounded: shape.bounded,
    }
  }

  pub(crate) fn submit_save(&mut self) {
    submit_to(&self.actor, 1, true, self.watcher.ref_handle());
  }

  pub(crate) fn storage_entry(&self) -> u64 {
    self.entries.recv_timeout(wait()).expect("storage started")
  }

  pub(crate) fn queue_failure(&self) {
    self.actor.tell(HoldTurn, self.actor.no_sender());
    self.held.recv_timeout(wait()).expect("actor is in receive");
    self.queued.try_iter().for_each(drop);
    self.store.fail_save(1);
    self.queued.recv_timeout(wait()).expect("failure is in the mailbox");
  }

  pub(crate) fn overflow_failure(&self) {
    self.actor.tell(HoldTurn, self.actor.no_sender());
    self.held.recv_timeout(wait()).expect("actor is in receive");
    self.actor.tell(FillQueue, self.actor.no_sender());
    self.store.fail_save(1);
    assert_eq!(self.returns.recv_timeout(wait()), Ok(1), "failed storage returned");
    self.observed.recv_timeout(wait()).expect("failure token overflow");
    assert!(self.retained(), "diagnostics retained the refused token");
    self.stop.send(()).expect("allow dequeue");
    assert_eq!(self.storage_entry(), CLEANUP, "cleanup must survive overflow");
  }

  /// Restarts the store while its save is still in the storage.
  pub(crate) fn restart(&self) {
    self.actor.tell(Crash, self.actor.no_sender());
    self.hold_turn();
    self.stop.send(()).expect("end the turn");
    assert_eq!(self.starts.load(Ordering::Relaxed), 2, "the store has restarted once");
  }

  fn hold_turn(&self) {
    self.actor.tell(HoldTurn, self.actor.no_sender());
    self.held.recv_timeout(wait()).expect("actor is in receive");
  }

  /// The save fails behind the message that restarts the store, so its failure is queued in
  /// the mailbox, or refused by it, when the restart comes.
  pub(crate) fn restart_after_failure(&mut self) {
    self.hold_turn();
    self.actor.tell(Crash, self.actor.no_sender());
    // The storage returns before the failure is sent, so wait for the failure itself. The signals
    // of earlier messages, `Crash` included, have come by now and do not count.
    let failure = if self.bounded { &self.observed } else { &self.queued };
    failure.try_iter().for_each(drop);
    self.store.fail_save(1);
    assert_eq!(self.returns.recv_timeout(wait()), Ok(1), "failed storage returned");
    failure.recv_timeout(wait()).expect("the failure is queued or refused before the restart");
    assert_eq!(self.retained(), self.bounded, "only the full mailbox refuses the failure");
    self.stop.send(()).expect("end the turn");
    self.expect_cleanup_and_answer();
    assert_eq!(self.starts.load(Ordering::Relaxed), 2, "the store has restarted once");
  }

  /// The mailbox refuses the failure after one incarnation has gone and before the next listens.
  pub(crate) fn overflow_during_restart(&mut self) {
    self.actor.tell(Crash, self.actor.no_sender());
    self.held.recv_timeout(wait()).expect("the next incarnation starts");
    self.actor.tell(FillQueue, self.actor.no_sender());
    self.store.fail_save(1);
    assert_eq!(self.returns.recv_timeout(wait()), Ok(1), "failed storage returned");
    self.observed.recv_timeout(wait()).expect("failure token overflow");
    self.stop.send(()).expect("end the start");
    self.expect_cleanup_and_answer();
  }

  /// Returns whether the store cleans up after the failed save.
  pub(crate) fn fail_after_restart(&self) -> bool {
    self.store.fail_save(1);
    assert_eq!(self.returns.recv_timeout(wait()), Ok(1), "failed storage returned");
    self.entries.recv_timeout(wait()) == Ok(CLEANUP)
  }

  fn expect_cleanup_and_answer(&mut self) {
    assert_eq!(self.storage_entry(), CLEANUP, "the next incarnation cleans up");
    self.expect_answer();
  }

  pub(crate) fn expect_answer(&mut self) {
    self.watcher.expect_msg_type::<SaveSnapshotFailure>();
  }

  pub(crate) fn finish_cleanup(&self) {
    self.store.release(CLEANUP, true);
    assert_eq!(self.returns.recv_timeout(wait()), Ok(CLEANUP), "cleanup completed");
  }

  pub(crate) fn stop_before_failure(&mut self) {
    self.system.stop(&self.actor);
    assert_eq!(self.watcher.expect_msg_terminated_within(wait()).target(), &self.actor);
  }

  pub(crate) fn discard(&mut self) {
    if self.actor.is_terminated() {
      self.store.fail_save(1);
    } else {
      self.stop.send(()).expect("stop before the next receive");
      assert_eq!(self.watcher.expect_msg_terminated_within(wait()).target(), &self.actor);
    }
    assert_eq!(self.returns.recv_timeout(wait()), Ok(1), "failed storage returned");
    self.observed.recv_timeout(wait()).expect("dead letter observed");
    assert!(self.entries.try_recv().is_err(), "discarded failure started cleanup");
  }

  pub(crate) fn retained(&self) -> bool {
    self.letters.lock().expect("letters").iter().any(|letter| {
      letter.recipient() == &self.actor
        && (letter.message().is::<SaveSnapshotFailure>()
          || letter.message().payload_type_name().ends_with("::FailedSave"))
    })
  }

  /// A store that restarted has got the failure, so no letter tells about it.
  pub(crate) fn restarted(&self) -> bool {
    self.starts.load(Ordering::Relaxed) > 1
  }

  pub(crate) fn terminate(&self) -> bool {
    self.system.terminate().try_await_result(wait()).is_ok()
  }
}

impl Drop for DiscardedSave {
  fn drop(&mut self) {
    // A replay can stop at the first divergence while the delete is still parked.
    if !self.system.when_terminated().is_completed() {
      self.store.release(CLEANUP, true);
    }
  }
}
