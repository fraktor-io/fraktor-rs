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
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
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

use super::gated_store::{submit, wait, GatedStore, CLEANUP};

const MAILBOX: &str = "observed-snapshot-queue";

struct QueueFactory(Sender<()>);

impl MessageQueueFactory for QueueFactory {
  fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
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
}

fn settings(store: GatedStore, hold: Sender<()>, release: Receiver<()>, bounded: bool) -> PluginSettings {
  let release = Arc::new(Mutex::new(release));
  PluginSettings::new(move |_, _| {
    let (store, hold, release) = (store.clone(), hold.clone(), Arc::clone(&release));
    Ok(
      SnapshotStore::props_with_plugin_internal(
        move || store.clone(),
        move |_, context, message| {
          if message.is::<HoldTurn>() {
            hold.send(()).expect("observe actor turn");
            release.lock().expect("gate").recv_timeout(wait()).expect("release actor");
            if !bounded {
              context.stop(&context.self_ref());
            }
            return Ok(None);
          }
          if message.is::<FillQueue>() {
            return Ok(None);
          }
          Ok(Some(message))
        },
      )
      .with_mailbox(if bounded { "bounded-capacity:1" } else { MAILBOX }),
    )
  })
}

impl DiscardedSave {
  pub(crate) fn new() -> Self {
    Self::build(false)
  }

  pub(crate) fn build(bounded: bool) -> Self {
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
    let plugin = settings(store.clone(), hold, release, bounded);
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
    Self { system, actor, store, entries, returns, queued, held, stop, observed, letters, watcher }
  }

  pub(crate) fn submit_save(&self) {
    submit(&self.actor, 1, true);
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
