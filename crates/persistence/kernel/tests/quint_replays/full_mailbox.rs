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

//! A real two-place or priority mailbox behind a blocked storage constructor.

use std::{
  num::NonZeroUsize,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{coordinated_shutdown::settings::CoordinatedShutdownSettings, ActorSystem, WeakActorSystem},
    dead_letter::DeadLetter,
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    setup::ActorSystemSetup,
    Identify,
  },
  dispatch::{
    message_queue::{MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue},
    Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_persistence_kernel::extension::{Persistence, PersistenceSetup};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use super::gated_store::{await_guardian_end, submit, wait, FactoryGate, FactoryResult, GatedStore};

const BOUNDED: &str = "bounded-capacity:2";
const PRIORITY: &str = "identify-first";

struct Overflow;

/// Ranks the shutdown marker ahead of every storage request, and reports each marker it ranks.
struct IdentifyFirst(Mutex<Sender<()>>);

impl MessageQueueFactory for IdentifyFirst {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let ranked = Mutex::new(self.0.lock().expect("marker sender").clone());
    let priority = move |message: &Message| {
      if !message.is::<Identify>() {
        return MessagePriority::new(1);
      }
      // The world may already be gone when a late marker arrives.
      match ranked.lock().expect("marker sender").send(()) {
        | Ok(()) | Err(_) => {},
      }
      MessagePriority::new(0)
    };
    Arc::new(PriorityQueue::new(priority, true, locks))
  }
}

pub(crate) struct FullMailbox {
  letters: Arc<Mutex<Vec<DeadLetter>>>,
  markers: Receiver<()>,
  mailbox: &'static str,
  system: ActorSystem,
  actor: ActorRef,
  gate: FactoryGate,
  entries: Receiver<u64>,
  returns: Receiver<u64>,
  store: GatedStore,
  snapshot: bool,
}

impl FullMailbox {
  pub(crate) fn new(snapshot: bool) -> Self {
    Self::build(snapshot, BOUNDED)
  }

  /// The plugin takes the marker before the requests that were queued ahead of it.
  pub(crate) fn prioritized(snapshot: bool) -> Self {
    Self::build(snapshot, PRIORITY)
  }

  fn build(snapshot: bool, mailbox: &'static str) -> Self {
    let (started, entries) = channel();
    let (finished, returns) = channel();
    let store = GatedStore::new(started, finished);
    let (gate, plugin) = FactoryGate::with_mailbox(&store, snapshot, Some(mailbox));
    let (ranked, markers) = channel();
    let mut mailboxes = DispatchSettings::new();
    let queue = MailboxKind::Custom(Arc::new(IdentifyFirst(Mutex::new(ranked))), MailboxSemantics::Unbounded);
    mailboxes.set_mailbox_kind(PRIORITY, queue);
    let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("threads")));
    let dispatchers =
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(1)).with_executor(
        "factory-dispatcher",
        Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN)),
        Throughput::new(1),
      );
    let close = TestTimeFactor::from_env().dilated(Duration::from_secs(1));
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(dispatchers)
      .with_setup(mailboxes)
      .with_setup(CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(close))
      .with_setup(PersistenceSetup::new().with_plugin("bounded", plugin));
    let mut system = ActorSystem::with_setup("FullPlugin", Arc::new(ChannelBoundary::new()), setup);
    let letters = Arc::new(Mutex::new(Vec::new()));
    let retained = Arc::clone(&letters);
    let observer = system.function_ref("retained", move |_, message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        retained.lock().expect("dead letters").push(letter.clone());
      }
    });
    assert!(system.event_stream().subscribe(Some(observer), EventClass::of::<DeadLetter>()));
    let plugins = Persistence::get(&system.downgrade()).expect("extension");
    let actor = if snapshot { plugins.snapshot_store_for("bounded") } else { plugins.journal_for("bounded") };
    Self { letters, markers, mailbox, system, actor: actor.expect("plugin"), gate, entries, returns, store, snapshot }
  }

  pub(crate) fn fill(&self) {
    self.gate.wait_for_entry();
    for id in [1, 2] {
      submit(&self.actor, id, self.snapshot);
    }
    if self.mailbox == BOUNDED {
      self.actor.tell(Overflow, self.actor.no_sender());
      assert!(self.overflow_retained(), "the third envelope must overflow before shutdown");
    }
  }

  fn overflow_retained(&self) -> bool {
    self
      .letters
      .lock()
      .expect("dead letters")
      .iter()
      .any(|letter| letter.recipient() == &self.actor && letter.message().is::<Overflow>())
  }

  /// Only the two-place mailbox refuses an envelope before shutdown.
  pub(crate) fn evidence_retained(&self) -> bool {
    self.mailbox == PRIORITY || self.overflow_retained()
  }

  pub(crate) fn begin_shutdown(&mut self) {
    drop(self.system.terminate());
    if self.mailbox == PRIORITY {
      self.markers.recv_timeout(wait()).expect("the marker is queued behind the blocked constructor");
    }
    await_guardian_end(&self.system);
    self.expect_pending();
  }

  pub(crate) fn expect_pending(&self) {
    let pause = TestTimeFactor::from_env().dilated(Duration::from_millis(100));
    assert!(self.system.when_terminated().try_await_result(pause).is_err(), "premature termination");
  }

  pub(crate) fn start(&self) {
    self.gate.finish(FactoryResult::Start);
  }

  pub(crate) fn fail(&self, outcome: FactoryResult) {
    self.gate.finish(outcome);
  }

  pub(crate) fn next_entry(&self) -> u64 {
    self.entries.recv_timeout(wait()).expect("queued request reached storage")
  }

  pub(crate) fn complete(&self, id: u64) -> u64 {
    self.store.release(id, true);
    self.returns.recv_timeout(wait()).expect("storage completion")
  }

  pub(crate) fn terminated(&self) -> bool {
    self.system.when_terminated().try_await_result(wait()).is_ok()
  }
}
