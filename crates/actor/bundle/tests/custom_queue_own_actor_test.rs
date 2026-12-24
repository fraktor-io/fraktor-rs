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

//! A custom queue that sends `stop` or `watch` to its own actor from one of
//! its methods, on the library's own host.
//!
//! In Pekko v2.0.0 such a send only puts a system message on the mailbox and
//! returns. A started actor's mailbox calls its queue outside every lock
//! (`Mailbox.scala:106`, `354-368`; `Dispatcher.scala:80-98`), and an
//! unstarted cell calls it under a lock that the same thread may take again
//! (`RepointableActorRef.scala:214`, `224-250`, `292-303`). A failure here
//! ends the process or never returns, so each case runs again in a child
//! process of this binary.

use std::env;
use std::io;
use std::num::NonZeroUsize;
use std::process::{Command, Stdio};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue,
};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const IN_CHILD: &str = "FRAKTOR_CUSTOM_QUEUE_OWN_ACTOR_CHILD";
const MAILBOX: &str = "sends-to-its-actor";

#[derive(Clone, Copy, PartialEq)]
enum At {
  Enqueue,
  EnqueueFirst,
  Drain,
}

#[derive(Clone, Copy)]
enum Send {
  Stop,
  Watch,
}

/// What the queue does once, and where it finds its actor.
#[derive(Default)]
struct Plan {
  /// Held while the start of the actor must wait: the guardian makes the queue.
  start: Mutex<()>,
  system: OnceLock<WeakActorSystem>,
  own: OnceLock<ActorRef>,
  bystander: OnceLock<ActorRef>,
  armed: Mutex<Option<(At, Send)>>,
}

impl Plan {
  fn at(&self, at: At) {
    let armed = {
      let mut armed = self.armed.lock().unwrap();
      if armed.is_some_and(|(when, _)| when == at) {
        armed.take()
      } else {
        None
      }
    };
    let (Some((_, send)), Some(system), Some(own)) = (armed, self.system.get(), self.own.get()) else {
      return;
    };
    match send {
      | Send::Stop => system.stop(own),
      // The watcher gets the message, so the actor of the queue is the one that watches (#2410).
      | Send::Watch => system.watch(own, self.bystander.get().unwrap()),
    }
  }
}

struct Queue {
  inner: UnboundedQueue,
  plan: Arc<Plan>,
}

impl MessageQueue for Queue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.plan.at(At::Enqueue);
    self.inner.enqueue_classified(envelope)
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
    self.plan.at(At::EnqueueFirst);
    self.inner.enqueue_first(envelopes)
  }

  fn drain(&self) -> Vec<Envelope> {
    self.plan.at(At::Drain);
    self.inner.drain()
  }
}

struct Factory(Arc<Plan>);

impl MessageQueueFactory for Factory {
  fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    drop(self.0.start.lock().unwrap());
    Arc::new(Queue { inner: UnboundedQueue::new(locks), plan: Arc::clone(&self.0) })
  }
}

type Reports = Arc<Mutex<mpsc::Sender<&'static str>>>;

/// The actor behind the queue.
struct Child(Reports);

impl Actor for Child {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&str>() {
      | Some(&"stash") => context.stash(),
      | Some(&"unstash") => context.unstash_all(),
      | _ => self.0.lock().unwrap().send("received").unwrap(),
    }
    Ok(())
  }
}

/// Starts the child, watches it, and stops it when a message says so.
struct Parent {
  events: Reports,
  children: Arc<Mutex<mpsc::Sender<ActorRef>>>,
  child: Option<ActorRef>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let events = Arc::clone(&self.events);
    let props = Props::new(move || Child(Arc::clone(&events))).with_mailbox(MAILBOX);
    let child = context.actor_of(props, "child").unwrap();
    context.watch(&child);
    self.children.lock().unwrap().send(child.clone()).unwrap();
    self.child = Some(child);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Terminated>().is_some() {
      self.events.lock().unwrap().send("terminated").unwrap();
    } else {
      context.stop(self.child.as_ref().unwrap());
    }
    Ok(())
  }
}

struct Bystander;

impl Actor for Bystander {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Stage {
  system: ActorSystem,
  plan: Arc<Plan>,
  events: Reports,
  seen: mpsc::Receiver<&'static str>,
}

impl Stage {
  /// A system whose default dispatcher runs on two threads.
  fn new() -> Self {
    let plan = Arc::new(Plan::default());
    let mut settings = DispatchSettings::new();
    let factory = Arc::new(Factory(Arc::clone(&plan)));
    settings.set_mailbox_kind(MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(std_dispatcher_prerequisites());
    let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()));
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
    let setup = setup.with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("CustomQueue", Arc::new(ChannelBoundary::new()), setup);
    let bystander = system.actor_of(Props::new(|| Bystander));
    plan.bystander.set(bystander).ok().unwrap();
    plan.system.set(system.downgrade()).ok().unwrap();
    let (events, seen) = mpsc::channel();
    Self { system, plan, events: Arc::new(Mutex::new(events)), seen }
  }

  fn family(&mut self) -> (ActorRef, ActorRef) {
    let (children, started) = mpsc::channel();
    let (events, children) = (Arc::clone(&self.events), Arc::new(Mutex::new(children)));
    let parent = self.system.actor_of(Props::new(move || Parent {
      events: Arc::clone(&events),
      children: Arc::clone(&children),
      child: None,
    }));
    self.system.run_until_idle();
    let child = started.recv_timeout(limit()).expect("the child starts");
    self.plan.own.set(child.clone()).ok().unwrap();
    (parent, child)
  }

  fn arm(&self, at: At, send: Send) {
    *self.plan.armed.lock().unwrap() = Some((at, send));
  }

  fn tell(&self, target: &ActorRef, text: &'static str) {
    target.tell(text, self.system.dead_letters());
  }

  fn expect(&mut self, event: &str) {
    self.system.run_until_idle();
    assert_eq!(self.seen.recv_timeout(limit()), Ok(event));
  }
}

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

/// Runs `body` in a child process of this binary, and fails when it ends
/// with an error or does not end.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let name = match module_path!().split_once("::") {
    | Some((_, module)) => format!("{module}::{name}"),
    | None => name.to_string(),
  };
  let mut child = Command::new(env::current_exe().unwrap())
    .args(["--exact", &name, "--nocapture"])
    .env(IN_CHILD, "1")
    .stdout(Stdio::piped())
    .spawn()
    .unwrap();
  let deadline = Instant::now() + limit() * 2;
  let status = loop {
    if let Some(status) = child.try_wait().unwrap() {
      break status;
    }
    if Instant::now() >= deadline {
      child.kill().unwrap();
      child.wait().unwrap();
      panic!("{name} did not end");
    }
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  };
  let output = io::read_to_string(child.stdout.take().unwrap()).unwrap();
  assert!(status.success(), "{name} ended with {status}");
  assert!(output.contains("1 passed"), "the child ran no test: {output}");
}

fn a_child_that_stops(send: Send) {
  let mut stage = Stage::new();
  let (parent, _child) = stage.family();
  stage.arm(At::Drain, send);
  stage.tell(&parent, "stop the child");
  stage.expect("terminated");
}

#[test]
fn drain_may_stop_its_actor() {
  in_a_child_process("drain_may_stop_its_actor", || a_child_that_stops(Send::Stop));
}

#[test]
fn drain_may_watch_its_actor() {
  in_a_child_process("drain_may_watch_its_actor", || a_child_that_stops(Send::Watch));
}

#[test]
fn enqueue_first_may_stop_its_actor() {
  in_a_child_process("enqueue_first_may_stop_its_actor", || {
    let mut stage = Stage::new();
    let (_parent, child) = stage.family();
    stage.tell(&child, "stash");
    stage.arm(At::EnqueueFirst, Send::Stop);
    stage.tell(&child, "unstash");
    stage.expect("terminated");
  });
}

/// The message waits for the guardian to start the actor, and then moves
/// into the actor's queue.
#[test]
fn enqueue_of_a_kept_message_may_watch_its_actor() {
  in_a_child_process("enqueue_of_a_kept_message_may_watch_its_actor", || {
    let mut stage = Stage::new();
    let (events, plan) = (Arc::clone(&stage.events), Arc::clone(&stage.plan));
    stage.arm(At::Enqueue, Send::Watch);
    let start = plan.start.lock().unwrap();
    let actor = stage.system.actor_of(Props::new(move || Child(Arc::clone(&events))).with_mailbox(MAILBOX));
    stage.plan.own.set(actor.clone()).ok().unwrap();
    stage.tell(&actor, "kept");
    drop(start);
    stage.expect("received");
  });
}
