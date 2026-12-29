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

//! A custom queue that sends to its own actor from its methods, on a host that
//! names no execution context, as a `no_std` host does.
//!
//! The mailbox cannot recognize the calling context there, so a lock around a
//! call into the queue would wait for itself, and nothing would report it. In
//! Pekko v2.0.0 the mailbox of a started actor calls its queue outside every
//! lock (`Mailbox.scala:106`, `:354-368`, `:542-550`; `Dispatcher.scala:80-98`;
//! `Stash.scala:270-271`), and an unstarted cell calls it under a re-entrant one
//! (`RepointableActorRef.scala:214`, `:224-250`, `:292-303`). A failure here may
//! never return, so each case runs in a child process of this binary.

use std::any::Any;
use std::collections::VecDeque;
use std::env;
use std::io;
use std::marker;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::LazyLock;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue,
};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};

/// A host that catches nothing, cannot block, and names no context.
struct UnnamedHost(AtomicU64);

impl ExecutionHost for UnnamedHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: PanicPayload) -> ! {
    panic!("a host that catches nothing has nothing to raise again")
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    self.0.fetch_add(1, Ordering::Relaxed)
  }
}

static HOST: UnnamedHost = UnnamedHost(AtomicU64::new(0));

define_execution_host!(HOST);

/// The default boundary: it names no context either.
#[derive(Default)]
struct QueueBoundary(Mutex<VecDeque<Envelope>>);

impl ShardBoundary for QueueBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().unwrap().is_empty()
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

const IN_CHILD: &str = "FRAKTOR_CUSTOM_QUEUE_UNNAMED_HOST_CHILD";
const MAILBOX: &str = "sends-to-its-actor";
const CALLING: &str = "calling";
const TEAM: &str = "team";
const ROUTER_HEAD: &str = "calling-router-head";

/// The method of the queue that sends.
#[derive(Clone, Copy, Debug, PartialEq)]
enum At {
  Classify,
  Enqueue,
  EnqueueFirst,
  Dequeue,
  Drain,
}

/// What it sends to its own actor.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Send {
  Stop,
  Watch,
  Tell,
  /// Ends the whole system, and drives it to its end from inside the queue.
  Terminate,
}

const SENDS: [Send; 3] = [Send::Stop, Send::Watch, Send::Tell];

/// What the queue does once, and where it finds its actor.
#[derive(Default)]
struct Plan {
  system: OnceLock<WeakActorSystem>,
  own: OnceLock<ActorRef>,
  bystander: OnceLock<ActorRef>,
  armed: Mutex<Option<(At, Send)>>,
}

impl Plan {
  fn at(&self, at: At) {
    let Some(send) = self.armed.lock().unwrap().take_if(|(when, _)| *when == at).map(|(_, send)| send) else {
      return;
    };
    let own = self.own.get().unwrap();
    let system = self.system.get().unwrap();
    match send {
      | Send::Stop => system.stop(own),
      | Send::Watch => system.watch(own, self.bystander.get().unwrap()),
      | Send::Tell => own.tell("reentrant", own.no_sender()),
      | Send::Terminate => {
        drop(system.terminate());
        system.run_until_idle();
      },
    }
  }
}

/// Leaves `closes_on_drain` at its default, as a queue written for Pekko's
/// `MessageQueue` does.
struct Queue {
  inner: UnboundedQueue,
  plan: Arc<Plan>,
}

impl MessageQueue for Queue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.plan.at(At::Classify);
    self.inner.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.plan.at(At::Enqueue);
    self.inner.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.plan.at(At::Dequeue);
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
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(Queue { inner: UnboundedQueue::new(locks), plan: Arc::clone(&self.0) })
  }
}

type Events = Arc<Mutex<Vec<String>>>;

fn note(events: &Events, event: impl Into<String>) {
  events.lock().unwrap().push(event.into());
}

/// The actor behind the queue. It stashes "held" once.
struct Child {
  events: Events,
  stashed: bool,
}

impl Actor for Child {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&str>() {
      | Some(&"held") if !self.stashed => {
        self.stashed = true;
        context.stash()?;
      },
      | Some(&"unstash") => context.unstash_all(),
      | Some(text) => note(&self.events, *text),
      | None => {},
    }
    Ok(())
  }
}

/// Creates the actor of the queue when it starts. A stop of a child is a
/// system message to the child itself, while a stop of a top-level actor goes
/// through its guardian.
struct Parent {
  child: Props,
  children: Children,
}

type Children = Arc<Mutex<Option<ActorRef>>>;

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.children.lock().unwrap() = Some(context.actor_of(self.child.clone(), "child").unwrap());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Bystander;

impl Actor for Bystander {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Watches the actor it is sent, and notes its end and every dead letter.
struct Observer(Events);

impl Actor for Observer {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(target) = message.downcast_ref::<ActorRef>() {
      context.watch(target)?;
    } else if message.downcast_ref::<Terminated>().is_some() {
      note(&self.0, "terminated");
    } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      if let Some(text) = letter.message().downcast_ref::<&str>() {
        note(&self.0, format!("dead:{text}"));
      }
    }
    Ok(())
  }
}

struct Stage {
  system: ActorSystem,
  plan: Arc<Plan>,
  events: Events,
  observer: ActorRef,
}

impl Stage {
  fn new() -> Self {
    let plan = Arc::new(Plan::default());
    let kind = || MailboxKind::Custom(Arc::new(Factory(Arc::clone(&plan))), MailboxSemantics::Unbounded);
    let mut settings = DispatchSettings::new();
    settings.set_mailbox_kind(MAILBOX, kind());
    settings.set_dispatcher_mailbox_kind(ROUTER_HEAD, kind());
    settings.set_dispatcher_mailbox_kind(TEAM, kind());
    let dispatcher = |id: &str, kind| DispatcherConfig { id: id.to_string(), kind };
    let dispatchers = Dispatchers::new(vec![
      dispatcher(CALLING, DispatcherKind::CallingThread),
      dispatcher(ROUTER_HEAD, DispatcherKind::CallingThread),
      dispatcher(TEAM, DispatcherKind::Balancing),
    ]);
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("UnnamedHost", Arc::new(QueueBoundary::default()), setup);
    let events = Events::default();
    let noted = Arc::clone(&events);
    let observer = system.actor_of(Props::new(move || Observer(Arc::clone(&noted))));
    assert!(system.event_stream().subscribe(Some(observer.clone()), EventClass::of::<DeadLetter>()));
    let bystander = system.actor_of(Props::new(|| Bystander));
    plan.bystander.set(bystander).ok().unwrap();
    plan.system.set(system.downgrade()).ok().unwrap();
    system.run_until_idle();
    Self { system, plan, events, observer }
  }

  /// Creates the actor of the queue below the user guardian. It starts with
  /// the next `run`, and keeps what it is sent until then.
  fn starting(&mut self, props: Props) -> ActorRef {
    let own = self.system.actor_of(props);
    self.observe(own)
  }

  /// Creates and starts the actor of the queue as the child of another actor.
  fn started(&mut self, props: Props) -> ActorRef {
    let children = Children::default();
    let created = Arc::clone(&children);
    self.system.actor_of(Props::new(move || Parent { child: props.clone(), children: Arc::clone(&created) }));
    self.run();
    let own = children.lock().unwrap().take().expect("the parent creates its child");
    let own = self.observe(own);
    self.run();
    own
  }

  fn observe(&mut self, own: ActorRef) -> ActorRef {
    self.plan.own.set(own.clone()).ok().unwrap();
    self.tell(&self.observer, own.clone());
    own
  }

  /// An actor whose own mailbox, or whose team, has the queue.
  fn child(&self, dispatcher: Option<&str>) -> Props {
    let events = Arc::clone(&self.events);
    let props = Props::new(move || Child { events: Arc::clone(&events), stashed: false });
    match dispatcher {
      | Some(TEAM) => props.with_dispatcher(TEAM),
      | Some(dispatcher) => props.with_mailbox(MAILBOX).with_dispatcher(dispatcher),
      | None => props.with_mailbox(MAILBOX),
    }
  }

  fn arm(&self, at: At, send: Send) {
    *self.plan.armed.lock().unwrap() = Some((at, send));
  }

  fn tell<M: Any + marker::Send + Sync>(&self, target: &ActorRef, message: M) {
    target.tell(message, self.system.dead_letters());
  }

  fn run(&mut self) {
    self.system.run_until_idle();
  }

  /// Stops the actor unless its queue did, sends it one more message, and
  /// checks that it ended once and that each of `texts` arrived once, at the
  /// actor or at dead letters.
  fn ends(mut self, own: &ActorRef, case: (At, Send), texts: &[&str]) {
    self.run();
    let (_, send) = case;
    let ended = self.events.lock().unwrap().iter().any(|event| event == "terminated");
    // The queue stops its actor in every case, but for its drain, in which the
    // actor is stopping already.
    assert_eq!(ended, send == Send::Stop || case.0 == At::Drain, "{case:?}: {:?}", self.events.lock().unwrap());
    self.system.stop(own);
    self.run();
    self.tell(own, "late");
    self.run();
    assert!(self.plan.armed.lock().unwrap().is_none(), "{case:?}: the queue was not called there");
    let events = self.events.lock().unwrap().clone();
    assert_eq!(events.iter().filter(|event| *event == "terminated").count(), 1, "{case:?}: {events:?}");
    let mut texts = texts.to_vec();
    if send == Send::Tell {
      texts.push("reentrant");
    }
    for text in &texts {
      let arrivals = events.iter().filter(|event| event.trim_start_matches("dead:") == *text).count();
      assert_eq!(arrivals, 1, "{case:?}: {text} in {events:?}");
    }
    assert!(events.contains(&"dead:late".to_string()), "{case:?}: {events:?}");
  }
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite()).map_or(1.0, |factor| factor.max(1.0)))
}

/// Runs `body` in a child process of this binary, and fails when it ends with
/// an error or does not end.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let mut child = Command::new(env::current_exe().unwrap())
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .stdout(Stdio::piped())
    .spawn()
    .unwrap();
  let deadline = Instant::now() + dilated(Duration::from_secs(20));
  let status = loop {
    if let Some(status) = child.try_wait().unwrap() {
      break status;
    }
    if Instant::now() >= deadline {
      child.kill().unwrap();
      child.wait().unwrap();
      panic!("{name} did not end");
    }
    thread::sleep(dilated(Duration::from_millis(10)));
  };
  let output = io::read_to_string(child.stdout.take().unwrap()).unwrap();
  assert!(status.success(), "{name} ended with {status}");
  assert!(output.contains("1 passed"), "the child ran no test: {output}");
}

/// The queue of a started actor sends from `at`.
fn a_started_actor(dispatcher: Option<&str>, at: At) {
  for send in SENDS {
    let mut stage = Stage::new();
    let props = stage.child(dispatcher);
    let own = stage.started(props);
    let texts: &[&str] = match at {
      | At::Drain => {
        stage.arm(at, send);
        stage.system.stop(&own);
        &[]
      },
      | At::EnqueueFirst => {
        stage.tell(&own, "held");
        stage.run();
        stage.arm(at, send);
        stage.tell(&own, "unstash");
        &["held"]
      },
      | At::Classify | At::Enqueue | At::Dequeue => {
        stage.arm(at, send);
        stage.tell(&own, "message");
        &["message"]
      },
    };
    stage.ends(&own, (at, send), texts);
  }
}

/// The queue sends while the messages that waited for the start of its actor
/// move into it.
fn an_actor_that_starts(dispatcher: Option<&str>) {
  for send in SENDS {
    let mut stage = Stage::new();
    stage.arm(At::Enqueue, send);
    let props = stage.child(dispatcher);
    let own = stage.starting(props);
    stage.tell(&own, "kept");
    stage.tell(&own, "kept too");
    stage.ends(&own, (At::Enqueue, send), &["kept", "kept too"]);
  }
}

#[test]
fn a_send_from_drain_returns() {
  in_a_child_process("a_send_from_drain_returns", || a_started_actor(None, At::Drain));
}

#[test]
fn a_send_from_enqueue_returns() {
  in_a_child_process("a_send_from_enqueue_returns", || a_started_actor(None, At::Enqueue));
}

#[test]
fn a_send_from_enqueue_first_returns() {
  in_a_child_process("a_send_from_enqueue_first_returns", || a_started_actor(None, At::EnqueueFirst));
}

#[test]
fn a_send_from_classify_or_dequeue_returns() {
  in_a_child_process("a_send_from_classify_or_dequeue_returns", || {
    a_started_actor(None, At::Classify);
    a_started_actor(None, At::Dequeue);
  });
}

#[test]
fn a_send_from_the_enqueue_of_a_kept_message_returns() {
  in_a_child_process("a_send_from_the_enqueue_of_a_kept_message_returns", || {
    an_actor_that_starts(None);
    an_actor_that_starts(Some(CALLING));
  });
}

#[test]
fn a_send_from_the_queue_of_a_calling_thread_actor_returns() {
  in_a_child_process("a_send_from_the_queue_of_a_calling_thread_actor_returns", || {
    for at in [At::Classify, At::Enqueue, At::EnqueueFirst, At::Dequeue, At::Drain] {
      a_started_actor(Some(CALLING), at);
    }
  });
}

/// The head of a router keeps its messages on its queue until it has started.
#[test]
fn a_send_from_the_queue_of_a_router_head_returns() {
  in_a_child_process("a_send_from_the_queue_of_a_router_head_returns", || {
    for send in [Send::Stop, Send::Watch] {
      let mut stage = Stage::new();
      let router = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(ROUTER_HEAD);
      stage.arm(At::Enqueue, send);
      let props = stage.child(None).with_router(router);
      let own = stage.starting(props);
      stage.tell(&own, "buffered");
      stage.ends(&own, (At::Enqueue, send), &["buffered"]);
    }
  });
}

/// The members of a balancing team put their messages on the queue of the team
/// (`BalancingDispatcher.scala:106-109`), which outlives each of them.
#[test]
fn a_send_from_the_queue_of_a_team_returns() {
  in_a_child_process("a_send_from_the_queue_of_a_team_returns", || {
    for send in SENDS {
      let mut stage = Stage::new();
      let props = stage.child(Some(TEAM));
      let own = stage.started(props);
      stage.arm(At::Enqueue, send);
      stage.tell(&own, "message");
      stage.run();
      assert!(stage.plan.armed.lock().unwrap().is_none(), "{send:?}: the queue was not called");
      stage.system.stop(&own);
      stage.run();
      let events = stage.events.lock().unwrap();
      assert_eq!(events.iter().filter(|event| *event == "terminated").count(), 1, "{send:?}: {events:?}");
      assert_eq!(events.contains(&"message".to_string()), send != Send::Stop, "{send:?}: {events:?}");
    }
  });
}

/// The end of the system closes every mailbox and every team. Here the thread
/// that is inside the queue drives it, so nothing may wait for that thread.
#[test]
fn a_queue_may_end_its_system() {
  in_a_child_process("a_queue_may_end_its_system", || {
    for dispatcher in [None, Some(CALLING), Some(TEAM)] {
      let mut stage = Stage::new();
      let props = stage.child(dispatcher);
      let own = stage.started(props);
      stage.arm(At::Enqueue, Send::Terminate);
      stage.tell(&own, "message");
      stage.run();
      assert!(stage.plan.armed.lock().unwrap().is_none(), "{dispatcher:?}: the queue was not called");
      assert!(stage.system.is_terminated(), "{dispatcher:?}: the system did not end");
    }
  });
}
