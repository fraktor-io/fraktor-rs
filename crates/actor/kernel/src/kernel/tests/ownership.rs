// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The handles a message holds on its way to an actor (condition 1 of the
//! ownership model, design of #234 section 11.11.7), read from the test side.
//!
//! A test reads the strong counts where it holds control: after the sends,
//! inside `receive`, and once the system is idle. A clone made and dropped
//! inside one kernel call is not visible here; `scripts/condition_one_coverage.py`
//! counts those from the execution counts of an instrumented run of the same
//! tests with two message counts.

extern crate std;

use alloc::{boxed::Box, collections::VecDeque, vec};
use std::{
  env,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
  },
};

use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings,
  actor::actor_system::ActorSystem,
  actor::setup::ActorSystemSetup,
  actor::{
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    logging::{LoggerSpec, LoggersSetup},
    Actor, ActorContext, Props,
  },
  dispatch::{mailbox::Mailbox, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ActorCell,
  message::Message,
  sync::{Arc, Weak},
  tests::{ChannelBoundary, CondvarSignal},
};

use crate::kernel::actor::supervision::ActorError;
use core::{mem, time::Duration};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal, WakeSignalFactory,
};
use std::eprintln;

/// The number of messages a test sends; the coverage run sets it to two
/// values and reads the difference.
fn messages() -> usize {
  env::var("FRAKTOR_CONDITION_ONE_MESSAGES").map_or(1000, |count| count.parse().expect("a message count"))
}

fn system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

struct Sink;

impl Actor for Sink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Records the most strong handles its own mailbox had while it received.
#[derive(Clone, Default)]
struct MailboxProbe {
  mailbox: Arc<Mutex<Option<Weak<Mailbox<ActorCell>>>>>,
  most: Arc<AtomicUsize>,
}

impl MailboxProbe {
  fn props(&self) -> Props {
    let probe = self.clone();
    Props::new(move || probe.clone())
  }

  fn watch(&self, actor: &ActorRef) {
    *self.mailbox.lock().unwrap() = Some(actor.mailbox_weak());
  }

  fn most(&self) -> usize {
    self.most.load(Ordering::SeqCst)
  }
}

impl Actor for MailboxProbe {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    if let Some(mailbox) = self.mailbox.lock().unwrap().as_ref() {
      self.most.fetch_max(Weak::strong_count(mailbox), Ordering::SeqCst);
    };
    Ok(())
  }
}

/// The strong counts of the handles a send shares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Held {
  target_mailbox: usize,
  sender: usize,
}

impl Held {
  fn of(target: &ActorRef, sender: &ActorRef) -> Self {
    Self { target_mailbox: target.mailbox_strong_count(), sender: sender.handle_strong_count() }
  }
}

// S1: messages from outside to one actor, then `run_until_idle`. Only the
// first send wins the reservation.
#[test]
fn s1_queued_messages_hold_only_their_sender() {
  let n = messages();
  let mut system = system("ConditionOneS1");
  let probe = MailboxProbe::default();
  let target = system.actor_of(probe.props());
  // The actor starts in its own run (Pekko's `Create`), before the sends.
  system.run_until_idle();
  probe.watch(&target);
  let sender = system.dead_letters();
  let idle = Held::of(&target, &sender);

  for _ in 0..n {
    target.tell(1_u32, sender.clone());
  }
  let queued = Held::of(&target, &sender);
  system.run_until_idle();
  let after = Held::of(&target, &sender);

  eprintln!("condition 1, S1 ({n} messages): idle {idle:?}, queued {queued:?}, most in receive {}", probe.most());
  assert_eq!(
    queued,
    Held { target_mailbox: idle.target_mailbox + 1, sender: idle.sender + n },
    "a queued message holds its sender and not its recipient; the first send reserves one run"
  );
  assert_eq!(probe.most(), idle.target_mailbox + 1, "a run holds one handle of the mailbox while it delivers");
  assert_eq!(after, idle, "a clone leaked");
}

// A message sent without a sender names the dead letters only once the actor
// asks for the sender (`ActorCell.scala:615-619`).
#[test]
fn s1_queued_messages_from_nobody_hold_no_handle() {
  let n = messages();
  let mut system = system("ConditionOneNoSender");
  let probe = MailboxProbe::default();
  let target = system.actor_of(probe.props());
  system.run_until_idle();
  let dead_letters = system.dead_letters();
  let idle = Held::of(&target, &dead_letters);

  for _ in 0..n {
    target.tell(1_u32, target.no_sender());
  }
  let queued = Held::of(&target, &dead_letters);
  system.run_until_idle();

  assert_eq!(queued, Held { target_mailbox: idle.target_mailbox + 1, ..idle }, "a queued message shares no handle");
  assert_eq!(Held::of(&target, &dead_letters), idle, "a clone leaked");
}

// Sends to itself while it runs, so its own send never wins the reservation.
struct SelfSender {
  me: Arc<Mutex<Option<ActorRef>>>,
  left: usize,
}

impl Actor for SelfSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    if self.left > 0 {
      self.left -= 1;
      let me = self.me.lock().unwrap();
      context.tell(me.as_ref().expect("the handle is set before the first message"), 1_u32);
    };
    Ok(())
  }
}

// S3: an actor that sends to itself, driven by `run_one` as the testkit does.
#[test]
fn s3_a_send_to_itself_under_run_one_releases_its_handles() {
  let n = messages();
  let mut system = system("ConditionOneS3");
  let me = Arc::new(Mutex::new(None));
  let slot = Arc::clone(&me);
  let actor = system.actor_of(Props::new(move || SelfSender { me: Arc::clone(&slot), left: n }));
  system.run_until_idle();
  *me.lock().unwrap() = Some(actor.clone());
  let strong_before = actor.mailbox_strong_count();
  actor.tell(0_u32, system.dead_letters());
  assert!(system.run_one(), "the first message");

  let mut handled = 0;
  while system.run_one() {
    handled += 1;
  }

  assert_eq!(handled, n);
  assert_eq!(actor.mailbox_strong_count(), strong_before, "a clone of the mailbox leaked");
  *me.lock().unwrap() = None;
}

// The testkit's way: one message from outside, then `run_one`, so every send
// finds the actor idle and wins the reservation.
#[test]
fn testkit_a_send_that_wins_the_reservation_releases_its_run() {
  let n = messages();
  let mut system = system("ConditionOneTestkit");
  let target = system.actor_of(Props::new(|| Sink));
  system.run_until_idle();
  let sender = system.dead_letters();
  let strong_before = target.mailbox_strong_count();

  for _ in 0..n {
    target.tell(1_u32, sender.clone());
    assert!(system.run_one());
  }

  assert_eq!(target.mailbox_strong_count(), strong_before, "a clone of the mailbox leaked");
}

/// An executor without threads. It keeps each ticket until the test runs it.
#[derive(Clone, Default)]
pub(super) struct HeldTickets(Arc<Mutex<VecDeque<Runnable>>>);

impl HeldTickets {
  pub(super) fn holds_one(&self) -> bool {
    self.0.lock().unwrap().len() == 1
  }

  pub(super) fn run_next(&self) -> bool {
    let ticket = self.0.lock().unwrap().pop_front();
    ticket.map(Runnable::run).is_some()
  }
}

impl DispatcherExecutor for HeldTickets {
  fn execute(&self, ticket: Runnable) -> Result<(), ExecutionFailure> {
    self.0.lock().unwrap().push_back(ticket);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for HeldTickets {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

/// The messages one ticket of [`pooled_system`] may deliver.
const POOL_THROUGHPUT: u32 = 5;

/// A system whose actors run only when the test runs a ticket of `tickets`.
pub(super) fn pooled_system(name: &str, tickets: &HeldTickets) -> ActorSystem {
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(tickets.clone()),
    Throughput::new(POOL_THROUGHPUT),
  );
  // The default logger answers from an actor, whose ticket nobody would run.
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(dispatchers)
    .with_setup(CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(Duration::from_millis(1)))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

// The way of a thread pool: every send finds the actor idle, its run waits in
// the mailbox, and the executor gets that mailbox.
#[test]
fn pooled_a_send_that_wins_the_reservation_hands_its_mailbox_over() {
  let n = messages();
  let tickets = HeldTickets::default();
  let mut system = pooled_system("ConditionOnePooled", &tickets);
  let target = system.actor_of(Props::new(|| Sink));
  while tickets.run_next() {}
  let sender = system.dead_letters();
  let strong_before = target.mailbox_strong_count();

  for _ in 0..n {
    target.tell(1_u32, sender.clone());
    assert!(tickets.run_next(), "the send hands the executor a ticket");
  }

  assert_eq!(target.mailbox_strong_count(), strong_before, "a clone of the mailbox leaked");
}

// A batch through a thread pool: only the first send wins the reservation, and
// each run that leaves messages reserves the mailbox again and hands the
// executor one more ticket.
#[test]
fn pooled_a_run_that_leaves_messages_hands_its_mailbox_over_again() {
  let n = messages();
  let tickets = HeldTickets::default();
  let mut system = pooled_system("ConditionOnePooledBatch", &tickets);
  let target = system.actor_of(Props::new(|| Sink));
  while tickets.run_next() {}
  let sender = system.dead_letters();
  let strong_before = target.mailbox_strong_count();

  for _ in 0..n {
    target.tell(1_u32, sender.clone());
  }
  let mut runs = 0;
  while tickets.run_next() {
    runs += 1;
  }

  assert_eq!(runs, n.div_ceil(POOL_THROUGHPUT as usize), "one ticket for the messages of one run");
  assert_eq!(target.mailbox_strong_count(), strong_before, "a clone of the mailbox leaked");
}

// Sends every message it receives back to its peer, until the count runs out.
struct Bouncer {
  peer: Arc<Mutex<Option<ActorRef>>>,
  left: Arc<AtomicUsize>,
}

impl Actor for Bouncer {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    if self.left.load(Ordering::SeqCst) > 0 {
      self.left.fetch_sub(1, Ordering::SeqCst);
      let peer = self.peer.lock().unwrap();
      context.tell(peer.as_ref().expect("the peer is set"), 1_u32);
    };
    Ok(())
  }
}

// S4: two actors send to each other, so each send finds its peer idle.
#[test]
fn s4_two_actors_that_answer_each_other_release_their_handles() {
  let n = messages();
  let mut system = system("ConditionOneS4");
  let left = Arc::new(AtomicUsize::new(0));
  let to_b = Arc::new(Mutex::new(None));
  let to_a = Arc::new(Mutex::new(None));
  let (peer, count) = (Arc::clone(&to_b), Arc::clone(&left));
  let a = system.actor_of(Props::new(move || Bouncer { peer: Arc::clone(&peer), left: Arc::clone(&count) }));
  let (peer, count) = (Arc::clone(&to_a), Arc::clone(&left));
  let b = system.actor_of(Props::new(move || Bouncer { peer: Arc::clone(&peer), left: Arc::clone(&count) }));
  system.run_until_idle();
  *to_b.lock().unwrap() = Some(b.clone());
  *to_a.lock().unwrap() = Some(a.clone());
  let strong_before = (a.mailbox_strong_count(), b.mailbox_strong_count());
  left.store(n, Ordering::SeqCst);
  a.tell(0_u32, b.clone());
  system.run_until_idle();

  assert_eq!(left.load(Ordering::SeqCst), 0);
  assert_eq!((a.mailbox_strong_count(), b.mailbox_strong_count()), strong_before, "a clone leaked");
  *to_a.lock().unwrap() = None;
  *to_b.lock().unwrap() = None;
}

// The refused path: a message to a stopped actor goes to dead letters on the
// sender's thread (#286), with nothing left for the executor to route.
#[test]
fn refused_a_send_to_a_stopped_actor_releases_its_handles() {
  let n = messages();
  let setup = ActorSystemSetup::empty().and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let mut system = ActorSystem::with_setup("ConditionOneRefused", Arc::new(ChannelBoundary::new()), setup);
  let target = system.actor_of(Props::new(|| Sink));
  let sender = system.dead_letters();
  system.stop(&target);
  system.run_until_idle();
  let strong_before = target.mailbox_strong_count();

  for _ in 0..n {
    target.tell(1_u32, sender.clone());
  }
  system.run_until_idle();

  assert_eq!(target.mailbox_strong_count(), strong_before, "a clone of the mailbox leaked");
}

// The two paths above for a message without a sender.
#[test]
fn testkit_a_send_from_nobody_that_wins_the_reservation_releases_its_run() {
  let n = messages();
  let mut system = system("ConditionOneTestkitNobody");
  let target = system.actor_of(Props::new(|| Sink));
  system.run_until_idle();
  let dead_letters = system.dead_letters();
  let idle = Held::of(&target, &dead_letters);

  for _ in 0..n {
    target.tell(1_u32, target.no_sender());
    assert!(system.run_one());
  }

  assert_eq!(Held::of(&target, &dead_letters), idle, "a clone leaked");
}

#[test]
fn refused_a_send_from_nobody_to_a_stopped_actor_releases_its_handles() {
  let n = messages();
  let setup = ActorSystemSetup::empty().and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let mut system = ActorSystem::with_setup("ConditionOneRefusedNobody", Arc::new(ChannelBoundary::new()), setup);
  let target = system.actor_of(Props::new(|| Sink));
  let dead_letters = system.dead_letters();
  system.stop(&target);
  system.run_until_idle();
  let stopped = Held::of(&target, &dead_letters);

  for _ in 0..n {
    target.tell(1_u32, target.no_sender());
  }
  system.run_until_idle();

  assert_eq!(Held::of(&target, &dead_letters), stopped, "a clone leaked");
}

// A refused send reaches the `/system/deadLetterListener` actor's mailbox.
// The row counts the sends only, so the system is not torn down: the
// teardown would route the queued dead letters.
#[test]
fn refused_with_the_default_listener_queues_its_dead_letters() {
  let n = messages();
  let mut system = system("ConditionOneDefaultRefused");
  let target = system.actor_of(Props::new(|| Sink));
  let sender = system.dead_letters();
  system.stop(&target);
  system.run_until_idle();

  for _ in 0..n {
    target.tell(1_u32, sender.clone());
  }

  mem::forget(system);
}
