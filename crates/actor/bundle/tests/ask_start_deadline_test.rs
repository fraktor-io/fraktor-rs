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

//! An ask ends at its timeout whether or not anybody looks at it (#2408).
//!
//! Pekko's `PromiseActorRef.apply` schedules the timeout before the question
//! is sent (`pattern/AskSupport.scala:728`), so a reply that comes later finds
//! the address stopped and goes to dead letters (`:616-618`), and the future
//! holds an `AskTimeoutError`, however late it is read. The tests run on a
//! system driven by hand, on one whose actors run on a pool of threads, and,
//! with the feature `tokio`, on one that Tokio drives.

use std::hint;
use std::num::NonZeroUsize;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{AskError, AskFuture};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const TIMEOUT: Duration = Duration::from_millis(100);
const PAST_TIMEOUT: Duration = Duration::from_millis(300);
const LONG: Duration = Duration::from_secs(20);

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// Hands the reply address of each question to the test.
struct HandsAddress(Sender<ActorRef>);

impl Actor for HandsAddress {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.send(context.sender()).unwrap_or(());
    Ok(())
  }
}

struct Asked {
  askee: ActorRef,
  addresses: Receiver<ActorRef>,
  dead: Arc<Mutex<Vec<DeadLetter>>>,
}

impl Asked {
  fn new(system: &mut ActorSystem) -> Self {
    let dead = Arc::new(Mutex::new(Vec::new()));
    let letters = dead.clone();
    let listener = system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        letters.lock().unwrap().push(letter.clone());
      }
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
    let (hand, addresses) = channel();
    let askee = system.actor_of(Props::new(move || HandsAddress(hand.clone())));
    Self { askee, addresses, dead }
  }

  fn ask(&self, timeout: Duration) -> AskFuture {
    self.askee.ask_with_timeout("question", Timeout::new(timeout))
  }

  fn address(&self) -> ActorRef {
    self.addresses.recv_timeout(dilated(LONG)).expect("the question reached the actor")
  }

  /// Waits until `count` dead letters were published, and returns how many
  /// there are.
  fn letters(&self, count: usize) -> usize {
    let limit = Instant::now() + dilated(LONG);
    while self.dead.lock().unwrap().len() < count && Instant::now() < limit {
      thread::sleep(dilated(Duration::from_millis(1)));
    }
    self.dead.lock().unwrap().len()
  }
}

fn pooled_system(name: &str) -> ActorSystem {
  let factory = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// Waits until the reply address has ended, without looking at the ask's future.
/// The scheduler ends the ask on its own thread, so a fixed sleep alone does not
/// say that it has run.
fn wait_until_closed(address: &ActorRef) {
  let limit = Instant::now() + dilated(LONG);
  while !address.is_terminated() {
    assert!(Instant::now() < limit, "the deadline did not end the ask");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

fn assert_timed_out(outcome: &Result<Message, AskError>) {
  assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "expected the ask's timeout, got {outcome:?}");
}

#[test]
fn an_ask_nobody_looks_at_times_out_on_a_system_driven_by_hand() {
  let mut system = ActorSystem::new("ask-start-deadline-hand", Arc::new(ChannelBoundary::new()));
  let asked = Asked::new(&mut system);
  system.run_until_idle();
  let future = asked.ask(dilated(TIMEOUT));
  system.run_until_idle();
  let address = asked.address();

  thread::sleep(dilated(PAST_TIMEOUT));
  wait_until_closed(&address);
  address.tell("late", asked.askee.clone());
  system.run_until_idle();
  thread::sleep(dilated(TIMEOUT));

  assert_timed_out(&future.try_await_result(Duration::ZERO));
  assert_eq!(asked.letters(1), 1, "the late reply is one dead letter");
  drop(system.terminate_and_run());
}

#[test]
fn an_ask_nobody_looks_at_times_out_on_a_system_of_threads() {
  let mut system = pooled_system("ask-start-deadline-pool");
  let asked = Asked::new(&mut system);
  let future = asked.ask(dilated(TIMEOUT));
  let address = asked.address();

  thread::sleep(dilated(PAST_TIMEOUT));
  wait_until_closed(&address);
  address.tell("late", asked.askee.clone());

  assert_timed_out(&future.try_await_result(Duration::ZERO));
  assert_eq!(asked.letters(1), 1, "the late reply is one dead letter");
  drop(system.terminate_and_run());
}

#[test]
fn a_reply_before_the_timeout_is_read_after_it() {
  let mut system = pooled_system("ask-start-deadline-in-time");
  let asked = Asked::new(&mut system);
  let timeout = dilated(Duration::from_secs(1));
  let future = asked.ask(timeout);
  asked.address().tell("in time", asked.askee.clone());

  thread::sleep(timeout + dilated(TIMEOUT));
  let reply = future.try_await_result(Duration::ZERO).expect("the reply came before the timeout");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"in time"));
  assert_eq!(asked.letters(0), 0, "the reply is no dead letter");
  drop(system.terminate_and_run());
}

#[test]
fn a_future_dropped_before_the_timeout_leaves_the_ask_to_end_at_it() {
  let mut system = pooled_system("ask-start-deadline-dropped");
  let asked = Asked::new(&mut system);
  drop(asked.ask(dilated(TIMEOUT)));
  let address = asked.address();

  thread::sleep(dilated(PAST_TIMEOUT));
  wait_until_closed(&address);
  address.tell("late", asked.askee.clone());

  assert_eq!(asked.letters(1), 1, "the address closed at the timeout, with nobody holding the future");
  drop(system.terminate_and_run());
}

/// When the timer ends an ask of `timeout` started at `started`, on the ticks
/// that `a_tick` is one of. The scheduler's thread is not woken for the ask. It
/// takes the timeout in just after its next tick and counts the delay from the
/// tick after that (`LightArrayRevolverScheduler.scala:331-338`, 291-296).
fn timer_ends_at(started: Instant, timeout: Duration, a_tick: Instant) -> Instant {
  let tick = SchedulerSettings::DEFAULT_TICK_DURATION.as_nanos();
  let taken_in = started.duration_since(a_tick).as_nanos().div_ceil(tick);
  let ticks = u32::try_from(taken_in + 1 + timeout.as_nanos() / tick).expect("a short test");
  a_tick + SchedulerSettings::DEFAULT_TICK_DURATION * ticks
}

/// Replies sent from right after the question to well after the tick that ends
/// the ask, most of them close to that tick: the reply and the timer's threads
/// race, and exactly one of them ends each ask.
/// The reply is handled in `tell`, so the read after it does not race with it.
#[test]
fn a_reply_that_meets_the_timeout_ends_the_ask_once() {
  const ASKS: usize = 200;
  let mut system = pooled_system("ask-start-deadline-race");
  let asked = Asked::new(&mut system);
  let timeout = dilated(SchedulerSettings::DEFAULT_TICK_DURATION);
  let near = Duration::from_micros(200);
  assert_timed_out(&asked.ask(timeout).try_await_result(dilated(LONG)));
  let a_tick = Instant::now();
  drop(asked.address());
  let mut timed_out = 0;
  for index in 0..ASKS {
    let started = Instant::now();
    let future = asked.ask(timeout);
    let address = asked.address();
    let ends_at = timer_ends_at(started, timeout, a_tick);
    let reply_at = [started, ends_at - near, ends_at, ends_at + near, ends_at + dilated(near * 10)];
    while Instant::now() < reply_at[index % reply_at.len()] {
      hint::spin_loop();
    }
    address.tell("meets the timeout", asked.askee.clone());
    let first = future.try_await_result(dilated(LONG));
    match &first {
      | Ok(reply) => assert_eq!(reply.downcast_ref::<&str>(), Some(&"meets the timeout")),
      | Err(_) => {
        assert_timed_out(&first);
        timed_out += 1;
      },
    }
    let again = future.try_await_result(Duration::ZERO);
    assert_eq!(first.is_ok(), again.is_ok(), "the outcome of ask {index} is final");
  }
  assert!((1..ASKS).contains(&timed_out), "both sides win some asks: {timed_out} of {ASKS} timed out");
  assert_eq!(asked.letters(timed_out), timed_out, "a reply is a dead letter when its ask timed out");
  thread::sleep(dilated(TIMEOUT));
  assert_eq!(asked.letters(timed_out), timed_out, "and only then, and once");
  drop(system.terminate_and_run());
}

#[cfg(feature = "tokio")]
mod on_tokio {
  use super::{assert_timed_out, dilated, ActorSystem, Asked, LONG, PAST_TIMEOUT, TIMEOUT};
  use fraktor_actor::adaptor::TokioRuntimeSetup;
  use tokio::runtime::Builder;
  use tokio::time::{sleep, timeout};

  #[test]
  fn an_ask_nobody_polls_times_out_on_tokio() {
    let runtime = Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("a tokio runtime");
    let setup = TokioRuntimeSetup::new(runtime.handle().clone());
    let mut system = ActorSystem::create_with_setup("ask-start-deadline-tokio", setup).expect("the system starts");
    let asked = Asked::new(&mut system);
    runtime.block_on(async {
      let future = asked.ask(dilated(TIMEOUT));
      let address = asked.address();
      sleep(dilated(PAST_TIMEOUT)).await;
      super::wait_until_closed(&address);
      address.tell("late", asked.askee.clone());
      let outcome = timeout(dilated(LONG), future).await.expect("the ask has ended");
      assert_timed_out(&outcome);
      assert_eq!(asked.letters(1), 1, "the late reply is one dead letter");
      timeout(dilated(LONG), system.terminate())
        .await
        .expect("the system ends within the limit")
        .expect("the system ends without a failure");
    });
  }
}
