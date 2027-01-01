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

//! Effects of a `BehaviorTestKit` that are the last to hold two values whose drops panic (#3933).
//!
//! A second panic while the first one unwinds would abort the process. So every case runs in a child
//! process of this binary, whose end is part of the check. Pekko's effects keep the same values side by
//! side (`Effect.scala:55-58,272-278`) and leave them to the garbage collector.

use std::env;
use std::error::Error;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_actor_typed_kernel::timer::{TimerKey, TimerScheduler};
use fraktor_testkit_typed::behavior_test_kit::effect::Effect;
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, TestInbox};

const IN_CHILD: &str = "FRAKTOR_LEFTOVER_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("behavior_test_kit_leftover_drop_test::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Counts the drops of the copies of a value. They panic once it is armed.
#[derive(Clone, Default)]
struct Drops(Arc<AtomicUsize>);

/// The drops panic from this count on.
const ARMED: usize = 1000;

impl Drops {
  fn arm(&self) {
    self.0.store(ARMED, Ordering::SeqCst);
  }

  /// How many values were dropped since [`arm`](Self::arm).
  fn count(&self) -> usize {
    self.0.load(Ordering::SeqCst) - ARMED
  }
}

/// A value of the user whose drop panics once its counter is armed.
#[derive(Clone)]
struct Held(Drops);

impl Drop for Held {
  fn drop(&mut self) {
    let before = self.0 .0.fetch_add(1, Ordering::SeqCst);
    assert!(before < ARMED, "the drop of a value panics (expected)");
  }
}

#[derive(Clone)]
#[expect(dead_code, reason = "a question is only dropped here, nobody answers it")]
struct Question(ActorRef<u32>, Held);

/// The effect keeps a copy of the question next to the function that maps the answer.
#[test]
fn an_ask_that_was_initiated_drops_its_question_and_its_mapper() {
  in_a_child_process("an_ask_that_was_initiated_drops_its_question_and_its_mapper", || {
    let drops = Drops::default();
    let held = Held(drops.clone());
    let target = TestInbox::<Question>::new();
    let asked = target.actor_ref().clone();
    let mut kit = BehaviorTestKit::new(Behaviors::receive(move |ctx, (): ()| {
      let (question, mapper) = (held.clone(), held.clone());
      let answered = move |_: Result<u32, Arc<dyn Error + Send + Sync>>| {
        let _mapper = &mapper;
      };
      ctx.ask(&asked, Duration::from_secs(1), move |to| Question(to, question), answered);
      Behaviors::same()
    }));
    kit.run(());
    let effect = kit.retrieve_effect();
    assert!(matches!(effect, Effect::AskInitiated(_)), "the kit records the ask");
    drop(target.receive_message());
    drop((kit, target));

    drops.arm();
    drop(effect);

    assert_eq!(drops.count(), 2, "the question and the mapper go once");
  });
}

#[derive(Clone)]
enum Timed {
  Start(Held),
  CancelAll,
}

fn timers() -> BehaviorTestKit<Timed> {
  BehaviorTestKit::new(Behaviors::with_timers(|timers| {
    Behaviors::receive(move |_, message: Timed| {
      match message {
        | Timed::Start(held) => {
          for key in ["first", "second"] {
            let message = Timed::Start(held.clone());
            timers.start_single_timer(key, message, Duration::from_secs(1)).expect("the scheduler takes the timer");
          }
        },
        | Timed::CancelAll => timers.cancel_all(),
      }
      Behaviors::same()
    })
  }))
}

/// The effect keeps a copy of its message next to the function that sends the timer, and that function
/// keeps the messages of all timers that still run.
#[test]
fn a_timer_that_was_scheduled_drops_its_message_and_the_running_timers() {
  in_a_child_process("a_timer_that_was_scheduled_drops_its_message_and_the_running_timers", || {
    let drops = Drops::default();
    let mut kit = timers();
    kit.run(Timed::Start(Held(drops.clone())));
    let effect = kit.retrieve_effect();
    assert!(matches!(effect, Effect::TimerScheduled(_)), "the kit records the timer");
    drop(kit);

    drops.arm();
    drop(effect);

    assert_eq!(drops.count(), 3, "the copy of the effect and the messages of both timers go once");
  });
}

#[test]
fn cancelled_timers_drop_their_messages() {
  in_a_child_process("cancelled_timers_drop_their_messages", || {
    let drops = Drops::default();
    let mut kit = timers();
    kit.run(Timed::Start(Held(drops.clone())));
    drop(kit.retrieve_all_effects());

    drops.arm();
    kit.run(Timed::CancelAll);

    assert_eq!(drops.count(), 2, "the messages of both timers go once");
    assert!(matches!(kit.retrieve_effect(), Effect::TimerCancelled(_)), "the kit goes on");
  });
}

/// Returns a kit, and the timers of its actor for calls from outside its behavior.
fn kit_and_timers() -> (BehaviorTestKit<Timed>, TimerScheduler<Timed>) {
  let handed = Arc::new(Mutex::new(None));
  let slot = Arc::clone(&handed);
  let kit = BehaviorTestKit::new(Behaviors::with_timers(move |timers: TimerScheduler<Timed>| {
    *slot.lock().expect("the slot of the timers") = Some(timers);
    Behaviors::receive(|_, _: Timed| Behaviors::same())
  }));
  let timers = handed.lock().expect("the slot of the timers").take().expect("the behavior has started");
  (kit, timers)
}

/// A key that does something when it is compared. All of these keys are equal.
struct Compared<F, V>(F, V);

impl<F: Fn(), V> PartialEq for Compared<F, V> {
  fn eq(&self, _: &Self) -> bool {
    (self.0)();
    true
  }
}

impl<F: Fn(), V> Eq for Compared<F, V> {}

impl<F, V> Hash for Compared<F, V> {
  fn hash<H: Hasher>(&self, _: &mut H) {}
}

impl<F, V> fmt::Debug for Compared<F, V> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("Compared")
  }
}

/// `Eq` cancels the timers while a lookup reads their map, which is then the last to hold the messages.
#[test]
fn a_lookup_drops_the_messages_of_the_timers_that_the_eq_of_its_key_cancels() {
  in_a_child_process("a_lookup_drops_the_messages_of_the_timers_that_the_eq_of_its_key_cancels", || {
    let drops = Drops::default();
    let (mut kit, timers) = kit_and_timers();
    let key = || {
      let timers = timers.clone();
      TimerKey::new(Compared(move || timers.cancel_all(), ()))
    };
    for key in [key(), TimerKey::from("other")] {
      let message = Timed::Start(Held(drops.clone()));
      timers.start_single_timer(key, message, Duration::from_secs(1)).expect("the scheduler takes the timer");
    }
    drop(kit.retrieve_all_effects());

    drops.arm();
    let active = timers.is_timer_active(key());

    assert!(active, "the lookup sees the timers from before the comparison");
    assert_eq!(drops.count(), 2, "the messages of both timers go once");
    assert_eq!(kit.retrieve_all_effects().len(), 2, "both timers are cancelled");
  });
}

/// The map keeps the key object of a start, and may be the last to hold it next to the message.
#[test]
fn a_cancelled_timer_drops_its_key_and_its_message() {
  in_a_child_process("a_cancelled_timer_drops_its_key_and_its_message", || {
    let drops = Drops::default();
    let (mut kit, timers) = kit_and_timers();
    let key = |held| TimerKey::new(Compared(|| (), held));
    let message = Timed::Start(Held(drops.clone()));
    timers
      .start_single_timer(key(Held(drops.clone())), message, Duration::from_secs(1))
      .expect("the scheduler takes the timer");
    drop(kit.retrieve_all_effects());

    drops.arm();
    timers.cancel(key(Held(Drops::default())));

    assert_eq!(drops.count(), 2, "the key and the message go once");
    assert!(matches!(kit.retrieve_effect(), Effect::TimerCancelled(_)), "the kit goes on");
  });
}

/// Another adapter for the same type takes the place of the first one, which then goes before it.
#[test]
fn a_replaced_message_adapter_drops_what_its_function_holds() {
  in_a_child_process("a_replaced_message_adapter_drops_what_its_function_holds", || {
    let drops = Drops::default();
    let mut kit = BehaviorTestKit::new(Behaviors::receive(|ctx, held: Held| {
      ctx.message_adapter(move |_: u8| held.clone());
      Behaviors::same()
    }));
    kit.run(Held(drops.clone()));
    drop(kit.retrieve_all_effects());

    drops.arm();
    kit.run(Held(drops.clone()));

    assert_eq!(drops.count(), 1, "only the first function goes");
    assert!(matches!(kit.retrieve_effect(), Effect::MessageAdapter(_)), "the kit goes on");
    drop(kit);
    assert_eq!(drops.count(), 2, "the second function goes with the kit");
  });
}

#[test]
fn message_adapters_of_a_kit_drop_what_their_functions_hold() {
  in_a_child_process("message_adapters_of_a_kit_drop_what_their_functions_hold", || {
    let drops = Drops::default();
    let mut kit = BehaviorTestKit::new(Behaviors::receive(|ctx, held: Held| {
      let second = held.clone();
      ctx.message_adapter(move |_: u8| held.clone());
      ctx.message_adapter(move |_: u16| second.clone());
      Behaviors::same()
    }));
    kit.run(Held(drops.clone()));
    drop(kit.retrieve_all_effects());

    drops.arm();
    drop(kit);

    assert_eq!(drops.count(), 2, "both functions go once");
  });
}
