// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `ActorContext::ask` completes in a build of `fraktor-actor-typed-kernel` without
//! its `blocking-api` feature. Pekko's
//! `ActorContextImpl.ask` never blocks (`ActorContextImpl.scala:230-234`).
//! This crate depends on `fraktor-actor-typed-kernel` without the feature, in both its
//! default (no_std) and `--features std` runs.

extern crate alloc;

use alloc::{format, string::String, sync::Arc, vec, vec::Vec};
use core::{
  error::Error,
  fmt, hint, mem,
  sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  panic::{self, AssertUnwindSafe},
  thread,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::DeadLetter,
    logging::{LoggerSpec, LoggersSetup},
    scheduler::{Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, ClockSetup, SchedulerSetup},
    Status,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::Clock;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem as TypedActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  eventstream::DeadLetter as TypedDeadLetter,
};
use no_std_reentry_verify::LocalBoundary;
use spin::Mutex;

/// The timeout of each ask, on the clock that the test moves.
const TIMEOUT: Duration = Duration::from_secs(3);
/// How often two threads reply to one ask at the same time.
const REPLIES_AT_ONCE: usize = 500;
/// What the watcher of the reply reference records.
const ENDED: &str = "the reply reference ended";

#[derive(Clone)]
struct Question {
  reply_to: ActorRef<String>,
}

fn responder() -> Behavior<Question> {
  Behaviors::receive_message(|Question { reply_to }| {
    reply_to.tell(String::from("answer"));
    Behaviors::same()
  })
}

/// Milliseconds that the test moves on.
#[derive(Default)]
struct HandClock(AtomicU64);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::Relaxed))
  }
}

/// Whether a timeout of a [`HandScheduler`] is cancelled.
#[derive(Default)]
struct Reservation(AtomicBool);

impl Cancellable for Reservation {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::Relaxed)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::Relaxed)
  }
}

/// A scheduler whose timeouts come when the test says so, as the thread of a
/// timer may run them at any time. It takes none when it is `closed`.
#[derive(Default)]
struct HandScheduler {
  closed: bool,
  timeouts: Mutex<Vec<(Arc<Reservation>, Arc<dyn SchedulerTask>)>>,
}

impl HandScheduler {
  /// The timeouts that are still to come.
  fn waiting(&self) -> usize {
    self.timeouts.lock().iter().filter(|(reservation, _)| !reservation.is_cancelled()).count()
  }

  fn time_out(&self) {
    let due = mem::take(&mut *self.timeouts.lock());
    due.iter().filter(|(reservation, _)| !reservation.is_cancelled()).for_each(|(_, timeout)| timeout.run());
  }

  fn setup(self: &Arc<Self>) -> ActorSystemSetup {
    let scheduler = Arc::clone(self);
    ActorSystemSetup::empty()
      .with_setup(SchedulerSetup::new(move |_, _, _| Arc::<HandScheduler>::clone(&scheduler) as Arc<dyn Scheduler>))
  }

  fn refused() -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown("no more timeouts".into()))
  }
}

impl Scheduler for HandScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if self.closed {
      return Self::refused();
    }
    let reservation = Arc::new(Reservation::default());
    self.timeouts.lock().push((Arc::clone(&reservation), task));
    Ok(reservation)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Self::refused()
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Self::refused()
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

/// A system whose guardian asks once, and what is seen of that ask.
struct Asked {
  system: TypedActorSystem<String>,
  clock: Arc<HandClock>,
  seen: Arc<Mutex<Vec<String>>>,
  dead: Arc<Mutex<Vec<String>>>,
  reply_to: Arc<Mutex<Option<ActorRef<String>>>>,
}

impl Asked {
  /// Asks an actor of the behavior `target` with what `create_request` makes,
  /// and runs the system until it is idle.
  fn start(
    name: &str,
    target: Behavior<Question>,
    create_request: impl Fn(ActorRef<String>) -> Question + Clone + Send + Sync + 'static,
  ) -> Self {
    Self::start_with(ActorSystemSetup::empty(), name, target, create_request)
  }

  fn start_with(
    setup: ActorSystemSetup,
    name: &str,
    target: Behavior<Question>,
    create_request: impl Fn(ActorRef<String>) -> Question + Clone + Send + Sync + 'static,
  ) -> Self {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let reply_to = Arc::new(Mutex::new(None));
    let guardian = asker(target, create_request, Arc::clone(&seen), Arc::clone(&reply_to));
    let clock = Arc::new(HandClock::default());
    let system = TypedActorSystem::with_setup(guardian, name, Arc::new(LocalBoundary), (setup).with_setup(ClockSetup::new(Arc::<HandClock>::clone(&clock))));
    let dead = dead_letters_of(&system);
    system.tell(String::from("ask"));
    let mut asked = Self { system, clock, seen, dead, reply_to };
    asked.pass(Duration::ZERO);
    asked
  }

  /// Moves the clock on by `time` and runs the system until it is idle.
  fn pass(&mut self, time: Duration) {
    self.clock.0.fetch_add(u64::try_from(time.as_millis()).expect("a short time"), Ordering::Relaxed);
    self.system.run_until_idle();
  }

  /// Checks what was seen since the last check, in any order.
  fn assert_seen(&self, expected: &[&str]) {
    let mut seen = mem::take(&mut *self.seen.lock());
    seen.sort();
    assert_eq!(seen, expected);
  }

  fn reply_to(&self) -> ActorRef<String> {
    self.reply_to.lock().clone().expect("the function that makes the request ran")
  }

  fn reply(&mut self, message: &str) {
    self.reply_to().tell(String::from(message));
    self.pass(Duration::ZERO);
  }

  fn assert_dead(&self, expected: &[&str]) {
    assert_eq!(*self.dead.lock(), expected);
  }
}

/// Records "asked" or "panicked" for its ask, then each outcome it gets, and
/// has another actor watch the reply reference.
fn asker(
  target: Behavior<Question>,
  create_request: impl Fn(ActorRef<String>) -> Question + Clone + Send + Sync + 'static,
  seen: Arc<Mutex<Vec<String>>>,
  kept: Arc<Mutex<Option<ActorRef<String>>>>,
) -> Behavior<String> {
  Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let target = ctx.spawn(target.clone(), "target");
    let (create_request, seen, kept) = (create_request.clone(), Arc::clone(&seen), Arc::clone(&kept));
    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, message: String| {
      if message != "ask" {
        seen.lock().push(message);
        return Behaviors::same();
      }
      let (create_request, keeps) = (create_request.clone(), Arc::clone(&kept));
      let asked = panic::catch_unwind(AssertUnwindSafe(|| {
        let create_request = move |reply_to: ActorRef<String>| {
          keeps.lock().replace(reply_to.clone());
          create_request(reply_to)
        };
        ctx.ask(&target, TIMEOUT, create_request, |result| match result {
          | Ok(reply) => format!("reply: {reply}"),
          | Err(error) => format!("failed: {error}"),
        });
      }));
      seen.lock().push(String::from(if asked.is_ok() { "asked" } else { "panicked" }));
      if let Some(reply_to) = kept.lock().clone() {
        ctx.spawn(watcher(reply_to, Arc::clone(&seen)), "watcher");
      }
      Behaviors::same()
    })
  })
}

fn watcher(reply_to: ActorRef<String>, seen: Arc<Mutex<Vec<String>>>) -> Behavior<()> {
  Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    ctx.watch_with(&reply_to, ());
    let seen = Arc::clone(&seen);
    Behaviors::receive_message(move |()| {
      seen.lock().push(String::from(ENDED));
      Behaviors::same()
    })
  })
}

/// The replies among the dead letters of `system`, as they are published.
fn dead_letters_of(system: &TypedActorSystem<String>) -> Arc<Mutex<Vec<String>>> {
  let dead = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&dead);
  let classic = system.classic();
  let listener = classic.downgrade().function_ref("dead-letters", move |_: Option<&ClassicActorRef>, event| {
    let letter = event.downcast_ref::<DeadLetter>().expect("a dead letter").clone();
    recorded.lock().extend(TypedDeadLetter::from_classic(letter).with_message(String::clone));
  });
  assert!(classic.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  dead
}

#[test]
fn context_ask_completes_with_the_reply_without_blocking_api() {
  let mut asked = Asked::start("ask-replied", responder(), |reply_to| Question { reply_to });

  asked.assert_seen(&["asked", "reply: answer", ENDED]);

  asked.reply("too late");
  asked.pass(TIMEOUT * 2);
  asked.assert_seen(&[]);
  asked.assert_dead(&["too late"]);
}

#[test]
fn context_ask_ends_by_its_timeout_without_blocking_api() {
  let mut asked = Asked::start("ask-times-out", Behaviors::ignore(), |reply_to| Question { reply_to });
  asked.pass(TIMEOUT / 2);
  asked.assert_seen(&["asked"]);

  asked.pass(TIMEOUT);

  let failure = asked.seen.lock().iter().find(|seen| seen.starts_with("failed: ")).cloned();
  let failure = failure.expect("the asker got the failure");
  assert!(failure.contains("Ask timed out on [Actor[fraktor://ask-times-out/user/target#"), "{failure}");
  assert!(failure.contains("]] after [3000 ms]. Message of type ["), "{failure}");
  assert!(failure.contains("::Question]. A typical reason"), "{failure}");
  asked.assert_seen(&[&failure, ENDED]);
  asked.reply("too late");
  asked.assert_seen(&[]);
  asked.assert_dead(&["too late"]);
}

// The end of an ask cancels its timeout (`AskSupport.scala:742-745`).
#[test]
fn a_reply_cancels_the_timeout_of_its_ask() {
  let scheduler = Arc::new(HandScheduler::default());
  let ask = |reply_to| Question { reply_to };
  let mut asked = Asked::start_with(scheduler.setup(), "ask-has-a-timeout", Behaviors::ignore(), ask);
  assert_eq!(scheduler.waiting(), 1);

  asked.reply("answer");

  asked.assert_seen(&["asked", "reply: answer", ENDED]);
  assert_eq!(scheduler.waiting(), 0);
}

// The promise takes one reply. Another one that finds it completed goes to dead
// letters, also before the reply reference has ended (`AskSupport.scala:626-629`).
#[test]
fn one_of_two_replies_at_the_same_time_is_the_outcome_and_the_other_one_a_dead_letter() {
  for _ in 0..REPLIES_AT_ONCE {
    let mut asked = Asked::start("ask-gets-two-replies", Behaviors::ignore(), |reply_to| Question { reply_to });
    let reply_to = asked.reply_to();
    let ready = AtomicUsize::new(0);
    thread::scope(|threads| {
      for reply in ["one", "two"] {
        let (reply_to, ready) = (reply_to.clone(), &ready);
        threads.spawn(move || {
          ready.fetch_add(1, Ordering::AcqRel);
          while ready.load(Ordering::Acquire) < 2 {
            hint::spin_loop();
          }
          reply_to.tell(String::from(reply));
        });
      }
    });
    asked.pass(Duration::ZERO);

    let one_came_first = asked.seen.lock().iter().any(|seen| seen == "reply: one");
    let (outcome, late) = if one_came_first { ("reply: one", "two") } else { ("reply: two", "one") };
    asked.assert_seen(&["asked", outcome, ENDED]);
    asked.assert_dead(&[late]);
  }
}

// `AskPattern.askClassic` makes the request before anybody waits for the
// outcome (`AskPattern.scala:178-183`, `ActorContextImpl.scala:230-234`). The
// promise ends by its timeout all the same (`AskSupport.scala:728-745`).
#[test]
fn a_panic_of_the_request_function_leaves_the_asker_no_outcome() {
  let mut asked = Asked::start("ask-panics", responder(), |_| panic!("cannot make the request"));
  asked.pass(TIMEOUT / 2);
  asked.assert_seen(&["panicked"]);

  asked.pass(TIMEOUT);

  asked.assert_seen(&[ENDED]);
  asked.reply("too late");
  asked.assert_seen(&[]);
  asked.assert_dead(&["too late"]);
}

// The promise takes the first message to its reference, whoever sends it and
// whether or not the request has left (`AskSupport.scala:615-630`).
#[test]
fn a_reply_from_the_request_function_is_the_outcome_and_the_request_still_leaves() {
  let mut asked = Asked::start("ask-replies-itself", responder(), |reply_to| {
    reply_to.tell(String::from("from the request"));
    Question { reply_to }
  });

  asked.assert_seen(&["asked", "reply: from the request", ENDED]);
  asked.assert_dead(&["answer"]);
  asked.pass(TIMEOUT * 2);
  asked.assert_seen(&[]);
}

#[test]
fn a_reply_before_the_request_function_panics_reaches_nobody() {
  let mut asked = Asked::start("ask-replies-and-panics", responder(), |reply_to| {
    reply_to.tell(String::from("from the request"));
    panic!("cannot make the request")
  });

  asked.assert_seen(&["panicked", ENDED]);
  asked.pass(TIMEOUT * 2);
  asked.assert_seen(&[]);
  asked.assert_dead(&[]);
}

// A timeout that comes before the request is made cannot name it
// (`AskPattern.scala:160-161, 181`), and the request still leaves.
#[test]
fn an_ask_that_times_out_before_its_request_is_made_names_no_request() {
  let scheduler = Arc::new(HandScheduler::default());
  let timer = Arc::clone(&scheduler);
  let mut asked = Asked::start_with(scheduler.setup(), "ask-is-slow", responder(), move |reply_to| {
    timer.time_out();
    Question { reply_to }
  });

  let failure = asked.seen.lock().iter().find(|seen| seen.starts_with("failed: ")).cloned();
  let failure = failure.expect("the asker got the failure");
  assert!(failure.contains("Message of type [unknown]."), "{failure}");
  asked.assert_seen(&["asked", &failure, ENDED]);
  asked.assert_dead(&["answer"]);
  asked.reply("too late");
  asked.assert_seen(&[]);
}

// `scheduleOnce` throws out of `PromiseActorRef.apply`, before the request is
// made (`AskSupport.scala:728`), so `context.ask` panics synchronously before
// calling `create_request`.
#[test]
fn an_ask_without_a_timeout_makes_no_request() {
  let closed = Arc::new(HandScheduler { closed: true, ..HandScheduler::default() });
  let setup = closed.setup().with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let asked = Asked::start_with(setup, "ask-is-refused", responder(), |reply_to| Question { reply_to });

  asked.assert_seen(&["panicked"]);
  assert!(asked.reply_to.lock().is_none(), "the request was made");
  asked.assert_dead(&[]);
}

#[derive(Debug)]
struct UnprintableCause;

impl fmt::Display for UnprintableCause {
  fn fmt(&self, _formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic!("cause text must not be formatted")
  }
}

impl Error for UnprintableCause {}

// #2646 AC1: `Status::failure(cause)` reaches `map_response` with the original
// cause immediately, before the timeout, without `blocking-api`.
#[test]
fn status_failure_reaches_map_response_before_timeout_without_blocking_api() {
  let seen = Arc::new(Mutex::new(Vec::<String>::new()));
  let seen_for_asker = Arc::clone(&seen);
  let target_behavior = Behaviors::receive_message(|Question { reply_to }| {
    let classic = reply_to.classic_ref().expect("kernel reply ref");
    classic.tell(Message::new(Status::failure(UnprintableCause)), classic.no_sender());
    Behaviors::same()
  });
  let guardian = Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let target = ctx.spawn(target_behavior.clone(), "target");
    let seen = Arc::clone(&seen_for_asker);
    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, msg: String| {
      if msg == "ask" {
        ctx.ask(
          &target,
          TIMEOUT,
          |reply_to| Question { reply_to },
          |result| match result {
            | Ok(v) => format!("ok:{v}"),
            | Err(cause) if cause.is::<UnprintableCause>() => String::from("unprintable-cause"),
            | Err(other) => format!("other:{other}"),
          },
        );
      } else {
        seen.lock().push(msg);
      }
      Behaviors::same()
    })
  });
  let clock = Arc::new(HandClock::default());
  let mut system = TypedActorSystem::with_setup(
    guardian,
    "ask-status-failure",
    Arc::new(LocalBoundary),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::<HandClock>::clone(&clock))),
  );
  system.tell(String::from("ask"));
  system.run_until_idle();

  assert_eq!(*seen.lock(), vec!["unprintable-cause"]);
}

// #2646 AC2: When the asker stops before the reply arrives, the reply reference
// stays alive until the reply completes it, so the first reply is not a dead letter.
#[test]
fn reply_before_timeout_completes_reply_ref_after_asker_stops_without_blocking_api() {
  let reply_slot: Arc<Mutex<Option<ActorRef<String>>>> = Arc::new(Mutex::new(None));
  let reply_for_asker = Arc::clone(&reply_slot);
  let guardian = Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let target = ctx.spawn(Behaviors::ignore::<Question>(), "target");
    let reply_for_asker = Arc::clone(&reply_for_asker);
    let _asker = ctx.spawn(
      Behaviors::setup(move |asker_ctx: &mut dyn ActorContext<String>| {
        let slot = Arc::clone(&reply_for_asker);
        asker_ctx.ask(
          &target,
          TIMEOUT,
          move |reply_to| {
            slot.lock().replace(reply_to.clone());
            Question { reply_to }
          },
          |_| String::from("done"),
        );
        Behaviors::stopped()
      }),
      "stopping-asker",
    );
    Behaviors::ignore()
  });
  let clock = Arc::new(HandClock::default());
  let mut system = TypedActorSystem::with_setup(
    guardian,
    "ask-stopped-asker",
    Arc::new(LocalBoundary),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::<HandClock>::clone(&clock))),
  );
  let dead = dead_letters_of(&system);
  system.run_until_idle();

  let reply_to = reply_slot.lock().clone().expect("asker created reply_to");
  assert!(!reply_to.classic_ref().expect("kernel ref").is_terminated(), "reply_to must outlive stopped asker");
  reply_to.tell(String::from("in-time"));
  system.run_until_idle();

  assert!(reply_to.classic_ref().expect("kernel ref").is_terminated(), "first reply completes reply_to");
  assert!(dead.lock().is_empty(), "first reply before timeout must not be a dead letter: {:?}", *dead.lock());
}

// #2646 AC3: A late reply after the ask ends becomes a dead letter naming the
// reply reference itself as its recipient.
#[test]
fn late_reply_dead_letter_names_reply_ref_as_recipient_without_blocking_api() {
  let mut asked = Asked::start("ask-late-recipient", responder(), |reply_to| Question { reply_to });
  let reply_to = asked.reply_to();
  let expected_recipient = reply_to.classic_ref().expect("kernel reply ref");

  let recipients = Arc::new(Mutex::new(Vec::<ClassicActorRef>::new()));
  let recorded = Arc::clone(&recipients);
  let classic = asked.system.classic();
  let listener = classic.downgrade().function_ref("dead-letter-recipients", move |_: Option<&ClassicActorRef>, event| {
    let letter = event.downcast_ref::<DeadLetter>().expect("a dead letter");
    recorded.lock().push(letter.recipient().clone());
  });
  assert!(classic.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));

  asked.reply("too late");
  let seen = recipients.lock();
  assert_eq!(seen.as_slice(), &[expected_recipient]);
}

// Late `Status::success` replies racing with completion must not drain their
// inner payload before publishing the `DeadLetter`.
#[test]
fn late_status_success_preserves_payload_in_dead_letter_without_blocking_api() {
  let asked = Asked::start("ask-late-status-success", responder(), |reply_to| Question { reply_to });
  let reply_to = asked.reply_to();
  let classic_reply = reply_to.classic_ref().expect("kernel reply ref");

  let dead_statuses = Arc::new(Mutex::new(Vec::<String>::new()));
  let recorded = Arc::clone(&dead_statuses);
  let classic = asked.system.classic();
  let listener = classic.downgrade().function_ref("dead-letter-status", move |_: Option<&ClassicActorRef>, event| {
    let letter = event.downcast_ref::<DeadLetter>().expect("a dead letter");
    if let Some(status) = letter.message().downcast_ref::<Status>() {
      if let Some(val) = status.value().and_then(|inner| inner.downcast_ref::<String>()) {
        recorded.lock().push(val.clone());
      }
    }
  });
  assert!(classic.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));

  let late_status = Status::success(String::from("late-status-payload"));
  classic_reply.tell(Message::new(late_status), classic_reply.no_sender());

  assert_eq!(*dead_statuses.lock(), vec!["late-status-payload"]);
}

// The reply FunctionRef handler must hold only a WeakActorRef to itself and
// AskPromise must release reply_to on completion so no reference keeps the
// reply reference alive once callers drop it.
#[test]
fn completed_ask_reply_ref_has_no_strong_reference_cycle_without_blocking_api() {
  let reply_slot: Arc<Mutex<Option<ActorRef<String>>>> = Arc::new(Mutex::new(None));
  let reply_for_asker = Arc::clone(&reply_slot);
  let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let seen_for_asker = Arc::clone(&seen);
  let guardian = Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let target = ctx.spawn(responder(), "target");
    let (reply_slot, seen) = (Arc::clone(&reply_for_asker), Arc::clone(&seen_for_asker));
    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, msg: String| {
      if msg == "ask" {
        let slot = Arc::clone(&reply_slot);
        ctx.ask(
          &target,
          TIMEOUT,
          move |reply_to| {
            slot.lock().replace(reply_to.clone());
            Question { reply_to }
          },
          |result| match result {
            | Ok(reply) => format!("reply: {reply}"),
            | Err(error) => format!("failed: {error}"),
          },
        );
      } else {
        seen.lock().push(msg);
      }
      Behaviors::same()
    })
  });
  let clock = Arc::new(HandClock::default());
  let mut system = TypedActorSystem::with_setup(
    guardian,
    "ask-reply-no-cycle",
    Arc::new(LocalBoundary),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::<HandClock>::clone(&clock))),
  );
  system.tell(String::from("ask"));
  system.run_until_idle();
  assert_eq!(*seen.lock(), vec!["reply: answer"]);

  let weak_reply = {
    let reply_to = reply_slot.lock().take().expect("asker recorded reply_to");
    let classic = reply_to.classic_ref().expect("kernel reply ref");
    classic.downgrade()
  };

  assert!(
    weak_reply.upgrade().is_none(),
    "completed ask reply FunctionRef must be freed once callers drop it (no handler self-cycle)"
  );
  system.terminate();
}
