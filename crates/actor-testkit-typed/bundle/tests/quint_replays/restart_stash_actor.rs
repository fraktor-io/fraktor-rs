// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The supervised actor that the replays of `restart_stash_contract.qnt` and `restart_stash_impl.qnt`
//! run, and the events that a user sees of it, in their order.

use std::{
  error::Error,
  fmt, mem,
  panic::panic_any,
  result,
  sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef, actor_system::ActorSystem, dead_letter::DeadLetter,
    supervision::ActorError, UnhandledMessage,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{
    Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal as ActorSignal, SignalTarget,
    SupervisorStrategy,
  },
  context::ActorContext,
  eventstream::DeadLetter as TypedDeadLetter,
  stash::StashBuffer,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestError};
use serde::{Deserialize, Serialize};

use crate::worker_pool::WorkerPool;

/// The backoff that `VirtualRun` lets pass.
pub(crate) const BACKOFF: Duration = Duration::from_millis(100);
const OTHER_FAILURE: &str = "a failure the supervisor does not name";

/// What the behavior does with a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
pub(crate) enum Kind {
  Work,
  Become,
  Decline,
  Stop,
  Fail,
  Escape,
  Nested,
  Untidy,
  Deep,
  Guarded,
  Replace,
  Earlier,
  Later,
}

/// How the behavior starts after the backoff.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
pub(crate) enum Begin {
  Runs,
  StartsStopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
pub(crate) enum Signal {
  PreRestart,
  PostStop,
}

impl Signal {
  /// The last signal that `signal` is, if it is one.
  fn of(signal: &ActorSignal) -> Option<Self> {
    match signal {
      | ActorSignal::PreRestart => Some(Self::PreRestart),
      | ActorSignal::PostStop => Some(Self::PostStop),
      | _ => None,
    }
  }
}

/// A signal, the behavior that got it, and whether the interceptor around the
/// behavior of the actor saw it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Sent {
  pub(crate) signal: Signal,
  pub(crate) to: i64,
  pub(crate) is_intercepted: bool,
}

/// The cause that the parent sees.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
pub(crate) enum Cause {
  #[default]
  NotHeard,
  OwnFailure,
  UnstashLayer,
  OnlyText,
}

impl Cause {
  fn of(text: &str) -> Self {
    match text {
      | "fail" | OTHER_FAILURE => Self::OwnFailure,
      | layer if layer.starts_with('[') && layer.contains("] when unstashing in [") => Self::UnstashLayer,
      | _ => Self::OnlyText,
    }
  }
}

/// What a user sees of the actor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Event {
  Started,
  Handled(i64),
  Unhandled(i64),
  Dead(i64),
  Signalled(Sent),
  /// The parent hears that the actor has ended.
  Ended(Cause),
}

#[derive(Clone, Debug)]
pub(crate) struct Input {
  id: i64,
  kind: Kind,
  /// Whether the behavior below a guard gets the message, which the one of the actor has taken.
  is_guarded: bool,
}

impl Input {
  pub(crate) fn new(id: i64, kind: Kind) -> Self {
    Self { id, kind, is_guarded: false }
  }
}

/// What a behavior panics with at its last signal, if it does.
#[derive(Clone, Copy, PartialEq)]
enum Cleanup {
  Works,
  /// The type that the supervisor with the backoff handles.
  PanicsAsAMessage,
  /// The type that the second supervisor handles.
  PanicsOtherwise,
}

/// What only the second supervisor handles. No message fails with it.
#[derive(Debug)]
struct CleanupError;

impl fmt::Display for CleanupError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("no cleanup")
  }
}

impl Error for CleanupError {}

/// What only a guard handles, which is a supervisor inside an unstash.
#[derive(Debug)]
struct GuardedError;

impl fmt::Display for GuardedError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("a failure for the guard")
  }
}

impl Error for GuardedError {}

/// Notes each last signal that passes it on its way to the behavior of the actor.
struct Interceptor(SharedRecord);

impl BehaviorInterceptor<Input, Input> for Interceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Input>,
    message: Input,
    target: &ReceiveTarget<'_, Input>,
  ) -> result::Result<PartialReceive<Input>, ActorError> {
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<Input>,
    signal: &ActorSignal,
    target: &SignalTarget<'_, Input>,
  ) -> result::Result<Behavior<Input>, ActorError> {
    self.0.lock().is_intercepted |= Signal::of(signal).is_some();
    target.apply(ctx, signal)
  }
}

#[derive(Default)]
struct Record {
  events: Vec<Event>,
  /// The messages a behavior left unhandled, until the event that reports each.
  /// The behavior takes a message by value, so that event does not carry it.
  declined: Vec<i64>,
  /// Whether the next start answers `stopped`.
  starts_as_stopped: bool,
  /// Whether the interceptor has seen the signal that a behavior gets next.
  is_intercepted: bool,
  /// Whether a guard sends the next signal. The actor itself does not restart then.
  is_guard_next: bool,
}

impl Record {
  fn starts(&self) -> usize {
    self.events.iter().filter(|event| **event == Event::Started).count()
  }
}

#[derive(Clone)]
pub(crate) struct SharedRecord {
  record: Arc<Mutex<Record>>,
  started: Arc<Condvar>,
  strategy: SupervisorStrategy,
  /// Holds the run of a failed actor in its `PreRestart`, if there is one.
  ///
  /// The backoff starts after that signal. What the actor is sent before the
  /// release is ahead of the timer's signal in the mailbox, so the stash gets it
  /// however short the backoff is.
  holds: Option<WorkerPool>,
}

impl SharedRecord {
  pub(crate) fn new(strategy: SupervisorStrategy, holds: Option<WorkerPool>) -> Self {
    Self { record: Arc::default(), started: Arc::default(), strategy, holds }
  }

  fn lock(&self) -> MutexGuard<'_, Record> {
    self.record.lock().expect("no panic holds the record")
  }

  /// The events so far.
  pub(crate) fn events(&self) -> Vec<Event> {
    self.lock().events.clone()
  }

  fn note(&self, event: Event) {
    self.lock().events.push(event);
  }

  /// Notes that the behavior `to` gets `signal`, and tells whether a guard has sent it.
  fn note_signal(&self, signal: Signal, to: i64) -> bool {
    let mut record = self.lock();
    let is_intercepted = mem::take(&mut record.is_intercepted);
    record.events.push(Event::Signalled(Sent { signal, to, is_intercepted }));
    mem::take(&mut record.is_guard_next)
  }

  /// Sets how the next start answers, and returns how often the actor has started.
  pub(crate) fn begins_next_as(&self, begin: Begin) -> usize {
    let mut record = self.lock();
    record.starts_as_stopped = begin == Begin::StartsStopped;
    record.starts()
  }

  /// Waits until the actor has started more than `starts` times.
  pub(crate) fn wait_for_start_after(&self, starts: usize, limit: Duration) -> bool {
    let (record, _) = self
      .started
      .wait_timeout_while(self.lock(), limit, |record| record.starts() <= starts)
      .unwrap_or_else(PoisonError::into_inner);
    record.starts() > starts
  }

  /// The supervised actor. The supervisor that waits for the backoff is the outermost one.
  fn supervised(&self) -> Behavior<Input> {
    let interceptor = self.clone();
    Behaviors::intercept(move || Interceptor(interceptor.clone()), self.started())
      .on_failure::<CleanupError>(SupervisorStrategy::restart())
      .on_failure::<TestError>(self.strategy.clone())
  }

  /// The behavior of the actor, which notes that it starts.
  fn started(&self) -> Behavior<Input> {
    let shared = self.clone();
    Behaviors::with_stash(1, move |stash| {
      let starts_as_stopped = {
        let mut record = shared.lock();
        record.events.push(Event::Started);
        record.starts_as_stopped
      };
      shared.started.notify_all();
      if starts_as_stopped {
        Behaviors::stopped()
      } else {
        shared.behavior(1, stash, Cleanup::Works)
      }
    })
  }

  /// The behavior `number` of one start; 0 is the one that takes the messages
  /// a behavior unstashes itself, and -1 the one of a second unstash, inside the first one or after it.
  fn behavior(&self, number: i64, stash: StashBuffer<Input>, cleanup: Cleanup) -> Behavior<Input> {
    let (record, signalled) = (self.clone(), self.clone());
    Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<Input>, input: Input| record.handle(ctx, number, &stash, input),
      move |_ctx, signal: &ActorSignal| {
        let Some(seen) = Signal::of(signal) else {
          return Ok(Behaviors::unhandled());
        };
        let is_of_a_guard = signalled.note_signal(seen, number);
        if let (Signal::PreRestart, false, Some(pool)) = (seen, is_of_a_guard, &signalled.holds) {
          pool.hold_run();
        }
        match cleanup {
          | Cleanup::Works => Ok(Behaviors::same()),
          | Cleanup::PanicsAsAMessage => panic_any(TestError::new("no cleanup")),
          | Cleanup::PanicsOtherwise => panic_any(CleanupError),
        }
      },
    )
  }

  fn handle(
    &self,
    ctx: &mut dyn ActorContext<Input>,
    number: i64,
    stash: &StashBuffer<Input>,
    input: Input,
  ) -> result::Result<Behavior<Input>, ActorError> {
    if input.kind == Kind::Decline {
      self.lock().declined.push(input.id);
      return Ok(Behaviors::unhandled());
    }
    if number > 0 && !input.is_guarded {
      self.note(Event::Handled(input.id));
    }
    match input.kind {
      | Kind::Work => Ok(Behaviors::same()),
      | Kind::Become => Ok(self.behavior(number + 1, stash.clone(), Cleanup::Works)),
      | Kind::Stop => Ok(Behaviors::stopped()),
      | Kind::Fail => Err(ActorError::from(TestError::new("fail"))),
      | Kind::Nested | Kind::Untidy | Kind::Deep => {
        let kind = if input.kind == Kind::Deep { Kind::Nested } else { Kind::Fail };
        let cleanup = if input.kind == Kind::Untidy { Cleanup::PanicsAsAMessage } else { Cleanup::PanicsOtherwise };
        stash.stash(Input { kind, ..input });
        Ok(stash.unstash_all(ctx, self.behavior(if number > 0 { 0 } else { number - 1 }, stash.clone(), cleanup)))
      },
      | Kind::Guarded if number == 0 => Err(ActorError::from(GuardedError)),
      | Kind::Guarded if input.is_guarded => {
        self.lock().is_guard_next = true;
        stash.stash(input);
        stash.try_unstash_all(ctx, self.behavior(0, stash.clone(), Cleanup::PanicsOtherwise))
      },
      | Kind::Guarded => {
        stash.stash(Input { is_guarded: true, ..input });
        let below = self.behavior(number + 1, stash.clone(), Cleanup::Works);
        stash.try_unstash_all(ctx, below.on_failure::<GuardedError>(SupervisorStrategy::restart()))
      },
      | Kind::Replace => {
        stash.stash(Input { kind: Kind::Fail, ..input });
        let replaced = stash.try_unstash_all(ctx, self.behavior(0, stash.clone(), Cleanup::PanicsOtherwise));
        replaced.map_err(|_| ActorError::custom(OTHER_FAILURE))
      },
      | Kind::Earlier | Kind::Later => {
        let mut fail_in = |number| {
          stash.stash(Input { kind: Kind::Fail, ..input.clone() });
          stash.try_unstash_all(ctx, self.behavior(number, stash.clone(), Cleanup::PanicsOtherwise))
        };
        let (earlier, later) = (fail_in(0), fail_in(-1));
        if input.kind == Kind::Earlier {
          earlier
        } else {
          later
        }
      },
      | Kind::Escape | Kind::Decline => Err(ActorError::custom(OTHER_FAILURE)),
    }
  }

  /// Records the dead letters and the unhandled messages that `system`
  /// publishes, on the thread that publishes them.
  pub(crate) fn listen(&self, system: &ActorSystem) {
    let (letters, unhandled) = (self.clone(), self.clone());
    let subscribe = |name, class, record: Box<dyn Fn(Message) + Send + Sync>| {
      let listener = system.downgrade().function_ref(name, move |_: Option<&ClassicActorRef>, event| record(event));
      assert!(system.event_stream().subscribe(Some(listener), class), "the system publishes to `{name}`");
    };
    subscribe(
      "dead-letters",
      EventClass::of::<DeadLetter>(),
      Box::new(move |event| {
        let letter = event.downcast_ref::<DeadLetter>().expect("a dead letter").clone();
        let id = TypedDeadLetter::from_classic(letter).with_message(|input: &Input| input.id);
        letters.lock().events.extend(id.map(Event::Dead));
      }),
    );
    subscribe(
      "unhandled-messages",
      EventClass::of::<UnhandledMessage>(),
      Box::new(move |_event| {
        let mut record = unhandled.lock();
        let id = record.declined.remove(0);
        record.events.push(Event::Unhandled(id));
      }),
    );
  }

  /// Spawns and watches the supervised actor, and passes every message on.
  pub(crate) fn parent(&self) -> Behavior<Input> {
    let record = self.clone();
    Behaviors::setup(move |ctx: &mut dyn ActorContext<Input>| {
      let actor = ctx.spawn(record.supervised(), "supervised");
      ctx.watch(&actor);
      let record = record.clone();
      Behaviors::receive_with_signal(
        move |_ctx, input: Input| {
          actor.tell(input);
          Behaviors::same()
        },
        move |_ctx, signal: &ActorSignal| {
          match signal {
            | ActorSignal::ChildFailed(failed) => {
              record.note(Event::Ended(Cause::of(failed.cause().message().unwrap_or_default())));
            },
            | other if other.terminated().is_some() => record.note(Event::Ended(Cause::NotHeard)),
            | _ => {},
          }
          Behaviors::same()
        },
      )
    })
  }
}

/// A system in which one walk takes place. The test drives the system and its clock.
pub(crate) struct VirtualRun {
  _kit: ActorTestKit,
  time: ManualTime,
  parent: ActorRef<Input>,
  record: SharedRecord,
  sent: i64,
}

impl VirtualRun {
  /// Starts the actor below a supervisor whose `strategy` waits for [`BACKOFF`].
  pub(crate) fn start(strategy: SupervisorStrategy) -> Self {
    let kit = ActorTestKit::with_setup("RestartStashReplay", ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let record = SharedRecord::new(strategy, None);
    record.listen(kit.system().classic());
    let parent = kit.spawn(record.parent());
    let run = Self { _kit: kit, time, parent, record, sent: 0 };
    run.settle(Duration::ZERO);
    run
  }

  /// Moves the clock by `amount` and runs the system until nothing is left.
  fn settle(&self, amount: Duration) {
    self.time.time_passes(amount);
    self.time.time_passes(Duration::ZERO);
  }

  /// Sends a message, and returns when nothing is left to run.
  pub(crate) fn tell(&mut self, kind: Kind) {
    self.sent += 1;
    self.parent.tell(Input::new(self.sent, kind));
    self.settle(Duration::ZERO);
  }

  /// Lets the backoff end, and returns when nothing is left to run.
  pub(crate) fn restart(&self, begin: Begin) {
    self.record.begins_next_as(begin);
    self.settle(BACKOFF);
  }

  /// The events so far.
  pub(crate) fn events(&self) -> Vec<Event> {
    self.record.events()
  }
}
