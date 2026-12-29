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

//! Model-based tests that replay `specs/receive_timeout.qnt` traces against
//! [`ReceiveTimeoutState`](crate::kernel::actor::receive_timeout::ReceiveTimeoutState) and
//! [`Executor`](super::super::Executor) via `quint-connect`.

use alloc::{collections::BTreeSet, format, string::ToString, vec, vec::Vec};
use core::{
  any::TypeId,
  sync::atomic::{AtomicI64, Ordering},
  time::Duration,
};

use fraktor_actor_port::{sync::LockFactory, Clock};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use super::{catching_executor_with_clock, ActorKey, Executor, Guardian};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::dispatch_settings::MailboxKind;
use crate::kernel::actor::dispatch_settings::MailboxSemantics;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::StateTimeout;
use crate::kernel::actor::receive_timeout::ReceiveTimeout;
use crate::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::timer::NotInfluenceReceiveTimeoutTimerMsg;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Identify;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Props;
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::message_queue::ClassifiedEnvelope;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::dispatch::message_queue::MessageQueueFactory;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::event::EventClass;
use crate::kernel::event::EventStreamBus;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::assert_rejects_run_mutants;
use crate::kernel::tests::pick_bool;
use crate::kernel::tests::pick_enum;
use crate::kernel::tests::pick_i64;
use crate::kernel::tests::run_mbt;
use crate::kernel::tests::RunMutant;

use crate::kernel::actor::supervision::ActorError;
use core::mem;
use core::result;
use std::io;
const FINITE_SHORT_TIMEOUT: Duration = Duration::from_secs(1_000);
const FINITE_LONG_TIMEOUT: Duration = Duration::from_secs(2_000);
const FINITE_TIMEOUT: Duration = FINITE_SHORT_TIMEOUT;
const NO_DUR: i64 = 0;
const SHORT_DUR: i64 = 1;
const LONG_DUR: i64 = 2;
const MSG_REGULAR: i64 = 0;
const MSG_IDENTIFY: i64 = 1;
const MSG_NOT_INFLUENCE: i64 = 2;
const MSG_TIMER_NOT_INFLUENCE: i64 = 3;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/receive_timeout_impl.qnt";
const SEED: &str = "0x2a04";
const TIMEOUT_MAILBOX: &str = "observe-receive-timeout";

fn dur_into_rust_setting(dur: i64, setting: Setting) -> ReceiveTimeoutSetting {
  match setting {
    | Setting::Undefined => ReceiveTimeoutSetting::Undefined,
    | Setting::Infinite => ReceiveTimeoutSetting::Infinite,
    | Setting::Finite => {
      ReceiveTimeoutSetting::Finite(if dur == LONG_DUR { FINITE_LONG_TIMEOUT } else { FINITE_SHORT_TIMEOUT })
    },
  }
}

fn dur_from_rust_duration(duration: Duration) -> i64 {
  if duration == FINITE_LONG_TIMEOUT {
    LONG_DUR
  } else if duration == FINITE_SHORT_TIMEOUT {
    SHORT_DUR
  } else {
    NO_DUR
  }
}

fn dur_from_rust_setting(setting: ReceiveTimeoutSetting) -> i64 {
  match setting {
    | ReceiveTimeoutSetting::Finite(duration) => dur_from_rust_duration(duration),
    | ReceiveTimeoutSetting::Undefined | ReceiveTimeoutSetting::Infinite => NO_DUR,
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Setting {
  Undefined,
  Infinite,
  Finite,
}

impl Setting {
  fn into_rust(self) -> ReceiveTimeoutSetting {
    match self {
      | Self::Undefined => ReceiveTimeoutSetting::Undefined,
      | Self::Infinite => ReceiveTimeoutSetting::Infinite,
      | Self::Finite => ReceiveTimeoutSetting::Finite(FINITE_TIMEOUT),
    }
  }

  fn from_rust(setting: ReceiveTimeoutSetting) -> Self {
    match setting {
      | ReceiveTimeoutSetting::Undefined => Self::Undefined,
      | ReceiveTimeoutSetting::Infinite => Self::Infinite,
      | ReceiveTimeoutSetting::Finite(_) => Self::Finite,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Task {
  Empty,
  Scheduled,
  Fired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum TimeoutSender {
  NoSender,
  SelfSender,
  Other,
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
struct PoisonPillSends {
  before: i64,
  after: i64,
}

#[derive(Default)]
struct TimeoutEnqueues {
  senders: Vec<ActorKey>,
  zero_count: i64,
  zero_before_poison_pill: Option<i64>,
  last_fired_dur: i64,
  prioritize_next_timer: bool,
}

impl TimeoutEnqueues {
  fn poison_pill_sends(&self) -> PoisonPillSends {
    self
      .zero_before_poison_pill
      .map_or_else(PoisonPillSends::default, |before| PoisonPillSends { before, after: self.zero_count - before })
  }
}

struct TimeoutQueueFactory(Arc<Mutex<TimeoutEnqueues>>);

impl MessageQueueFactory for TimeoutQueueFactory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(TimeoutQueue { queue: UnboundedQueue::new(locks), enqueues: self.0.clone() })
  }
}

struct TimeoutQueue {
  queue: UnboundedQueue,
  enqueues: Arc<Mutex<TimeoutEnqueues>>,
}

impl MessageQueue for TimeoutQueue {
  fn enqueue_classified(&self, classified: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    let priority = classified.priority();
    let (recipient, message, sender) = classified.into_envelope().into_parts();
    let timeout = message.downcast_ref::<ReceiveTimeout>().map(|timeout| (sender.key(), timeout.timeout()));
    let is_timer = message.is::<NotInfluenceReceiveTimeoutTimerMsg>();
    let envelope = match recipient {
      | Some(recipient) => Envelope::new(recipient, message, sender),
      | None => Envelope::without_recipient(message, sender),
    };
    let prepend = is_timer && {
      let mut enqueues = self.enqueues.lock();
      if enqueues.prioritize_next_timer {
        enqueues.prioritize_next_timer = false;
        true
      } else {
        false
      }
    };
    if prepend {
      self.queue.enqueue_first(vec![envelope]).map_err(|mut rejected| rejected.pop().expect("one envelope"))?;
    } else {
      self.queue.enqueue_classified(ClassifiedEnvelope::new(envelope, priority))?;
    }
    if let Some((sender, duration)) = timeout {
      let mut enqueues = self.enqueues.lock();
      enqueues.senders.push(sender);
      enqueues.zero_count += i64::from(duration.is_zero());
      if !duration.is_zero() {
        enqueues.last_fired_dur = dur_from_rust_duration(duration);
      }
    }
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    let envelope = self.queue.dequeue()?;
    if envelope.message().is::<PoisonPill>() {
      let mut enqueues = self.enqueues.lock();
      enqueues.zero_before_poison_pill = Some(enqueues.zero_count);
    }
    Some(envelope)
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> result::Result<(), Vec<Envelope>> {
    self.queue.enqueue_first(envelopes)
  }
}

#[derive(Debug)]
struct DroppedTimeout {
  timeout: Duration,
  recipient: ActorKey,
  sender: ActorKey,
}

struct MbtClock {
  now: Arc<spin::Mutex<Duration>>,
}

impl MbtClock {
  fn new() -> Self {
    Self { now: Arc::new(spin::Mutex::new(Duration::from_secs(1))) }
  }

  fn get(&self) -> Duration {
    *self.now.lock()
  }

  fn advance(&self, delta: Duration) {
    let mut guard = self.now.lock();
    *guard += delta;
  }

  fn set(&self, target: Duration) {
    *self.now.lock() = target;
  }
}

impl Clock for MbtClock {
  fn monotonic(&self) -> Duration {
    *self.now.lock()
  }
}

struct SetTimeoutCmd(Setting);
struct SetTimeoutWithDurCmd(ReceiveTimeoutSetting);
struct NotInfluencingSetTimeoutCmd(Setting);
struct MultiNotInfluencingSetTimeoutCmd(ReceiveTimeoutSetting, ReceiveTimeoutSetting);
struct StartNotInfluenceTimerCmd;
struct InfluencingMsg;
struct NotInfluencingMsg;
struct LateQuietMsg;
struct FailMsg;

struct SpawnTargetCmd {
  props: Arc<spin::Mutex<Option<Props>>>,
  slot: Arc<spin::Mutex<Option<ActorRef>>>,
}

struct RestartSupervisor;

impl Actor for RestartSupervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<SpawnTargetCmd>() {
      let props = cmd.props.lock().take().expect("props present once");
      let child = context.actor_of(props, "target").expect("spawn target actor");
      *cmd.slot.lock() = Some(child);
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::default_strategy()
  }
}

struct TargetActor {
  delivered: Arc<AtomicI64>,
  restarts: Arc<AtomicI64>,
  pending_hook: Arc<spin::Mutex<Option<Option<Setting>>>>,
  pending_restart_setting: Arc<spin::Mutex<Option<ReceiveTimeoutSetting>>>,
}

impl Actor for TargetActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<SetTimeoutCmd>() {
      context.set_receive_timeout(cmd.0.into_rust());
    } else if let Some(cmd) = message.downcast_ref::<SetTimeoutWithDurCmd>() {
      context.set_receive_timeout(cmd.0);
    } else if let Some(cmd) = message.downcast_ref::<NotInfluencingSetTimeoutCmd>() {
      context.set_receive_timeout(cmd.0.into_rust());
    } else if let Some(cmd) = message.downcast_ref::<MultiNotInfluencingSetTimeoutCmd>() {
      context.set_receive_timeout(cmd.0);
      context.set_receive_timeout(cmd.1);
    } else if message.is::<StartNotInfluenceTimerCmd>() {
      context
        .timers()
        .start_single_timer("mbt-quiet", Message::new(NotInfluencingMsg), Duration::from_secs(1))
        .expect("the scheduler takes the timer");
    } else if message.is::<InfluencingMsg>() || message.is::<NotInfluencingMsg>() {
      // Handled without changing the receive timeout setting.
    } else if message.is::<FailMsg>() {
      panic!("mbt induced failure for restart");
    } else if message.is::<ReceiveTimeout>() {
      assert_eq!(
        context.sender(),
        context.dead_letters(),
        "I6: delivered ReceiveTimeout sender must be no_sender (dead_letters)"
      );
      self.delivered.fetch_add(1, Ordering::SeqCst);
    };
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> result::Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::SeqCst);
    if let Some(setting) = self.pending_restart_setting.lock().take() {
      context.set_receive_timeout(setting);
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let pending_hook = Arc::clone(&self.pending_hook);
    SupervisorStrategy::default_strategy().with_child_terminated(move |context, _child, _siblings| {
      if let Some(Some(setting)) = pending_hook.lock().take() {
        context.set_receive_timeout(setting.into_rust());
      }
    })
  }
}

struct ZeroTimeoutTarget(Arc<AtomicI64>);

impl Actor for ZeroTimeoutTarget {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::ZERO));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StartupState {
  Initial,
  Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum StartupDelivery {
  StateTimeout,
  ReceiveTimeoutZero,
  ReceiveTimeoutNonZero,
}

impl StartupDelivery {
  fn record(seen: &Mutex<Vec<Self>>, context: &mut ActorContext<'_>, message: &Message) -> bool {
    let delivery = match message.downcast_ref::<ReceiveTimeout>() {
      | Some(timeout) if timeout.timeout().is_zero() => Self::ReceiveTimeoutZero,
      | Some(_) => Self::ReceiveTimeoutNonZero,
      | None if message.is::<StateTimeout>() => Self::StateTimeout,
      | None => return false,
    };
    seen.lock().push(delivery);
    context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    true
  }
}

struct ZeroTimeoutsFsm(Fsm<StartupState, ()>);

impl ZeroTimeoutsFsm {
  fn new(context: &mut ActorContext<'_>, seen: Arc<Mutex<Vec<StartupDelivery>>>) -> Self {
    let mut fsm = Fsm::new(context);
    fsm.start_with(StartupState::Initial, ());
    let initial_seen = seen.clone();
    fsm.when_with_state_timeout(StartupState::Initial, Some(Duration::ZERO), move |context, _, message, _| {
      if StartupDelivery::record(&initial_seen, context, message) {
        Ok(Some(FsmState::goto(StartupState::Done)))
      } else {
        Ok(Some(FsmState::stay()))
      }
    });
    fsm.when(StartupState::Done, move |context, _, message, _| {
      StartupDelivery::record(&seen, context, message);
      Ok(Some(FsmState::stay()))
    });
    fsm.initialize(context).expect("the machine enters its first state");
    Self(fsm)
  }
}

impl Actor for ZeroTimeoutsFsm {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.0.pre_start(context)?;
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::ZERO));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    self.0.receive(context, message)
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReceiveTimeoutModelState {
  setting: Setting,
  configured_dur: i64,
  scheduled_dur: i64,
  last_fired_dur: i64,
  task: Task,
  queued: i64,
  delivered: i64,
  dropped: i64,
  fires: i64,
  epoch: i64,
  fire_senders: BTreeSet<TimeoutSender>,
  fires_this_epoch: i64,
  alive: bool,
  restarts: i64,
  startup_deliveries: Vec<StartupDelivery>,
  poison_pill_sends: PoisonPillSends,
  armed: bool,
}

struct ReceiveTimeoutDriver {
  executor: Arc<Executor>,
  _dead_letter_bus: EventStreamBus,
  clock: Arc<MbtClock>,
  actor: ActorRef,
  dead_letters_ref: ActorRef,
  delivered: Arc<AtomicI64>,
  dropped: Arc<Mutex<Vec<DroppedTimeout>>>,
  restarts: Arc<AtomicI64>,
  pending_hook: Arc<spin::Mutex<Option<Option<Setting>>>>,
  pending_restart_setting: Arc<spin::Mutex<Option<ReceiveTimeoutSetting>>>,
  timeout_enqueues: Arc<Mutex<TimeoutEnqueues>>,
  startup_deliveries: Vec<StartupDelivery>,
  epoch: i64,
  fires_this_epoch: i64,
  last_deadline: Option<Duration>,
  last_version: u32,
}

impl Default for ReceiveTimeoutDriver {
  fn default() -> Self {
    let clock = Arc::new(MbtClock::new());
    let executor = catching_executor_with_clock("DeathWatch", clock.clone());
    let dead_letter_bus = EventStreamBus::new();
    executor.set_dead_letter_bus(dead_letter_bus.downgrade());
    executor.register_not_influence_receive_timeout(TypeId::of::<NotInfluencingMsg>());
    executor.register_not_influence_receive_timeout(TypeId::of::<NotInfluencingSetTimeoutCmd>());
    executor.register_not_influence_receive_timeout(TypeId::of::<MultiNotInfluencingSetTimeoutCmd>());
    executor.register_not_influence_receive_timeout(TypeId::of::<StartNotInfluenceTimerCmd>());

    let dropped = Arc::new(Mutex::new(Vec::new()));
    let observed_drops = dropped.clone();
    let dl_ref = executor.dead_letters();
    let collector =
      executor.function_ref("mbtReceiveTimeoutDeadLetters", move |_: Option<&ActorRef>, message: Message| {
        let Some(dl) = message.downcast_ref::<DeadLetter>() else {
          return;
        };
        if let Some(timeout) = dl.message().downcast_ref::<ReceiveTimeout>() {
          observed_drops.lock().push(DroppedTimeout {
            timeout: timeout.timeout(),
            recipient: dl.recipient().key(),
            sender: dl.sender().key(),
          });
        }
      });
    dead_letter_bus.subscribe(Some(collector), EventClass::of::<DeadLetter>());

    let delivered = Arc::new(AtomicI64::new(0));
    let restarts = Arc::new(AtomicI64::new(0));
    let pending_hook = Arc::new(spin::Mutex::new(None));
    let pending_restart_setting = Arc::new(spin::Mutex::new(None));
    let timeout_enqueues = Arc::new(Mutex::new(TimeoutEnqueues::default()));
    let mut dispatch = DispatchSettings::new();
    dispatch.set_mailbox_kind(
      TIMEOUT_MAILBOX,
      MailboxKind::Custom(Arc::new(TimeoutQueueFactory(timeout_enqueues.clone())), MailboxSemantics::UnboundedDeque),
    );
    executor.set_dispatch_settings(dispatch);

    let target_props = Props::new({
      let delivered = Arc::clone(&delivered);
      let restarts = Arc::clone(&restarts);
      let pending_hook = Arc::clone(&pending_hook);
      let pending_restart_setting = Arc::clone(&pending_restart_setting);
      move || TargetActor {
        delivered: Arc::clone(&delivered),
        restarts: Arc::clone(&restarts),
        pending_hook: Arc::clone(&pending_hook),
        pending_restart_setting: Arc::clone(&pending_restart_setting),
      }
    });
    let actor = Self::spawn_target(&executor, target_props.with_mailbox(TIMEOUT_MAILBOX));
    Self {
      executor,
      _dead_letter_bus: dead_letter_bus,
      clock,
      actor,
      dead_letters_ref: dl_ref,
      delivered,
      dropped,
      restarts,
      pending_hook,
      pending_restart_setting,
      timeout_enqueues,
      startup_deliveries: Vec::new(),
      epoch: 0,
      fires_this_epoch: 0,
      last_deadline: None,
      last_version: 0,
    }
  }
}

impl ReceiveTimeoutDriver {
  fn spawn_target(executor: &Executor, props: Props) -> ActorRef {
    let supervisor = executor.try_spawn_user(Props::new(|| RestartSupervisor), Some("sup")).expect("spawn supervisor");
    let target_slot = Arc::new(spin::Mutex::new(None));
    supervisor.send_message(
      Message::new(SpawnTargetCmd { props: Arc::new(spin::Mutex::new(Some(props))), slot: Arc::clone(&target_slot) }),
      executor.dead_letters(),
    );
    executor.run_until_idle();
    let actor = target_slot.lock().take();
    actor.expect("supervisor spawned target actor")
  }

  fn spawn_startup_actor(&mut self, props: Props) -> Result {
    self.actor = self.executor.try_spawn_user(props.with_mailbox(TIMEOUT_MAILBOX), Some("startup"))?;
    Ok(())
  }

  fn poison_pill_at_zero_timeout(&mut self) -> Result {
    let delivered = self.delivered.clone();
    self.spawn_startup_actor(Props::new(move || ZeroTimeoutTarget(delivered.clone())))?;
    self.actor.send_message(Message::new(PoisonPill), self.dead_letters_ref.clone());
    self.executor.run_until_idle();
    if self.dropped.lock().iter().any(|dropped| !dropped.timeout.is_zero()) {
      return Err(io::Error::other("PoisonPill dead letters must contain ReceiveTimeout(0)").into());
    }
    Ok(())
  }

  fn fsm_with_zero_timeouts(&mut self) -> Result {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let deliveries = seen.clone();
    self.spawn_startup_actor(Props::with_context(move |context| ZeroTimeoutsFsm::new(context, deliveries.clone())))?;
    self.executor.run_until_idle();
    self.startup_deliveries = mem::take(&mut *seen.lock());
    let timeouts = self.startup_deliveries.iter().filter(|event| **event != StartupDelivery::StateTimeout).count();
    self.delivered.store(timeouts as i64, Ordering::SeqCst);
    Ok(())
  }

  fn current_task(&self) -> Task {
    let Some(state) =
      self.executor.inner.with(|s| s.receive_timeouts.get(&self.actor.key()).map(|(state, _, _)| *state))
    else {
      return Task::Empty;
    };
    if state.scheduled().is_some() {
      return Task::Scheduled;
    }
    let debug = format!("{state:?}");
    if debug.contains("task: Fired") {
      Task::Fired
    } else {
      Task::Empty
    }
  }

  /// Reads the cell's record that the actor set a receive timeout, as the
  /// executor's node of the actor shares it.
  fn receive_timeout_recorded(&self) -> bool {
    self
      .actor
      .actor_node()
      .is_some_and(|node| node.is_active() && node.activity().is_some_and(|activity| activity.receive_timeout_set()))
  }

  fn current_deadline(&self) -> Option<Duration> {
    self
      .executor
      .inner
      .with(|s| s.receive_timeouts.get(&self.actor.key()).and_then(|(state, _, _)| state.scheduled().map(|(d, _)| d)))
  }

  fn current_scheduled_duration(&self) -> Option<Duration> {
    self
      .executor
      .inner
      .with(|s| s.receive_timeouts.get(&self.actor.key()).and_then(|(state, _, _)| state.scheduled().map(|(_, d)| d)))
  }

  fn run_timer_not_influencing(&mut self) -> Result {
    self.push_front_and_run_one(Message::new(StartNotInfluenceTimerCmd))?;
    self.executor.scheduler.fire_due_tasks(&|| {});
    self.clock.advance(Duration::from_secs(2));
    self.timeout_enqueues.lock().prioritize_next_timer = true;
    self.executor.scheduler.fire_due_tasks(&|| {});
    self.timeout_enqueues.lock().prioritize_next_timer = false;
    let ran = self.executor.run_one();
    if !ran {
      return Err(io::Error::other("expected run_one to process timer-delivered NotInfluenceReceiveTimeout").into());
    }
    Ok(())
  }

  fn run_restart(&mut self) -> Result {
    let before_deadline = self.current_deadline();
    self.clock.advance(Duration::from_secs(1));
    let target_mailbox =
      self.executor.mailbox_of(&self.actor).ok_or_else(|| io::Error::other("target actor mailbox missing"))?;
    self.push_front_and_run_one(Message::new(FailMsg))?;
    let after_fail_deadline = self.current_deadline();
    let failed_scheduled = after_fail_deadline.is_some() && after_fail_deadline != before_deadline;
    // Advance the clock before Recreate so finish_recreate arms a distinct deadline
    // that we can independently observe instead of crediting schedules unconditionally.
    self.clock.advance(Duration::from_secs(1));
    // Hold off queued ReceiveTimeout messages while supervisor Restart + Recreate finish.
    target_mailbox.suspend();
    self.executor.run_until_idle();
    target_mailbox.resume();
    if target_mailbox.number_of_messages() > 0 {
      Mailbox::schedule(&target_mailbox);
    }
    let after_recreate_deadline = self.current_deadline();
    let recreated_scheduled = after_recreate_deadline.is_some() && after_recreate_deadline != after_fail_deadline;
    let after_version = self.current_version();
    let schedules = i64::from(failed_scheduled) + i64::from(recreated_scheduled);
    if schedules > 0 {
      self.epoch += schedules;
      self.fires_this_epoch = 0;
    }
    self.last_deadline = after_recreate_deadline;
    self.last_version = after_version;
    Ok(())
  }

  fn current_version(&self) -> u32 {
    self.executor.inner.with(|s| s.receive_timeouts.get(&self.actor.key()).map_or(0, |(state, _, _)| state.version()))
  }

  fn queued_count(&self) -> i64 {
    self.executor.mailbox_of(&self.actor).map_or(0, |mailbox| mailbox.number_of_messages() as i64)
  }

  fn push_front_and_run_one(&mut self, message: Message) -> Result {
    let mailbox =
      self.executor.mailbox_of(&self.actor).ok_or_else(|| io::Error::other("target actor mailbox missing"))?;
    let envelope = Envelope::new(self.actor.clone(), message, self.dead_letters_ref.clone());
    Mailbox::send_first(&mailbox, vec![envelope])
      .map_err(|_| io::Error::other("failed to prepend message to target mailbox"))?;
    let ran = self.executor.run_one();
    if !ran {
      return Err(io::Error::other("expected run_one to process prepended message").into());
    }
    Ok(())
  }

  fn sync_epoch_from_deadline(&mut self) {
    let cur_deadline = self.current_deadline();
    let cur_version = self.current_version();
    if cur_deadline.is_some() && cur_deadline != self.last_deadline {
      self.epoch += 1;
      self.fires_this_epoch = 0;
    }
    self.last_deadline = cur_deadline;
    self.last_version = cur_version;
  }
}

impl State<ReceiveTimeoutDriver> for ReceiveTimeoutModelState {
  fn from_driver(driver: &ReceiveTimeoutDriver) -> Result<Self> {
    let alive = driver.executor.is_live(&driver.actor);
    let actor = driver.actor.key();
    let dead_letters = driver.dead_letters_ref.key();
    let raw_setting = driver.executor.receive_timeout_setting(actor);
    let setting = Setting::from_rust(raw_setting);
    let configured_dur = dur_from_rust_setting(raw_setting);
    let scheduled_dur = driver.current_scheduled_duration().map_or(NO_DUR, dur_from_rust_duration);
    let dropped = driver.dropped.lock();
    if dropped.iter().any(|timeout| timeout.recipient != actor || timeout.sender != dead_letters) {
      return Err(io::Error::other(format!("unexpected ReceiveTimeout dead letters: {dropped:?}")).into());
    }
    let enqueues = driver.timeout_enqueues.lock();
    let fire_senders = enqueues
      .senders
      .iter()
      .map(|&sender| {
        if sender == dead_letters {
          TimeoutSender::NoSender
        } else if sender == actor {
          TimeoutSender::SelfSender
        } else {
          TimeoutSender::Other
        }
      })
      .collect();
    Ok(Self {
      setting,
      configured_dur,
      scheduled_dur,
      last_fired_dur: enqueues.last_fired_dur,
      task: driver.current_task(),
      queued: driver.queued_count(),
      delivered: driver.delivered.load(Ordering::SeqCst),
      dropped: dropped.len() as i64,
      fires: enqueues.senders.len() as i64,
      epoch: driver.epoch,
      fire_senders,
      fires_this_epoch: driver.fires_this_epoch,
      alive,
      restarts: driver.restarts.load(Ordering::SeqCst),
      startup_deliveries: driver.startup_deliveries.clone(),
      poison_pill_sends: enqueues.poison_pill_sends(),
      armed: driver.receive_timeout_recorded(),
    })
  }
}

impl ReplayDriver for ReceiveTimeoutDriver {
  type State = ReceiveTimeoutModelState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => {
        *self = Self::default();
      },
      | "SetTimeout" => {
        let s: Setting = pick_enum(step, "s")?;
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(SetTimeoutCmd(s)))?;
        self.sync_epoch_from_deadline();
      },
      | "SetTimeoutWithDur" => {
        let s: Setting = pick_enum(step, "s")?;
        let dur = pick_i64(step, "dur")?;
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(SetTimeoutWithDurCmd(dur_into_rust_setting(dur, s))))?;
        self.sync_epoch_from_deadline();
      },
      | "SetTimeoutNotInfluencing" => {
        let s: Setting = pick_enum(step, "s")?;
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(NotInfluencingSetTimeoutCmd(s)))?;
        self.sync_epoch_from_deadline();
      },
      | "SetTimeoutMultiNotInfluencing" => {
        let second: Setting = pick_enum(step, "s")?;
        let second_dur = pick_i64(step, "dur")?;
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(MultiNotInfluencingSetTimeoutCmd(
          ReceiveTimeoutSetting::Finite(FINITE_LONG_TIMEOUT),
          dur_into_rust_setting(second_dur, second),
        )))?;
        self.sync_epoch_from_deadline();
      },
      | "ProcessInfluencing" => {
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(InfluencingMsg))?;
        self.sync_epoch_from_deadline();
      },
      | "ProcessNotInfluencing" => {
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(NotInfluencingMsg))?;
        self.sync_epoch_from_deadline();
      },
      | "ProcessClassified" => {
        let kind = pick_i64(step, "kind")?;
        self.clock.advance(Duration::from_secs(1));
        match kind {
          | MSG_REGULAR => self.push_front_and_run_one(Message::new(InfluencingMsg))?,
          | MSG_IDENTIFY => self.push_front_and_run_one(Message::new(Identify::new(Option::<()>::None)))?,
          | MSG_NOT_INFLUENCE => self.push_front_and_run_one(Message::new(NotInfluencingMsg))?,
          | MSG_TIMER_NOT_INFLUENCE => self.run_timer_not_influencing()?,
          | other => return Err(io::Error::other(format!("unexpected classified message kind `{other}`")).into()),
        }
        self.sync_epoch_from_deadline();
      },
      | "DeadlineComes" => {
        let deadline = self
          .current_deadline()
          .ok_or_else(|| io::Error::other("deadlineComes requires a scheduled receive timeout"))?;
        let queued_before = self.queued_count();
        self.clock.set(deadline);
        let fired = self.executor.fire_one_receive_timeout(self.clock.get());
        if !fired {
          return Err(io::Error::other("fire_one_receive_timeout returned false at deadline").into());
        }
        let queued_after = self.queued_count();
        if queued_after != queued_before + 1 {
          return Err(
            io::Error::other(format!(
              "deadlineComes expected mailbox length {} -> {}, got {}",
              queued_before,
              queued_before + 1,
              queued_after
            ))
            .into(),
          );
        }
        self.fires_this_epoch += 1;
        self.last_deadline = self.current_deadline();
        self.last_version = self.current_version();
      },
      | "ProcessReceiveTimeout" => {
        self.clock.advance(Duration::from_secs(1));
        let ran = self.executor.run_one();
        if !ran {
          return Err(io::Error::other("processReceiveTimeout expected one queued ReceiveTimeout").into());
        }
        self.sync_epoch_from_deadline();
      },
      | "ChildTerminated" => {
        self.clock.advance(Duration::from_secs(1));
        let change = pick_bool(step, "change")?;
        let hook_setting: Setting = pick_enum(step, "hookSetting")?;
        *self.pending_hook.lock() = Some(if change { Some(hook_setting) } else { None });
        let target_mailbox =
          self.executor.mailbox_of(&self.actor).ok_or_else(|| io::Error::other("target actor mailbox missing"))?;
        // Suspend target's user mailbox so system messages (DeathWatchNotification)
        // run without consuming any queued ReceiveTimeout user messages.
        target_mailbox.suspend();
        let child =
          self.executor.spawn_child(&self.actor, Props::new(|| Guardian), None, SupervisorStrategy::default_strategy());
        self.executor.run_until_idle();
        self.executor.stop(&child);
        self.executor.run_until_idle();
        target_mailbox.resume();
        if target_mailbox.number_of_messages() > 0 {
          Mailbox::schedule(&target_mailbox);
        }
        self.sync_epoch_from_deadline();
      },
      | "Restart" => {
        self.run_restart()?;
      },
      | "RestartSettingTimeout" => {
        let s: Setting = pick_enum(step, "s")?;
        let dur = pick_i64(step, "dur")?;
        *self.pending_restart_setting.lock() = Some(dur_into_rust_setting(dur, s));
        self.run_restart()?;
      },
      | "Stop" => {
        self.executor.stop(&self.actor);
        self.executor.run_until_idle();
        self.last_deadline = None;
        self.last_version = 0;
      },
      | "PoisonPillAtZeroTimeout" => self.poison_pill_at_zero_timeout()?,
      | "FsmWithZeroTimeouts" => self.fsm_with_zero_timeouts()?,
      | other => {
        return Err(io::Error::other(format!("unexpected receive_timeout action `{other}`")).into());
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReceiveTimeoutDriver {
  type State = ReceiveTimeoutModelState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_mbt() {
  run_mbt("receive_timeout_mbt", SPEC, None, SEED, 40, 25, ReceiveTimeoutDriver::default());
  replay_scenario("firedIsDeliveredAfterTurnOffTest");
}

fn replay_scenario(run: &str) {
  let config = TestRunner {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: run.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, ReceiveTimeoutDriver::default())
    } else {
      run_test(ReceiveTimeoutDriver::default(), config)
    }
  }
  .unwrap_or_else(|error| panic!("{run}: {error:#}"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_sender_mbt() {
  replay_scenario("deadlineHasNoSenderTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_child_stop_mbt() {
  replay_scenario("childStopKeepsDeadlineTest");
  replay_scenario("hookTurnOffStillFiresTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_zero_poison_pill_mbt() {
  replay_scenario("poisonPillAtZeroTimeoutTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_zero_fsm_mbt() {
  replay_scenario("fsmWithZeroTimeoutsTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_schedule_mbt() {
  replay_scenario("setTimeoutMatchesTheSettingTest");
  replay_scenario("influencingReschedulesTest");
  replay_scenario("classifyMessagesTest");
  replay_scenario("firedCarriesConfiguredDurationTest");
  replay_scenario("timerNotInfluencingKeepsDeadlineTest");
  replay_scenario("stopCancelsAndDropsTest");
  replay_scenario("multiSetInNotInfluencingUsesLastTest");
  replay_scenario("restartSchedulesPreStartTimeoutTest");
  replay_scenario("restartPreStartTimeoutFiresTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_record_mbt() {
  replay_scenario("notInfluencingSetReschedulesTest");
  replay_scenario("firstSetInNotInfluencingTest");
  replay_scenario("restartKeepsTheRecordTest");
}

const CHILD_TERMINATED: &str = "action childTerminated(change: bool, s: Setting): bool = {";
const CHILD_TERMINATED_MUTANT: &str =
  "action childTerminated(change: bool, s: Setting): bool = childTerminatedBugChecks(change, s)\n  \
   action childTerminatedFixed(change: bool, s: Setting): bool = {";

/// A type registered as `NotInfluenceReceiveTimeout` after the actor has
/// looked the registered types up once still keeps the deadline: the cell's
/// copy of the types follows the registration (#2322).
#[test]
fn a_late_registration_reaches_a_cell_that_already_looked() {
  let mut driver = ReceiveTimeoutDriver::default();
  driver.clock.advance(Duration::from_secs(1));
  driver.push_front_and_run_one(Message::new(SetTimeoutCmd(Setting::Finite))).expect("set the timeout");
  driver.clock.advance(Duration::from_secs(1));
  driver.push_front_and_run_one(Message::new(InfluencingMsg)).expect("handle a message that influences it");
  let deadline = driver.current_deadline().expect("a deadline after the influencing message");
  driver.executor.register_not_influence_receive_timeout(TypeId::of::<LateQuietMsg>());
  driver.clock.advance(Duration::from_secs(1));
  driver.push_front_and_run_one(Message::new(LateQuietMsg)).expect("handle the late registered type");
  assert_eq!(driver.current_deadline(), Some(deadline), "a NotInfluenceReceiveTimeout message keeps the deadline");
}

const SET_TIMEOUT: &str =
  "action setTimeout(s: Setting): bool = setTimeoutIn(s, SHORT_DUR, true, SetTimeout({ s: s }))";
const DEADLINE_COMES: &str = "action deadlineComes: bool = fireWith(NoSender, scheduledDur)";
const PROCESS_CLASSIFIED: &str =
  "action processClassified(kind: int): bool = processClassifiedWith(kind, not(isNotInfluence(kind)))";
const STOP_ACTION: &str = "action stop: bool = all {";
const SET_TIMEOUT_MULTI: &str = "action setTimeoutMultiNotInfluencing(\n    first: Setting,\n    firstDur: int,\n    second: Setting,\n    secondDur: int\n  ): bool = {";

const MUTANTS: &[RunMutant<'_, ReceiveTimeoutModelState>] = &[
  RunMutant {
    name: "keeps-the-deadline",
    from: DEADLINE_COMES,
    to: "action deadlineComes: bool = deadlineComesBugKeeps",
    run: "deadlineHasNoSenderTest",
    at: "DeadlineComes",
    differs: |model, rust| (model.task, rust.task) == (Task::Scheduled, Task::Fired),
  },
  RunMutant {
    name: "self-sender",
    from: DEADLINE_COMES,
    to: "action deadlineComes: bool = deadlineComesBugSelfSender",
    run: "deadlineHasNoSenderTest",
    at: "DeadlineComes",
    differs: |model, rust| {
      model.fire_senders.iter().copied().eq([TimeoutSender::SelfSender])
        && rust.fire_senders.iter().copied().eq([TimeoutSender::NoSender])
    },
  },
  RunMutant {
    name: "fired-wrong-duration",
    from: DEADLINE_COMES,
    to: "action deadlineComes: bool = deadlineComesBugWrongDuration",
    run: "firedCarriesConfiguredDurationTest",
    at: "DeadlineComes",
    differs: |model, rust| (model.last_fired_dur, rust.last_fired_dur) == (SHORT_DUR, LONG_DUR),
  },
  RunMutant {
    name: "identify-influences-timeout",
    from: PROCESS_CLASSIFIED,
    to: "action processClassified(kind: int): bool = processClassifiedWith(kind, kind == MSG_IDENTIFY or not(isNotInfluence(kind)))",
    run: "classifyMessagesTest",
    at: "ProcessClassified",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Scheduled, Task::Scheduled) && model.epoch == rust.epoch + 1
    },
  },
  RunMutant {
    name: "timer-not-influencing-cancels",
    from: PROCESS_CLASSIFIED,
    to: "action processClassified(kind: int): bool = processClassifiedWith(kind, kind == MSG_TIMER_NOT_INFLUENCE or not(isNotInfluence(kind)))",
    run: "timerNotInfluencingKeepsDeadlineTest",
    at: "ProcessClassified",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Scheduled, Task::Scheduled) && model.epoch == rust.epoch + 1
    },
  },
  RunMutant {
    name: "non-finite-schedules",
    from: SET_TIMEOUT,
    to: "action setTimeout(s: Setting): bool = setTimeoutBugSchedulesNonFinite(s)",
    run: "setTimeoutMatchesTheSettingTest",
    at: "SetTimeout",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Scheduled, Task::Empty)
        && model.setting == Setting::Infinite
        && rust.setting == Setting::Infinite
    },
  },
  RunMutant {
    name: "stop-keeps-deadline",
    from: STOP_ACTION,
    to: "action stop: bool = stopBugKeepsDeadline\n  action stopFixed: bool = all {",
    run: "stopCancelsAndDropsTest",
    at: "Stop",
    differs: |model, rust| !model.alive && !rust.alive && (model.task, rust.task) == (Task::Scheduled, Task::Empty),
  },
  RunMutant {
    name: "stop-keeps-queued",
    from: STOP_ACTION,
    to: "action stop: bool = stopBugKeepsQueued\n  action stopFixed: bool = all {",
    run: "stopCancelsAndDropsTest",
    at: "Stop",
    differs: |model, rust| {
      !model.alive
        && !rust.alive
        && (model.queued, rust.queued) == (1, 0)
        && (model.dropped, rust.dropped) == (0, 1)
    },
  },
  RunMutant {
    name: "multi-set-compares-value",
    from: SET_TIMEOUT_MULTI,
    to: "action setTimeoutMultiNotInfluencing(\n    first: Setting,\n    firstDur: int,\n    second: Setting,\n    secondDur: int\n  ): bool = setTimeoutMultiNotInfluencingBugComparesValue(first, firstDur, second, secondDur)\n  action setTimeoutMultiNotInfluencingFixed(\n    first: Setting,\n    firstDur: int,\n    second: Setting,\n    secondDur: int\n  ): bool = {",
    run: "multiSetInNotInfluencingUsesLastTest",
    at: "SetTimeoutMultiNotInfluencing",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Scheduled, Task::Scheduled) && model.epoch + 1 == rust.epoch
    },
  },
  RunMutant {
    name: "restart-skips-finish-recreate-check",
    from: "action restartSettingTimeout(s: Setting, dur: int): bool =\n    restartSettingTimeoutWith(s, dur, true)",
    to: "action restartSettingTimeout(s: Setting, dur: int): bool =\n    restartSettingTimeoutWith(s, dur, false)",
    run: "restartSchedulesPreStartTimeoutTest",
    at: "RestartSettingTimeout",
    differs: |model, rust| model.armed && rust.armed && (model.task, rust.task) == (Task::Empty, Task::Scheduled),
  },
  RunMutant {
    name: "not-influencing-cancels",
    from: "action processNotInfluencing: bool = {",
    to: "action processNotInfluencing: bool = processNotInfluencingBugCancels\n  \
         action processNotInfluencingFixed: bool = {",
    run: "notInfluencingDoesNotRearmFiredTest",
    at: "ProcessNotInfluencing",
    differs: |model, rust| (model.task, rust.task) == (Task::Scheduled, Task::Fired) && model.epoch == rust.epoch + 1,
  },
  RunMutant {
    name: "influencing-keeps-the-deadline",
    from: "action processInfluencing: bool = {",
    to: "action processInfluencing: bool = processInfluencingBugKeeps\n  \
         action processInfluencingFixed: bool = {",
    run: "influencingReschedulesTest",
    at: "ProcessInfluencing",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Scheduled, Task::Scheduled) && model.epoch + 1 == rust.epoch
    },
  },
  RunMutant {
    name: "set-timeout-skips-scheduling",
    from: SET_TIMEOUT,
    to: "action setTimeout(s: Setting): bool = setTimeoutBugSkips(s)",
    run: "setTimeoutMatchesTheSettingTest",
    at: "SetTimeout",
    differs: |model, rust| (model.task, rust.task) == (Task::Empty, Task::Scheduled) && model.epoch + 1 == rust.epoch,
  },
  RunMutant {
    name: "gate-read-only-before",
    from: SET_TIMEOUT,
    to: "action setTimeout(s: Setting): bool = setTimeoutBugGateBefore(s)",
    run: "setTimeoutMatchesTheSettingTest",
    at: "SetTimeout",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Empty, Task::Scheduled)
        && model.armed
        && rust.armed
        && model.epoch + 1 == rust.epoch
    },
  },
  RunMutant {
    name: "not-influencing-set-ignores-the-version",
    from: "action setTimeoutNotInfluencing(s: Setting): bool =\n    \
           setTimeoutIn(s, SHORT_DUR, false, SetTimeoutNotInfluencing({ s: s }))",
    to: "action setTimeoutNotInfluencing(s: Setting): bool = setTimeoutNotInfluencingBugIgnoresVersion(s)",
    run: "notInfluencingSetReschedulesTest",
    at: "SetTimeoutNotInfluencing",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Scheduled, Task::Scheduled) && model.epoch + 1 == rust.epoch
    },
  },
  RunMutant {
    name: "restart-forgets-the-record",
    from: "action restart: bool = restartKeeping(armed)",
    to: "action restart: bool = restartKeeping(false)",
    run: "restartKeepsTheRecordTest",
    at: "Restart",
    differs: |model, rust| !model.armed && rust.armed,
  },
  RunMutant {
    name: "hook-checks-rearm",
    from: CHILD_TERMINATED,
    to: CHILD_TERMINATED_MUTANT,
    run: "childStopKeepsDeadlineTest",
    at: "ChildTerminated",
    differs: |model, rust| {
      model.task == Task::Scheduled && rust.task == Task::Scheduled && model.epoch == rust.epoch + 1
    },
  },
  RunMutant {
    name: "hook-checks-cancel",
    from: CHILD_TERMINATED,
    to: CHILD_TERMINATED_MUTANT,
    run: "hookTurnOffKeepsDeadlineTest",
    at: "ChildTerminated",
    differs: |model, rust| (model.task, rust.task) == (Task::Empty, Task::Scheduled),
  },
  RunMutant {
    name: "discards-after-turn-off",
    from: "action processReceiveTimeout: bool = {",
    to: "action processReceiveTimeout: bool = processReceiveTimeoutBugDiscards\n  \
         action processReceiveTimeoutFixed: bool = {",
    run: "firedIsDeliveredAfterTurnOffTest",
    at: "ProcessReceiveTimeout",
    differs: |model, rust| (model.delivered, rust.delivered) == (0, 1),
  },
  RunMutant {
    name: "poison-pill-drops-one-timeout",
    from: "action poisonPillAtZeroTimeout: bool = stopAfterZeroTimeouts(1, 1)",
    to: "action poisonPillAtZeroTimeout: bool = stopAfterZeroTimeouts(0, 1)",
    run: "poisonPillAtZeroTimeoutTest",
    at: "PoisonPillAtZeroTimeout",
    differs: |model, rust| (model.dropped, rust.dropped) == (1, 2),
  },
  RunMutant {
    name: "both-timeouts-before-poison-pill",
    from: "action poisonPillAtZeroTimeout: bool = stopAfterZeroTimeouts(1, 1)",
    to: "action poisonPillAtZeroTimeout: bool = stopAfterZeroTimeouts(2, 0)",
    run: "poisonPillAtZeroTimeoutTest",
    at: "PoisonPillAtZeroTimeout",
    differs: |model, rust| {
      (model.dropped, rust.dropped) == (2, 2)
        && model.poison_pill_sends == (PoisonPillSends { before: 2, after: 0 })
        && rust.poison_pill_sends == (PoisonPillSends { before: 1, after: 1 })
    },
  },
  RunMutant {
    name: "fsm-loses-state-timeout",
    from: "action fsmWithZeroTimeouts: bool = deliverStartupTimeouts(List(StateTimeout, ReceiveTimeoutZero))",
    to: "action fsmWithZeroTimeouts: bool = deliverStartupTimeouts(List(ReceiveTimeoutZero))",
    run: "fsmWithZeroTimeoutsTest",
    at: "FsmWithZeroTimeouts",
    differs: |model, rust| {
      model.startup_deliveries == [StartupDelivery::ReceiveTimeoutZero]
        && rust.startup_deliveries == [StartupDelivery::StateTimeout, StartupDelivery::ReceiveTimeoutZero]
    },
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, SEED, MUTANTS, ReceiveTimeoutDriver::default);
}
