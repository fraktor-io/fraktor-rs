// SPDX-License-Identifier: Apache-2.0

//! Classic `Fsm` (`Buncher`) example.
//!
//! Teaches:
//! - Defining finite states (`Idle`, `Active`) and state data (`Uninitialized`, `Todo`)
//! - Handling state events with `when`, state timeouts with `when_with_state_timeout` + `StateTimeout`
//! - Sharing common event logic with `when_unhandled`, emitting batches in `on_transition_with_data`,
//!   and observing shutdown in `on_termination`
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/actor/FSMDocSpec.scala`
//!   (`#simple-fsm`, `#simple-state`, `#simple-events`, `#when-syntax`, `#transition-syntax`,
//!   `#unhandled-syntax`, `#termination-syntax`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_fsm_buncher`

use std::{
  io::{self, Write},
  sync::{
    atomic::{AtomicU64, Ordering},
    mpsc, Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmStopReason;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;

use fraktor_examples::run_example;
#[derive(Clone)]
struct ControlledClock(Arc<AtomicU64>);

impl ControlledClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(0)))
  }

  fn advance(&self, by: Duration) {
    let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
    self.0.fetch_add(nanos, Ordering::SeqCst);
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
  Idle,
  Active,
}

#[derive(Clone, Debug)]
enum Data {
  Uninitialized,
  Todo { target: ActorRef, queue: Vec<i32> },
}

struct SetTarget(ActorRef);
struct Queue(i32);
struct Flush;
struct Batch(Vec<i32>);

fn emit(tx: &Arc<Mutex<mpsc::Sender<String>>>, line: impl Into<String>) {
  if let Ok(guard) = tx.lock() {
    let _sent = guard.send(line.into());
  }
}

fn build_buncher(context: &mut ActorContext<'_>, log: Arc<Mutex<mpsc::Sender<String>>>) -> Fsm<State, Data> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(State::Idle, Data::Uninitialized);

  fsm.when(State::Idle, |_ctx: &mut ActorContext<'_>, _view: &FsmView<State>, event: &Message, data: &Data| {
    if let (Some(SetTarget(target)), Data::Uninitialized) = (event.downcast_ref::<SetTarget>(), data) {
      return Ok(Some(FsmState::stay().using(Data::Todo { target: target.clone(), queue: Vec::new() })));
    }
    Ok(None)
  });

  fsm.on_transition_with_data(|ctx: &mut ActorContext<'_>, from: &State, to: &State, previous: &Data, _next: &Data| {
    if let (State::Active, State::Idle, Data::Todo { target, queue }) = (from, to, previous) {
      ctx.tell(target, Batch(queue.clone()));
    }
  });

  fsm.when_with_state_timeout(
    State::Active,
    Some(Duration::from_secs(1)),
    |_ctx: &mut ActorContext<'_>, _view: &FsmView<State>, event: &Message, data: &Data| {
      if event.is::<Flush>() || event.is::<StateTimeout>() {
        if let Data::Todo { target, .. } = data {
          return Ok(Some(FsmState::goto(State::Idle).using(Data::Todo { target: target.clone(), queue: Vec::new() })));
        }
      }
      Ok(None)
    },
  );

  let unhandled_log = Arc::clone(&log);
  fsm.when_unhandled(move |_ctx: &mut ActorContext<'_>, view: &FsmView<State>, event: &Message, data: &Data| {
    if let (Some(Queue(item)), Data::Todo { target, queue }) = (event.downcast_ref::<Queue>(), data) {
      let mut next_queue = queue.clone();
      next_queue.push(*item);
      return Ok(Some(FsmState::goto(State::Active).using(Data::Todo { target: target.clone(), queue: next_queue })));
    }
    emit(
      &unhandled_log,
      format!("unhandled in {:?} (uninitialized={})", view.state_name(), matches!(data, Data::Uninitialized)),
    );
    Ok(Some(FsmState::stay()))
  });

  fsm.on_termination(move |_ctx: &mut ActorContext<'_>, reason: &FsmStopReason, state: &State, _data: &Data| {
    emit(&log, format!("terminated: reason={reason:?} state={state:?}"));
  });

  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let log = Arc::new(Mutex::new(tx));

  let clock = ControlledClock::new();
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(ClockSetup::new(Arc::new(clock.clone())));
  let mut system = ActorSystem::with_setup("classic-fsm-buncher", Arc::new(ChannelBoundary::new()), setup);

  let batch_log = Arc::clone(&log);
  let target = system.function_ref("batch-target", move |_: Option<&ActorRef>, message: Message| {
    if let Some(Batch(items)) = message.downcast_ref::<Batch>() {
      emit(&batch_log, format!("batch: {items:?}"));
    }
  });

  let fsm_log = Arc::clone(&log);
  let buncher = system.actor_of(Props::with_context(move |context| build_buncher(context, Arc::clone(&fsm_log))));
  let no_sender = system.dead_letters();

  buncher.tell(Queue(10), no_sender.clone());
  system.run_until_idle();

  buncher.tell(SetTarget(target), no_sender.clone());
  buncher.tell(Queue(42), no_sender.clone());
  buncher.tell(Queue(43), no_sender.clone());
  system.run_until_idle();
  clock.advance(Duration::from_secs(1));
  system.run_until_idle();

  buncher.tell(Queue(44), no_sender.clone());
  buncher.tell(Flush, no_sender.clone());
  buncher.tell(Queue(45), no_sender.clone());
  system.run_until_idle();
  clock.advance(Duration::from_secs(1));
  system.run_until_idle();

  buncher.tell(PoisonPill, no_sender);
  system.run_until_idle();

  while let Ok(line) = rx.try_recv() {
    writeln!(out, "{line}")?;
  }

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(Duration::from_secs(5));
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
