// SPDX-License-Identifier: Apache-2.0

//! End-to-end fault-tolerance sample (`FaultHandlingDocSample`).
//!
//! Teaches:
//! - Supervision hierarchy (`Worker` -> `CounterService` -> `Storage` & `Counter`)
//! - Isolating risky persistence (`Storage`) from valuable in-memory state (`Counter`)
//! - Limiting restarts (`OneForOneStrategy(max_retries = 3, within = 5s)`), watching the stopped
//!   child (`Terminated`), backing off, and reconnecting via the `Scheduler`
//! - Buffering requests in a backlog until initial state loads, then forwarding with `ActorRef::forward`
//! - Querying progress with `ActorRef::ask_with_timeout` and `AskFuture::pipe_to`
//!
//! Pekko v2.0.0 sources:
//! - `docs/src/test/scala/docs/actor/FaultHandlingDocSample.scala` (`#all`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_fault_handling_sample`

use std::{
  collections::BTreeMap,
  io::{self, Write},
  panic::panic_any,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::RestartLimit;
use fraktor_actor_kernel::kernel::actor::supervision::RestartWindow;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_port::Clock;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_examples::{
  run_example,
  typed_scheduler::{ManualClock, TICK_STEP},
};
const TOTAL_COUNT: i64 = 51;
const MAX_BACKLOG: usize = 10_000;
const MAX_STEPS: usize = 1_000;

struct Start;
#[derive(Clone, Copy)]
struct Do;
struct Progress {
  count: i64,
  percent: f64,
}

#[derive(Clone, Copy)]
struct Increment(i64);
#[derive(Clone, Copy)]
struct GetCurrentCount;
struct CurrentCount {
  _key: String,
  count: i64,
}
struct ServiceUnavailable;
#[derive(Clone, Copy)]
struct Reconnect;

struct UseStorage(Option<ActorRef>);

#[derive(Clone)]
struct Entry {
  key: String,
  value: i64,
}
struct Store(Entry);
struct Get(String);
struct StorageException;

struct SampleTelemetry {
  progress_lines: Mutex<Vec<String>>,
  storage_restarts: AtomicUsize,
  storage_terminated: AtomicBool,
  storage_reconnected: AtomicBool,
  completed: AtomicBool,
}

impl SampleTelemetry {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      progress_lines: Mutex::new(Vec::new()),
      storage_restarts: AtomicUsize::new(0),
      storage_terminated: AtomicBool::new(false),
      storage_reconnected: AtomicBool::new(false),
      completed: AtomicBool::new(false),
    })
  }
}

struct DummyDb {
  entries: Mutex<BTreeMap<String, i64>>,
}

impl DummyDb {
  fn new() -> Arc<Self> {
    Arc::new(Self { entries: Mutex::new(BTreeMap::new()) })
  }

  fn save(&self, key: String, value: i64) {
    if (11..=14).contains(&value) {
      panic_any(StorageException);
    }
    if let Ok(mut guard) = self.entries.lock() {
      guard.insert(key, value);
    }
  }

  fn load(&self, key: &str) -> Option<i64> {
    self.entries.lock().ok().and_then(|guard| guard.get(key).copied())
  }
}

struct Listener {
  telemetry: Arc<SampleTelemetry>,
}

impl Actor for Listener {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_secs(5)));
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(progress) = message.downcast_ref::<Progress>() {
      if self.telemetry.completed.load(Ordering::Acquire) {
        return Ok(());
      }
      if let Ok(mut lines) = self.telemetry.progress_lines.lock() {
        lines.push(format!("progress: {}/{TOTAL_COUNT} ({:.1}%)", progress.count, progress.percent));
      }
      if progress.percent >= 100.0 {
        self.telemetry.completed.store(true, Ordering::Release);
      }
    } else if message.downcast_ref::<ReceiveTimeout>().is_some() {
      self.telemetry.completed.store(true, Ordering::Release);
    };
    Ok(())
  }
}

struct Worker {
  db: Arc<DummyDb>,
  telemetry: Arc<SampleTelemetry>,
  progress_listener: Option<ActorRef>,
  counter_coordinator: Option<ActorRef>,
  schedule: Option<Arc<dyn Cancellable>>,
}

impl Actor for Worker {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(1).with_decider(|_child, cause| {
      if cause.is::<ServiceUnavailable>() {
        Directive::Stop
      } else {
        Directive::Restart
      }
    })
  }

  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let db = Arc::clone(&self.db);
    let telemetry = Arc::clone(&self.telemetry);
    if let Ok(coordinator) = ctx.actor_of(
      Props::new(move || CounterCoordinator {
        db: Arc::clone(&db),
        telemetry: Arc::clone(&telemetry),
        key: String::from("counter"),
        storage: None,
        counter: None,
        backlog: Vec::new(),
        reconnect_scheduled: false,
      }),
      "counter",
    ) {
      self.counter_coordinator = Some(coordinator);
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    if let Some(handle) = self.schedule.take() {
      let _cancelled = handle.cancel();
    };
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Start>().is_some() && self.progress_listener.is_none() {
      self.progress_listener = Some(ctx.sender());
      if let Ok(handle) = ctx.scheduler().schedule_with_fixed_delay_message(
        Duration::ZERO,
        Duration::from_millis(20),
        ctx.self_ref(),
        Message::new(Do),
        ctx.self_ref(),
        ctx.default_task_executor(),
      ) {
        self.schedule = Some(handle);
      }
    } else if message.downcast_ref::<Do>().is_some() {
      if self.telemetry.completed.load(Ordering::Acquire) {
        if let Some(handle) = self.schedule.take() {
          let _cancelled = handle.cancel();
        }
        return Ok(());
      }
      if let Some(coordinator) = &self.counter_coordinator {
        coordinator.tell(Increment(1), ctx.self_ref());
        coordinator.tell(Increment(1), ctx.self_ref());
        coordinator.tell(Increment(1), ctx.self_ref());
        coordinator.ask_with_timeout(GetCurrentCount, Timeout::new(Duration::from_secs(5))).pipe_to(ctx.self_ref());
      }
    } else if let Some(current) = message.downcast_ref::<CurrentCount>() {
      if let Some(listener) = &self.progress_listener {
        let percent = 100.0 * (current.count as f64) / (TOTAL_COUNT as f64);
        listener.tell(Progress { count: current.count, percent }, ctx.self_ref());
      }
    };
    Ok(())
  }
}

enum BacklogRequest {
  Increment(i64),
  GetCurrentCount,
}

struct CounterCoordinator {
  db: Arc<DummyDb>,
  telemetry: Arc<SampleTelemetry>,
  key: String,
  storage: Option<ActorRef>,
  counter: Option<ActorRef>,
  backlog: Vec<(ActorRef, BacklogRequest)>,
  reconnect_scheduled: bool,
}

impl CounterCoordinator {
  fn init_storage(&mut self, ctx: &mut ActorContext<'_>) {
    let db = Arc::clone(&self.db);
    let telemetry = Arc::clone(&self.telemetry);
    if let Ok(storage) =
      ctx.actor_of(Props::new(move || Storage { db: Arc::clone(&db), telemetry: Arc::clone(&telemetry) }), "storage")
    {
      ctx.watch(&storage).expect("a new storage is watched once");
      if let Some(counter) = &self.counter {
        counter.tell(UseStorage(Some(storage.clone())), ctx.self_ref());
      }
      storage.tell(Get(self.key.clone()), ctx.self_ref());
      self.storage = Some(storage);
    }
  }

  fn forward_or_backlog(&mut self, ctx: &mut ActorContext<'_>, request: BacklogRequest, message: Message) {
    if let Some(counter) = &self.counter {
      counter.forward(message, ctx);
    } else {
      if self.backlog.len() >= MAX_BACKLOG {
        panic_any(ServiceUnavailable);
      }
      self.backlog.push((ctx.sender(), request));
    }
  }
}

impl Actor for CounterCoordinator {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(3), RestartWindow::Within(Duration::from_secs(5)))
      .with_decider(
        |_child, cause| {
          if cause.is::<StorageException>() {
            Directive::Restart
          } else {
            Directive::Escalate
          }
        },
      )
  }

  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.init_storage(ctx);
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(entry) = message.downcast_ref::<Entry>() {
      if entry.key == self.key && self.counter.is_none() {
        let key = self.key.clone();
        let initial_value = entry.value;
        if let Ok(counter) = ctx.actor_of(
          Props::new(move || Counter { key: key.clone(), count: initial_value, storage: None }),
          "counter-state",
        ) {
          counter.tell(UseStorage(self.storage.clone()), ctx.self_ref());
          for (reply_to, buffered) in self.backlog.drain(..) {
            match buffered {
              | BacklogRequest::Increment(n) => counter.tell(Increment(n), reply_to),
              | BacklogRequest::GetCurrentCount => counter.tell(GetCurrentCount, reply_to),
            }
          }
          self.counter = Some(counter);
        }
      }
    } else if let Some(Increment(n)) = message.downcast_ref::<Increment>().copied() {
      self.forward_or_backlog(ctx, BacklogRequest::Increment(n), message);
    } else if message.downcast_ref::<GetCurrentCount>().is_some() {
      self.forward_or_backlog(ctx, BacklogRequest::GetCurrentCount, message);
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.storage.as_ref().is_some_and(|s| s == terminated.target()) {
        self.storage = None;
        self.telemetry.storage_terminated.store(true, Ordering::Release);
        if let Some(counter) = &self.counter {
          counter.tell(UseStorage(None), ctx.self_ref());
        }
        if !self.reconnect_scheduled {
          self.reconnect_scheduled = true;
          let _handle = ctx.scheduler().schedule_once_message(
            Duration::from_millis(80),
            ctx.self_ref(),
            Message::new(Reconnect),
            ctx.self_ref(),
            ctx.default_task_executor(),
          );
        }
      }
    } else if message.downcast_ref::<Reconnect>().is_some() {
      self.reconnect_scheduled = false;
      self.init_storage(ctx);
      self.telemetry.storage_reconnected.store(true, Ordering::Release);
    };
    Ok(())
  }
}

struct Counter {
  key: String,
  count: i64,
  storage: Option<ActorRef>,
}

impl Counter {
  fn store_count(&self, ctx: &ActorContext<'_>) {
    if let Some(storage) = &self.storage {
      storage.tell(Store(Entry { key: self.key.clone(), value: self.count }), ctx.self_ref());
    }
  }
}

impl Actor for Counter {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(UseStorage(storage)) = message.downcast_ref::<UseStorage>() {
      self.storage = storage.clone();
      self.store_count(ctx);
    } else if let Some(Increment(n)) = message.downcast_ref::<Increment>() {
      self.count += *n;
      self.store_count(ctx);
    } else if message.downcast_ref::<GetCurrentCount>().is_some() {
      ctx.sender().tell(CurrentCount { _key: self.key.clone(), count: self.count }, ctx.self_ref());
    };
    Ok(())
  }
}

struct Storage {
  db: Arc<DummyDb>,
  telemetry: Arc<SampleTelemetry>,
}

impl Actor for Storage {
  fn pre_restart(
    &mut self,
    _ctx: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.telemetry.storage_restarts.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Store(entry)) = message.downcast_ref::<Store>() {
      self.db.save(entry.key.clone(), entry.value);
    } else if let Some(Get(key)) = message.downcast_ref::<Get>() {
      let value = self.db.load(key).unwrap_or(0);
      ctx.sender().tell(Entry { key: key.clone(), value }, ctx.self_ref());
    };
    Ok(())
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let db = DummyDb::new();
  let telemetry = SampleTelemetry::new();
  let clock = Arc::new(ManualClock::new());
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK_STEP).with_ticks_per_wheel(64))
    .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("fault-tolerance-sample", Arc::new(ChannelBoundary::new()), setup);

  let worker_db = Arc::clone(&db);
  let worker_telemetry = Arc::clone(&telemetry);
  let worker = system.actor_of(Props::new(move || Worker {
    db: Arc::clone(&worker_db),
    telemetry: Arc::clone(&worker_telemetry),
    progress_listener: None,
    counter_coordinator: None,
    schedule: None,
  }));

  let listener_telemetry = Arc::clone(&telemetry);
  let listener = system.actor_of(Props::new(move || Listener { telemetry: Arc::clone(&listener_telemetry) }));

  worker.tell(Start, listener);

  // The clock moves only after every message is handled, so the next `Do` never runs before the
  // listener has seen the progress of the last one.
  for _ in 0..MAX_STEPS {
    system.run_until_idle();
    let done = telemetry.completed.load(Ordering::Acquire)
      && telemetry.storage_reconnected.load(Ordering::Acquire)
      && db.load("counter") == Some(TOTAL_COUNT);
    if done {
      break;
    }
    clock.advance(TICK_STEP);
  }

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(Duration::from_secs(5));

  writeln!(out, "[fault_handling_sample]")?;
  if let Ok(lines) = telemetry.progress_lines.lock() {
    for line in lines.iter() {
      writeln!(out, "  {line}")?;
    }
  }
  writeln!(out, "  storage_restarts={}", telemetry.storage_restarts.load(Ordering::Acquire))?;
  writeln!(out, "  storage_terminated={}", telemetry.storage_terminated.load(Ordering::Acquire))?;
  writeln!(out, "  storage_reconnected={}", telemetry.storage_reconnected.load(Ordering::Acquire))?;
  writeln!(out, "  persisted_count={}", db.load("counter").unwrap_or(-1))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
