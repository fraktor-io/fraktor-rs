// SPDX-License-Identifier: Apache-2.0

//! Minimal custom `fraktor-actor-port` implementation driving `fraktor-actor-kernel`.
//!
//! No Pekko counterpart (fraktor extension).
//!
//! Teaches:
//! - Implementing `Clock`, `ExecutionHost`, `TaskSpawner`, `Transport`, `WakeSignal`,
//!   `WakeSignalFactory`, and `DeadlineTimer` without `fraktor-actor-adaptor-std`, each in the
//!   smallest shape this single-threaded, hand-driven loop needs
//! - Where that shape is narrower than the port's contract (`WakeSignal::wait`,
//!   `ExecutionHost::random_u64`, `DeadlineTimer`, and `TaskSpawner`), the implementation's doc
//!   comment says what it leaves out and which adaptor to follow instead
//! - Wiring a custom `ShardBoundary` and virtual `Clock` into `ActorSystem`
//! - Driving actors in a deterministic single-threaded loop
//!
//! Run:
//! `cargo run -p fraktor-examples --example custom_port_minimal`

use std::{
  collections::VecDeque,
  convert::Infallible,
  future::{self, Future, Ready},
  io::{self, Write},
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_port::{
  define_execution_host,
  supervision::{FailureCatcher, RunOutcome},
  Clock, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload, TaskSpawner, Transport, WakeSignal,
  WakeSignalFactory,
};
use fraktor_examples::run_example;

struct VirtualClock {
  elapsed_nanos: AtomicU64,
}

impl VirtualClock {
  const fn new() -> Self {
    Self { elapsed_nanos: AtomicU64::new(0) }
  }

  fn advance(&self, delta: Duration) {
    let delta_nanos = u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX);
    self.elapsed_nanos.fetch_add(delta_nanos, Ordering::AcqRel);
  }
}

impl Clock for VirtualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.elapsed_nanos.load(Ordering::Acquire))
  }
}

struct ManualWakeSignal {
  raised: AtomicBool,
  notify_count: AtomicUsize,
}

impl ManualWakeSignal {
  const fn new() -> Self {
    Self { raised: AtomicBool::new(false), notify_count: AtomicUsize::new(0) }
  }

  fn notify_count(&self) -> usize {
    self.notify_count.load(Ordering::Acquire)
  }
}

impl WakeSignal for ManualWakeSignal {
  fn notify(&self) {
    self.notify_count.fetch_add(1, Ordering::AcqRel);
    self.raised.store(true, Ordering::Release);
  }

  /// Lowers the signal and returns at once, without waiting up to `max`.
  ///
  /// The `WakeSignal` contract asks a wait to sleep until a raise or until `max` has passed. Only
  /// this example's own thread can raise the signal, so a wait could never be woken early; the
  /// loop drives the system with `run_until_idle`, which delivers until nothing is left instead
  /// of sleeping on the signal. A real port must sleep, as `CondvarSignal` in
  /// `crates/actor/adaptor-std/src/condvar/signal.rs` does.
  fn wait(&self, _max: Duration) -> bool {
    self.raised.swap(false, Ordering::AcqRel)
  }
}

struct ManualWakeSignalFactory;

impl WakeSignalFactory for ManualWakeSignalFactory {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(ManualWakeSignal::new())
  }
}

struct QueueState<E> {
  items: VecDeque<E>,
  closed: bool,
}

struct QueueTransport<E> {
  state: Mutex<QueueState<E>>,
  signal: Arc<ManualWakeSignal>,
}

impl<E> QueueTransport<E> {
  fn new(signal: Arc<ManualWakeSignal>) -> Self {
    Self { state: Mutex::new(QueueState { items: VecDeque::new(), closed: false }), signal }
  }

  fn is_closed(&self) -> bool {
    self.state.lock().map_or(true, |guard| guard.closed)
  }
}

impl<E: Send> Transport<E> for QueueTransport<E> {
  fn post(&self, item: E) {
    if let Ok(mut guard) = self.state.lock() {
      if guard.closed {
        return;
      }
      guard.items.push_back(item);
    }
    self.signal.notify();
  }

  fn poll(&self) -> Option<E> {
    self.state.lock().ok()?.items.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<E> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    self.state.lock().is_ok_and(|guard| !guard.items.is_empty())
  }

  fn close(&self) {
    if let Ok(mut guard) = self.state.lock() {
      guard.closed = true;
    }
    self.signal.notify();
  }
}

struct InlineFailureCatcher;

impl FailureCatcher for InlineFailureCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    match catch_unwind(AssertUnwindSafe(body)) {
      | Ok(()) => RunOutcome::Completed,
      | Err(payload) => RunOutcome::Failed {
        message: payload
          .downcast_ref::<&'static str>()
          .map(|text| (*text).to_string())
          .or_else(|| payload.downcast_ref::<String>().cloned()),
        cause_type: "panic",
        payload: Some(payload),
      },
    }
  }
}

struct CustomExecutionHost;

static NEXT_UID: AtomicU64 = AtomicU64::new(0x1533_0001);

impl ExecutionHost for CustomExecutionHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(0)
  }

  /// Counts up from a fixed seed so that every run draws the same uids.
  ///
  /// The contract asks for a number that differs from one process to the next, which a real host
  /// reads from the platform's source of randomness, as
  /// `crates/actor/adaptor-std/src/host.rs` does. This example prints no uid, so the
  /// fixed sequence does not change its output.
  fn random_u64(&self) -> u64 {
    NEXT_UID.fetch_add(1, Ordering::AcqRel)
  }
}

/// Holds each decision until it is cancelled and never fires it.
///
/// This is the smallest shape that lets `define_execution_host!` accept the host, and it is
/// enough here only because this example sends no `ask`, which reserves its deadline when it
/// starts. A real port must run the decision once its delay elapses unless the returned job
/// cancelled it first.
/// See `crates/actor/adaptor-std/src/deadline.rs` for an implementation that does.
impl DeadlineTimer for CustomExecutionHost {
  fn schedule_after(&self, _delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
    let pending = Arc::new(Mutex::new(Some(decide)));
    Box::new(move || {
      // The lock is released before the decision is dropped: the drop may release an ask.
      let cancelled = pending.lock().ok().and_then(|mut guard| guard.take());
      drop(cancelled);
    })
  }
}

define_execution_host!(CustomExecutionHost, deadlines);

struct InlineTaskSpawner;

fn poll_once<F: Future>(future: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  let mut pinned = Box::pin(future);
  match Pin::as_mut(&mut pinned).poll(&mut cx) {
    | Poll::Ready(value) => value,
    | Poll::Pending => panic!("InlineTaskSpawner only polls immediately ready futures"),
  }
}

/// Runs every task on the caller's thread before returning its join handle.
///
/// This is narrower than the `TaskSpawner` contract in three ways: `spawn` polls the task once and
/// panics unless it is ready at once, `spawn_blocking` runs the work on the caller's thread
/// rather than away from the executor's workers, and `detached_dropper` drops the value in place
/// and waits for its destructor. The example only spawns work that is ready at once. A real port
/// hands tasks to an executor, as `crates/actor/adaptor-tokio/src/task_spawner.rs` does.
impl TaskSpawner for InlineTaskSpawner {
  type Error = Infallible;
  type Join<T: Send + 'static> = Ready<Result<T, Self::Error>>;

  fn spawn<T: Send + 'static>(&self, task: impl Future<Output = T> + Send + 'static) -> Self::Join<T> {
    future::ready(Ok(poll_once(task)))
  }

  fn spawn_blocking<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> Self::Join<T> {
    future::ready(Ok(work()))
  }

  fn detached_dropper<T: Send + 'static>(&self) -> impl FnOnce(T) + Send + 'static + use<T> {
    drop
  }
}

struct CustomPortBoundary {
  transport: QueueTransport<Envelope>,
  signal: Arc<ManualWakeSignal>,
}

impl CustomPortBoundary {
  fn new(signal: Arc<ManualWakeSignal>) -> Self {
    Self { transport: QueueTransport::new(Arc::clone(&signal)), signal }
  }
}

impl ShardBoundary for CustomPortBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(InlineFailureCatcher))
  }

  fn reentry_context_id(&self) -> Option<usize> {
    Some(0)
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(Arc::clone(&self.signal) as Arc<dyn WakeSignal>)
  }

  fn close(&self) {
    self.transport.close();
  }

  fn is_closed(&self) -> bool {
    self.transport.is_closed()
  }
}

struct RecorderActor {
  clock: Arc<VirtualClock>,
  lines: Arc<Mutex<Vec<String>>>,
}

impl Actor for RecorderActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(event) = message.downcast_ref::<String>() {
      let elapsed_ms = self.clock.monotonic().as_millis();
      if let Ok(mut guard) = self.lines.lock() {
        guard.push(format!("event={event} t={elapsed_ms}ms"));
      }
    }
    Ok(())
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let clock = Arc::new(VirtualClock::new());
  let wake_signal = Arc::new(ManualWakeSignal::new());
  let factory = ManualWakeSignalFactory;
  let probe_signal = factory.new_signal();
  probe_signal.notify();
  let probe_woke = probe_signal.wait(Duration::ZERO);

  let spawner = InlineTaskSpawner;
  let spawned_label = match poll_once(spawner.spawn_blocking(|| "inline-spawner-ready")) {
    | Ok(label) => label,
  };

  let boundary = Arc::new(CustomPortBoundary::new(Arc::clone(&wake_signal)));
  let lines = Arc::new(Mutex::new(Vec::new()));

  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
  let mut system = ActorSystem::with_setup("custom-port", boundary, setup);

  let actor_clock = Arc::clone(&clock);
  let actor_lines = Arc::clone(&lines);
  let recorder = system
    .actor_of(Props::new(move || RecorderActor { clock: Arc::clone(&actor_clock), lines: Arc::clone(&actor_lines) }));

  recorder.tell("boot".to_string(), system.dead_letters());
  system.run_until_idle();

  clock.advance(Duration::from_millis(50));
  recorder.tell("tick".to_string(), system.dead_letters());
  system.run_until_idle();

  let terminated = system.terminate();
  system.run_until_idle();

  writeln!(out, "spawner={spawned_label} factory_wake={probe_woke}")?;
  if let Ok(guard) = lines.lock() {
    for line in guard.iter() {
      writeln!(out, "{line}")?;
    }
  }
  writeln!(out, "boundary_wakes>0={} terminated={}", wake_signal.notify_count() > 0, terminated.is_completed())?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
