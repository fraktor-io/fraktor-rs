// SPDX-License-Identifier: Apache-2.0

//! Comprehensive runtime integration tests for `fraktor-actor-adaptor-embassy`:
//! `EmbassyClock`, optional `embassy-time` bindings, `EmbassyTaskSpawner`,
//! cooperative single-turn yielding, `EmbassyProfile::rp2350` reduced
//! `LightArrayRevolverScheduler` wheel timers, ISR-to-task handoff without
//! `spin::Mutex`, boundary close semantics, and `Result`/`ActorError`
//! supervision recovery under `panic = "abort"`.

use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
  error::Error as StdError,
  fmt,
  future::Future,
  panic::{catch_unwind, AssertUnwindSafe},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex, MutexGuard,
  },
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use critical_section::Mutex as CsMutex;
#[cfg(feature = "embassy-time")]
use embassy_time::{Duration as EmbassyDuration, MockDriver};
#[cfg(feature = "embassy-time")]
use fraktor_actor_adaptor_embassy::EmbassyTimeClock;
use fraktor_actor_adaptor_embassy::{
  EmbassyBoundary, EmbassyClock, EmbassyDriver, EmbassyExecutionHost, EmbassyHost, EmbassyProfile, EmbassyTaskJoin,
  EmbassyTaskSpawner, EmbassyWakeSignal,
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, DriveControl},
    dispatch_settings::PushTimeout,
    scheduler::{Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, ClockSetup, SchedulerSetup},
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_port::timed_wait::CannotBlock;
use fraktor_actor_port::{define_execution_host, Clock, ExecutionHost, PanicPayload, TaskSpawner, WakeSignal};

static TEST_RNG_SEQ: AtomicU64 = AtomicU64::new(0x5000);
static HOOK_LOCK: Mutex<()> = Mutex::new(());
static CURRENT_CONTEXT_ID: AtomicUsize = AtomicUsize::new(1);

fn next_test_rng() -> u64 {
  TEST_RNG_SEQ.fetch_add(1, Ordering::AcqRel)
}

fn dynamic_context_id() -> Option<usize> {
  match CURRENT_CONTEXT_ID.load(Ordering::Acquire) {
    | 0 => None,
    | id => Some(id),
  }
}

struct HookGuard {
  _lock: MutexGuard<'static, ()>,
}

impl HookGuard {
  fn acquire() -> Self {
    let lock = HOOK_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    CURRENT_CONTEXT_ID.store(1, Ordering::Release);
    EmbassyExecutionHost::set_random_provider(Some(next_test_rng));
    EmbassyExecutionHost::set_monotonic_clock(None);
    EmbassyExecutionHost::set_context_id_provider(None);
    Self { _lock: lock }
  }
}

impl Drop for HookGuard {
  fn drop(&mut self) {
    CURRENT_CONTEXT_ID.store(1, Ordering::Release);
    EmbassyExecutionHost::set_random_provider(Some(next_test_rng));
    EmbassyExecutionHost::set_monotonic_clock(None);
    EmbassyExecutionHost::set_context_id_provider(None);
  }
}

struct TestEmbassyExecutionHost;

impl ExecutionHost for TestEmbassyExecutionHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    EmbassyExecutionHost.catch(body)
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    EmbassyExecutionHost.resume(payload)
  }

  fn context_id(&self) -> Option<usize> {
    EmbassyExecutionHost.context_id()
  }

  fn wait_time(&self) -> Option<Duration> {
    EmbassyExecutionHost.wait_time()
  }

  fn random_u64(&self) -> u64 {
    EmbassyExecutionHost.random_u64()
  }
}

define_execution_host!(TestEmbassyExecutionHost);

#[derive(Default)]
struct FakeEmbassyHost {
  now_ms: AtomicU64,
  pump_requested: AtomicBool,
  timers: Mutex<BTreeMap<u32, Duration>>,
}

impl FakeEmbassyHost {
  fn advance_ms(&self, delta_ms: u64) {
    self.now_ms.fetch_add(delta_ms, Ordering::AcqRel);
  }

  fn take_pump_request(&self) -> bool {
    self.pump_requested.swap(false, Ordering::AcqRel)
  }

  fn advance_to_next_timer(&self) -> Vec<u32> {
    let mut timers = self.timers.lock().expect("lock fake timers");
    let Some(&next_deadline) = timers.values().min() else {
      return Vec::new();
    };
    let next_ms = u64::try_from(next_deadline.as_millis()).expect("deadline fits u64 ms");
    self.now_ms.store(next_ms, Ordering::Release);
    let due: Vec<u32> =
      timers.iter().filter_map(|(&token, &deadline)| (deadline <= next_deadline).then_some(token)).collect();
    for token in &due {
      timers.remove(token);
    }
    due
  }

  fn armed_count(&self) -> usize {
    self.timers.lock().expect("lock fake timers").len()
  }
}

impl EmbassyHost for FakeEmbassyHost {
  fn now(&self) -> Duration {
    Duration::from_millis(self.now_ms.load(Ordering::Acquire))
  }

  fn set_timer(&self, token: u32, after: Duration) {
    let deadline = self.now() + after;
    let previous = self.timers.lock().expect("lock fake timers").insert(token, deadline);
    assert!(previous.is_none(), "timer token {token} collided on shared host");
  }

  fn clear_timer(&self, token: u32) {
    self.timers.lock().expect("lock fake timers").remove(&token);
  }

  fn request_pump(&self) {
    self.pump_requested.store(true, Ordering::Release);
  }
}

#[derive(Default)]
struct CountingWaker(AtomicUsize);

impl CountingWaker {
  fn count(&self) -> usize {
    self.0.load(Ordering::Acquire)
  }
}

impl Wake for CountingWaker {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }
}

fn drive_until_terminated(
  host: &Arc<FakeEmbassyHost>,
  signal: &Arc<EmbassyWakeSignal>,
  driver: &mut EmbassyDriver,
  mut after_pump: impl FnMut(),
) -> usize {
  let mut pumps = 0;
  for _ in 0..10_000 {
    if host.take_pump_request() {
      pumps += 1;
      let polled = driver.pump();
      after_pump();
      if polled.is_ready() {
        assert_eq!(host.armed_count(), 0, "no host timers should outlive termination");
        return pumps;
      }
      continue;
    }
    let due = host.advance_to_next_timer();
    assert!(!due.is_empty(), "driver stalled without pump request or pending timer");
    for token in due {
      assert!(signal.on_timer(token), "timer token {token} had no pending wait");
    }
  }
  panic!("embassy actor system did not terminate within pump budget");
}

#[test]
fn embassy_clock_tracks_host_time_monotonically() {
  let host = Arc::new(FakeEmbassyHost::default());
  let clock = EmbassyClock::new(host.clone());
  let cloned = clock.clone();

  assert_eq!(clock.monotonic(), Duration::ZERO);
  assert_eq!(cloned.monotonic(), Duration::ZERO);

  host.advance_ms(15);
  assert_eq!(clock.monotonic(), Duration::from_millis(15));
  assert_eq!(cloned.monotonic(), Duration::from_millis(15));

  host.advance_ms(35);
  assert_eq!(clock.monotonic(), Duration::from_millis(50));
  assert!(format!("{clock:?}").contains("EmbassyClock"));
}

#[cfg(feature = "embassy-time")]
#[test]
fn embassy_time_clock_and_execution_host_read_embassy_time_instant() {
  let _guard = HookGuard::acquire();
  let driver = MockDriver::get();
  driver.reset();

  EmbassyExecutionHost::install_embassy_time_clock();
  let clock = EmbassyTimeClock::new();

  let mut expected_us = 0_u64;
  for delta_us in [0_u64, 1, 500, 25_000, 1_000_000] {
    driver.advance(EmbassyDuration::from_micros(delta_us));
    expected_us += delta_us;
    let expected = Duration::from_micros(expected_us);
    assert_eq!(clock.monotonic(), expected);
    assert_eq!(EmbassyExecutionHost.wait_time(), Some(expected));
    assert_eq!(EmbassyExecutionHost::monotonic_now(), Some(expected));
  }
}

struct YieldOnceFuture<T> {
  yielded: bool,
  output: Option<T>,
}

impl<T: Unpin> Future for YieldOnceFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if !this.yielded {
      this.yielded = true;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    Poll::Ready(this.output.take().expect("YieldOnceFuture polled after completion"))
  }
}

#[test]
fn embassy_task_spawner_yields_once_for_blocking_and_runs_async_inline() {
  let waker_state = Arc::new(CountingWaker::default());
  let waker = Waker::from(Arc::clone(&waker_state));
  let mut cx = Context::from_waker(&waker);

  struct DropFlag(Arc<AtomicBool>);
  impl Drop for DropFlag {
    fn drop(&mut self) {
      self.0.store(true, Ordering::Release);
    }
  }

  let mut expected_wakes = 0_usize;
  for value in [0_u32, 1, 42, 99, u32::MAX] {
    let mut blocking_join = EmbassyTaskSpawner.spawn_blocking(move || value);
    assert!(matches!(blocking_join, EmbassyTaskJoin::Done { output: Some(v), yielded: false } if v == value));
    assert_eq!(Pin::new(&mut blocking_join).poll(&mut cx), Poll::Pending);
    expected_wakes += 1;
    assert_eq!(waker_state.count(), expected_wakes, "first poll must yield once and wake the executor");
    assert!(matches!(blocking_join, EmbassyTaskJoin::Done { yielded: true, .. }));
    assert_eq!(Pin::new(&mut blocking_join).poll(&mut cx), Poll::Ready(Ok(value)));

    let mut ready_async = EmbassyTaskSpawner.spawn(async move { value.wrapping_add(1) });
    assert!(matches!(ready_async, EmbassyTaskJoin::Task(_)));
    assert_eq!(Pin::new(&mut ready_async).poll(&mut cx), Poll::Ready(Ok(value.wrapping_add(1))));

    let mut staged_async = EmbassyTaskSpawner.spawn(YieldOnceFuture { yielded: false, output: Some(value) });
    assert!(matches!(staged_async, EmbassyTaskJoin::Task(_)));
    assert_eq!(Pin::new(&mut staged_async).poll(&mut cx), Poll::Pending);
    expected_wakes += 1;
    assert_eq!(waker_state.count(), expected_wakes);
    assert_eq!(Pin::new(&mut staged_async).poll(&mut cx), Poll::Ready(Ok(value)));

    let dropped = Arc::new(AtomicBool::new(false));
    let dropper = EmbassyTaskSpawner.detached_dropper::<DropFlag>();
    dropper(DropFlag(Arc::clone(&dropped)));
    assert!(dropped.load(Ordering::Acquire));
  }
}

struct CounterActor {
  handled: Arc<AtomicUsize>,
  target: usize,
  control: Arc<DriveControl<EmbassyWakeSignal>>,
}

impl Actor for CounterActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<u32>().is_some() {
      let seen = self.handled.fetch_add(1, Ordering::AcqRel) + 1;
      if seen >= self.target {
        self.control.request_shutdown();
      }
    }
    Ok(())
  }
}

#[test]
fn a_timed_wait_is_refused_on_the_only_context() {
  let signal = EmbassyWakeSignal::new(Arc::new(FakeEmbassyHost::default()));
  signal.notify();

  assert_eq!(signal.wait_timeout(Duration::MAX), Err(CannotBlock));
  assert!(signal.wait(Duration::ZERO), "the refused wait leaves the signal raised");
  assert!(EmbassyExecutionHost.new_wait_signal().is_none(), "the host offers no signal to block on");
}

#[test]
fn cooperative_driver_yields_between_actor_turns() {
  let _guard = HookGuard::acquire();
  let profile = EmbassyProfile::rp2040();
  let host = Arc::new(FakeEmbassyHost::default());
  let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
  let boundary = Arc::new(EmbassyBoundary::from_profile(host.clone(), Arc::clone(&signal), profile));
  let mut system = ActorSystem::with_setup("embassy-coop-yield", boundary, profile.actor_system_setup());
  let control = Arc::new(DriveControl::new(Arc::clone(&signal)));

  let handled = Arc::new(AtomicUsize::new(0));
  let actor_handled = Arc::clone(&handled);
  let actor_control = Arc::clone(&control);
  let counter = system.actor_of(Props::new(move || CounterActor {
    handled: Arc::clone(&actor_handled),
    target: 5,
    control: Arc::clone(&actor_control),
  }));

  for n in 0..5_u32 {
    counter.tell(n, system.dead_letters());
  }

  let mut snapshots = vec![0];
  let mut driver = EmbassyDriver::start(system, control, host.clone());
  let pumps = drive_until_terminated(&host, &signal, &mut driver, || {
    snapshots.push(handled.load(Ordering::Acquire));
  });

  assert_eq!(handled.load(Ordering::Acquire), 5);
  assert!(
    snapshots.windows(2).all(|pair| pair[1] - pair[0] <= 1),
    "each cooperative pump must process at most one message: {snapshots:?}"
  );
  assert!(pumps > 5, "expected more than 5 pumps for 5 messages, got {pumps}");
}

struct StartTicks;

struct TickMsg {
  number: u32,
  armed_at: Duration,
}

struct TickerActor {
  host: Arc<FakeEmbassyHost>,
  delay: Duration,
  elapsed: Arc<Mutex<Vec<(u32, Duration)>>>,
  control: Arc<DriveControl<EmbassyWakeSignal>>,
}

impl TickerActor {
  fn arm(&self, context: &mut ActorContext<'_>, number: u32) {
    let msg = TickMsg { number, armed_at: self.host.now() };
    context
      .timers()
      .start_single_timer("embassy-tick", Message::new(msg), self.delay)
      .expect("the scheduler takes the timer");
  }
}

impl Actor for TickerActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<StartTicks>().is_some() {
      self.arm(context, 1);
    } else if let Some(tick) = message.downcast_ref::<TickMsg>() {
      self.elapsed.lock().expect("lock elapsed").push((tick.number, self.host.now() - tick.armed_at));
      if tick.number < 3 {
        self.arm(context, tick.number + 1);
      } else {
        self.control.request_shutdown();
      }
    }
    Ok(())
  }
}

#[test]
fn embassy_profile_rp2350_and_reduced_scheduler_wheel_fire_timers() {
  let _guard = HookGuard::acquire();
  assert_eq!(EmbassyProfile::default(), EmbassyProfile::rp2040());
  for (profile, cap, tick_ms, wheel, timeout_secs) in
    [(EmbassyProfile::rp2040(), 16_usize, 10_u64, 64_u32, 2_u64), (EmbassyProfile::rp2350(), 32, 10, 128, 3)]
  {
    assert_eq!(profile.mailbox_capacity(), cap);
    assert_eq!(profile.tick_duration(), Duration::from_millis(tick_ms));
    assert_eq!(profile.ticks_per_wheel(), wheel);
    assert_eq!(profile.shutdown_timeout(), Duration::from_secs(timeout_secs));
    let sched = profile.scheduler_settings();
    assert_eq!(sched.tick_duration(), Duration::from_millis(tick_ms));
    assert_eq!(sched.ticks_per_wheel(), wheel);
    assert_eq!(sched.shutdown_timeout(), Duration::from_secs(timeout_secs));
    let dispatch = profile.dispatch_settings();
    let mailbox = dispatch
      .resolve_mailbox("pekko.actor.mailbox.bounded-queue-based")
      .expect("resolve bounded mailbox")
      .expect("bounded mailbox defined");
    assert_eq!(mailbox.mailbox_capacity.and_then(|limit| limit.bound()), Some(cap));
    assert_eq!(mailbox.stash_capacity.and_then(|limit| limit.bound()), Some(cap));
    assert!(mailbox.push_timeout.is_some_and(PushTimeout::is_immediate));
    let probe_host = Arc::new(FakeEmbassyHost::default());
    let probe_signal = Arc::new(EmbassyWakeSignal::new(probe_host.clone()));
    assert_eq!(EmbassyBoundary::from_profile(probe_host, probe_signal, profile).capacity(), cap);
  }

  let rp2350 = EmbassyProfile::rp2350();
  let host = Arc::new(FakeEmbassyHost::default());
  let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
  let boundary = Arc::new(EmbassyBoundary::from_profile(host.clone(), Arc::clone(&signal), rp2350));
  let mut system = ActorSystem::with_setup(
    "embassy-rp2350-timers",
    boundary,
    rp2350.actor_system_setup().with_setup(ClockSetup::new(Arc::new(EmbassyClock::new(host.clone())))),
  );
  let control = Arc::new(DriveControl::new(Arc::clone(&signal)));

  let delay = Duration::from_millis(30);
  let elapsed = Arc::new(Mutex::new(Vec::new()));
  let actor_host = Arc::clone(&host);
  let actor_elapsed = Arc::clone(&elapsed);
  let actor_control = Arc::clone(&control);
  let ticker = system.actor_of(Props::new(move || TickerActor {
    host: Arc::clone(&actor_host),
    delay,
    elapsed: Arc::clone(&actor_elapsed),
    control: Arc::clone(&actor_control),
  }));

  ticker.tell(StartTicks, system.dead_letters());

  let mut driver = EmbassyDriver::start(system, control, host.clone());
  drive_until_terminated(&host, &signal, &mut driver, || {});

  let recorded = elapsed.lock().expect("lock elapsed");
  assert_eq!(recorded.iter().map(|(n, _)| *n).collect::<Vec<_>>(), vec![1, 2, 3]);
  for (number, waited) in recorded.iter() {
    assert!(*waited >= delay, "tick {number} fired early at {waited:?}");
    assert!(*waited < delay * 2, "tick {number} fired a full delay late at {waited:?}");
  }
}

struct IsrTrigger;
struct IsrPayload(u32);

struct IsrHandoffChannel {
  queue: CsMutex<RefCell<VecDeque<u32>>>,
  signal: Arc<EmbassyWakeSignal>,
}

impl IsrHandoffChannel {
  fn new(signal: Arc<EmbassyWakeSignal>) -> Self {
    Self { queue: CsMutex::new(RefCell::new(VecDeque::new())), signal }
  }

  /// Called from Handler Mode (ISR): synchronizes strictly via
  /// `critical_section` (never `spin::Mutex`) and notifies the wake signal.
  fn push_from_isr(&self, sample: u32) {
    critical_section::with(|cs| {
      self.queue.borrow_ref_mut(cs).push_back(sample);
    });
    self.signal.notify();
  }

  /// Called from Thread Mode in the Embassy executor task loop to hand off
  /// queued samples into the actor system.
  fn pop_in_task(&self) -> Option<u32> {
    critical_section::with(|cs| self.queue.borrow_ref_mut(cs).pop_front())
  }
}

struct IsrReceiverActor {
  isr_channel: Arc<IsrHandoffChannel>,
  received: Arc<Mutex<Vec<u32>>>,
  control: Arc<DriveControl<EmbassyWakeSignal>>,
}

impl Actor for IsrReceiverActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<IsrTrigger>().is_some() {
      // Simulate a hardware interrupt preempting Thread Mode (`Some(1)`) into
      // Handler Mode (`Some(2)`). The ISR never touches `ActorRef::tell` or
      // any `spin::Mutex`; it only enqueues into the `critical_section` handoff
      // channel and notifies `EmbassyWakeSignal`.
      CURRENT_CONTEXT_ID.store(2, Ordering::Release);
      assert_eq!(EmbassyExecutionHost.context_id(), Some(2));
      self.isr_channel.push_from_isr(77);
      CURRENT_CONTEXT_ID.store(1, Ordering::Release);
    } else if let Some(IsrPayload(value)) = message.downcast_ref::<IsrPayload>() {
      self.received.lock().expect("received").push(*value);
      self.control.request_shutdown();
    }
    Ok(())
  }
}

#[test]
fn isr_to_task_handoff_posts_from_preempting_context_without_deadlock() {
  let _guard = HookGuard::acquire();
  EmbassyExecutionHost::set_context_id_provider(Some(dynamic_context_id));

  let profile = EmbassyProfile::rp2040();
  let host = Arc::new(FakeEmbassyHost::default());
  let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
  let boundary = Arc::new(EmbassyBoundary::from_profile(host.clone(), Arc::clone(&signal), profile));
  let isr_channel = Arc::new(IsrHandoffChannel::new(Arc::clone(&signal)));

  // Also verify `EmbassyBoundary::try_post` succeeds directly from Handler Mode
  // (`Some(2)`) using `critical_section` synchronization.
  let probe_host = Arc::new(FakeEmbassyHost::default());
  let probe_signal = Arc::new(EmbassyWakeSignal::new(probe_host.clone()));
  let probe_boundary = Arc::new(EmbassyBoundary::with_capacity(probe_host, probe_signal, 2));
  let probe_system = ActorSystem::new("embassy-isr-probe", probe_boundary.clone());
  while probe_boundary.poll().is_some() {}
  let isr_env = Envelope::new(probe_system.guardian(), Message::new(7_u32), probe_system.dead_letters());
  CURRENT_CONTEXT_ID.store(2, Ordering::Release);
  assert!(probe_boundary.try_post(isr_env).is_ok(), "Handler Mode try_post must succeed via critical_section");
  CURRENT_CONTEXT_ID.store(1, Ordering::Release);
  assert!(probe_boundary.poll().is_some());

  let mut system = ActorSystem::with_setup("embassy-isr-live", boundary.clone(), profile.actor_system_setup());
  let control = Arc::new(DriveControl::new(Arc::clone(&signal)));

  let live_received = Arc::new(Mutex::new(Vec::new()));
  let live_received_ref = Arc::clone(&live_received);
  let live_control = Arc::clone(&control);
  let actor_channel = Arc::clone(&isr_channel);

  let live_actor = system.actor_of(Props::new(move || IsrReceiverActor {
    isr_channel: Arc::clone(&actor_channel),
    received: Arc::clone(&live_received_ref),
    control: Arc::clone(&live_control),
  }));

  let dead = system.dead_letters();
  live_actor.tell(IsrTrigger, dead.clone());

  let mut driver = EmbassyDriver::start(system, control, host.clone());
  drive_until_terminated(&host, &signal, &mut driver, || {
    // Thread Mode Embassy task drains ISR samples and forwards via ActorRef::tell.
    while let Some(sample) = isr_channel.pop_in_task() {
      live_actor.tell(IsrPayload(sample), dead.clone());
    }
  });

  assert_eq!(*live_received.lock().expect("live received"), vec![77]);
  assert_eq!(boundary.dropped_envelopes(), 0);
  assert!(boundary.is_closed(), "shutdown closes the boundary");
}

#[derive(Debug)]
struct RecoverableParseError;

impl fmt::Display for RecoverableParseError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("recoverable parse error")
  }
}

impl StdError for RecoverableParseError {}

#[derive(Debug)]
struct TransientSensorError;

impl fmt::Display for TransientSensorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("transient sensor error")
  }
}

impl StdError for TransientSensorError {}

enum WorkerCmd {
  Increment,
  FailResume,
  FailRestart,
  ReportAndStop,
}

struct SupervisedWorker {
  counter: u32,
  pre_restarts: Arc<AtomicUsize>,
  post_restarts: Arc<AtomicUsize>,
  observed_counts: Arc<Mutex<Vec<u32>>>,
  control: Arc<DriveControl<EmbassyWakeSignal>>,
}

impl Actor for SupervisedWorker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<WorkerCmd>() {
      match cmd {
        | WorkerCmd::Increment => {
          self.counter += 1;
          self.observed_counts.lock().expect("counts").push(self.counter);
        },
        | WorkerCmd::FailResume => {
          return Err(ActorError::from(RecoverableParseError));
        },
        | WorkerCmd::FailRestart => {
          return Err(ActorError::from(TransientSensorError));
        },
        | WorkerCmd::ReportAndStop => {
          self.observed_counts.lock().expect("counts").push(self.counter);
          self.control.request_shutdown();
        },
      }
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.pre_restarts.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.post_restarts.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

struct EmbeddedSupervisor {
  child_props: Props,
  strategy: SupervisorStrategy,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for EmbeddedSupervisor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(self.child_props.clone(), "worker").expect("spawn supervised worker");
    *self.child_slot.lock().expect("child slot") = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

#[test]
fn actor_error_supervision_recovers_under_panic_abort_contract() {
  let _guard = HookGuard::acquire();
  let profile = EmbassyProfile::rp2040();
  let host = Arc::new(FakeEmbassyHost::default());
  let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
  let boundary = Arc::new(EmbassyBoundary::from_profile(host.clone(), Arc::clone(&signal), profile));
  let mut system = ActorSystem::with_setup(
    "embassy-supervision",
    boundary,
    profile.actor_system_setup().with_setup(ClockSetup::new(Arc::new(EmbassyClock::new(host.clone())))),
  );
  let control = Arc::new(DriveControl::new(Arc::clone(&signal)));

  let pre_restarts = Arc::new(AtomicUsize::new(0));
  let post_restarts = Arc::new(AtomicUsize::new(0));
  let observed_counts = Arc::new(Mutex::new(Vec::new()));
  let decisions = Arc::new(Mutex::new(Vec::new()));

  let decisions_cb = Arc::clone(&decisions);
  let strategy = SupervisorStrategy::one_for_one(3).with_decider(move |_child, cause| {
    if cause.is::<RecoverableParseError>() {
      decisions_cb.lock().expect("decisions").push("resume");
      Directive::Resume
    } else if cause.is::<TransientSensorError>() {
      decisions_cb.lock().expect("decisions").push("restart");
      Directive::Restart
    } else {
      decisions_cb.lock().expect("decisions").push("stop");
      Directive::Stop
    }
  });

  let pre_c = Arc::clone(&pre_restarts);
  let post_c = Arc::clone(&post_restarts);
  let counts_c = Arc::clone(&observed_counts);
  let control_c = Arc::clone(&control);
  let child_props = Props::new(move || SupervisedWorker {
    counter: 0,
    pre_restarts: Arc::clone(&pre_c),
    post_restarts: Arc::clone(&post_c),
    observed_counts: Arc::clone(&counts_c),
    control: Arc::clone(&control_c),
  });

  let child_slot = Arc::new(Mutex::new(None));
  let slot_c = Arc::clone(&child_slot);
  let _supervisor = system.actor_of(Props::new(move || EmbeddedSupervisor {
    child_props: child_props.clone(),
    strategy: strategy.clone(),
    child_slot: Arc::clone(&slot_c),
  }));

  let dead = system.dead_letters();
  let mut driver = EmbassyDriver::start(system, control, host.clone());

  // Pump until the supervisor's pre_start has created the supervised child.
  for _ in 0..100 {
    if host.take_pump_request() {
      assert!(matches!(driver.pump(), Poll::Pending));
    }
    if child_slot.lock().expect("child slot").is_some() {
      break;
    }
  }
  let child = child_slot.lock().expect("child slot").clone().expect("child must be spawned");

  // 1) Increment -> counter = 1
  child.tell(WorkerCmd::Increment, dead.clone());
  // 2) Return Err(ActorError::from(RecoverableParseError)) -> Resume preserves counter = 1
  child.tell(WorkerCmd::FailResume, dead.clone());
  // 3) Increment -> counter = 2
  child.tell(WorkerCmd::Increment, dead.clone());
  // 4) Return Err(ActorError::from(TransientSensorError)) -> Restart resets counter = 0
  child.tell(WorkerCmd::FailRestart, dead.clone());
  // 5) ReportAndStop -> observes counter = 0 after fresh restart and shuts down
  child.tell(WorkerCmd::ReportAndStop, dead);

  drive_until_terminated(&host, &signal, &mut driver, || {});

  assert_eq!(*decisions.lock().expect("decisions"), vec!["resume", "restart"]);
  assert_eq!(pre_restarts.load(Ordering::Acquire), 1);
  assert_eq!(post_restarts.load(Ordering::Acquire), 1);
  assert_eq!(*observed_counts.lock().expect("counts"), vec![1, 2, 0]);
}

/// A scheduler of the user that runs nothing and panics when it closes.
struct FailsToClose;

impl Scheduler for FailsToClose {
  fn schedule_once(
    &self,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown("runs nothing".into()))
  }

  fn schedule_with_fixed_delay(
    &self,
    _: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    _: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(interval, task, executor)
  }

  fn close(&self) {
    panic!("the scheduler fails to close");
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

// This host cannot catch, so the panic reaches whoever drives the system. The
// end completes all the same (#2554).
#[test]
fn the_end_completes_when_the_scheduler_of_the_user_panics_in_its_close() {
  let _guard = HookGuard::acquire();
  for with_callback in [false, true] {
    let host = Arc::new(FakeEmbassyHost::default());
    let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
    let boundary = Arc::new(EmbassyBoundary::new(host, signal));
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSetup::new(|_, _, _| Arc::new(FailsToClose)));
    let mut system = ActorSystem::with_setup("embassy-close-panics", boundary, setup);
    if with_callback {
      system.register_on_termination(|| {}).unwrap();
    }
    let end = system.when_terminated();
    let payload = catch_unwind(AssertUnwindSafe(|| {
      drop(system.terminate());
      system.run_until_idle();
    }))
    .expect_err("nothing catches the panic of the close");
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"the scheduler fails to close"));
    assert!(end.is_completed(), "with a callback: {with_callback}");
  }
}
