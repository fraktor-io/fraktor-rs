// SPDX-License-Identifier: Apache-2.0

//! Walking-skeleton integration tests for `fraktor-actor-adaptor-embassy`:
//! Ping-Pong round-trip, execution host hooks, bounded boundary backpressure,
//! concurrent wake signals, disjoint timer tokens, and profile mailbox bounds.

use std::{
  collections::BTreeMap,
  env,
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex, MutexGuard,
  },
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use fraktor_actor_adaptor_embassy::{
  EmbassyBoundary, EmbassyDriver, EmbassyExecutionHost, EmbassyHost, EmbassyProfile, EmbassyWakeSignal,
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, DriveControl},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_port::{
  define_execution_host, AsyncWakeSignal, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload,
};

static TEST_RNG_SEQ: AtomicU64 = AtomicU64::new(0x1000);
static HOOK_LOCK: Mutex<()> = Mutex::new(());

fn next_test_rng() -> u64 {
  TEST_RNG_SEQ.fetch_add(1, Ordering::AcqRel)
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

struct HookGuard {
  _lock: MutexGuard<'static, ()>,
}

impl HookGuard {
  fn acquire() -> Self {
    let lock = HOOK_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    EmbassyExecutionHost::set_random_provider(Some(next_test_rng));
    EmbassyExecutionHost::set_monotonic_clock(None);
    EmbassyExecutionHost::set_context_id_provider(None);
    Self { _lock: lock }
  }
}

impl Drop for HookGuard {
  fn drop(&mut self) {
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

impl DeadlineTimer for TestEmbassyExecutionHost {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    Box::new(|| {})
  }
}

define_execution_host!(TestEmbassyExecutionHost, deadlines);

#[derive(Default)]
struct FakeEmbassyHost {
  now_ms: AtomicU64,
  pump_requested: AtomicBool,
  timers: Mutex<BTreeMap<u32, Duration>>,
}

impl FakeEmbassyHost {
  fn take_pump_request(&self) -> bool {
    self.pump_requested.swap(false, Ordering::AcqRel)
  }

  fn advance_to_next_timer(&self) -> Vec<u32> {
    let mut timers = self.timers.lock().expect("lock fake timers");
    let Some(&next_deadline) = timers.values().min() else {
      return Vec::new();
    };
    let next_ms = u64::try_from(next_deadline.as_millis()).expect("deadline fits in u64 ms");
    self.now_ms.store(next_ms, Ordering::Release);
    let due: Vec<u32> =
      timers.iter().filter_map(|(&token, &deadline)| (deadline <= next_deadline).then_some(token)).collect();
    for token in &due {
      timers.remove(token);
    }
    due
  }

  fn armed_tokens(&self) -> Vec<u32> {
    self.timers.lock().expect("lock fake timers").keys().copied().collect()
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

struct CountingWaker {
  wakes: AtomicUsize,
}

impl CountingWaker {
  fn new() -> Arc<Self> {
    Arc::new(Self { wakes: AtomicUsize::new(0) })
  }

  fn count(&self) -> usize {
    self.wakes.load(Ordering::Acquire)
  }
}

impl Wake for CountingWaker {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::AcqRel);
  }
}

struct Ping(u32);
struct Pong(u32);

struct PongActor;

impl Actor for PongActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Ping(seq)) = message.downcast_ref::<Ping>() {
      context.sender().tell(Pong(*seq), context.self_ref());
    }
    Ok(())
  }
}

struct PingActor {
  peer: ActorRef,
  received_pongs: Arc<Mutex<Vec<u32>>>,
  target_rounds: u32,
  control: Arc<DriveControl<EmbassyWakeSignal>>,
}

impl Actor for PingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Ping(seq)) = message.downcast_ref::<Ping>() {
      self.peer.tell(Ping(*seq), context.self_ref());
    } else if let Some(Pong(seq)) = message.downcast_ref::<Pong>() {
      let mut received = self.received_pongs.lock().expect("lock received pongs");
      received.push(*seq);
      if *seq >= self.target_rounds {
        self.control.request_shutdown();
      } else {
        self.peer.tell(Ping(*seq + 1), context.self_ref());
      }
    }
    Ok(())
  }
}

struct CollectorActor {
  received: Arc<Mutex<Vec<u32>>>,
  stop_after: usize,
  control: Arc<DriveControl<EmbassyWakeSignal>>,
}

impl Actor for CollectorActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(value) = message.downcast_ref::<u32>() {
      let mut received = self.received.lock().expect("lock received");
      received.push(*value);
      if received.len() >= self.stop_after {
        self.control.request_shutdown();
      }
    }
    Ok(())
  }
}

fn drive_until_terminated(
  host: &Arc<FakeEmbassyHost>,
  signal: &Arc<EmbassyWakeSignal>,
  driver: &mut EmbassyDriver,
) -> usize {
  let mut pumps = 0;
  for _ in 0..10_000 {
    if host.take_pump_request() {
      pumps += 1;
      if let Poll::Ready(outcome) = driver.pump() {
        assert!(outcome.is_ok(), "embassy actor system failed: {outcome:?}");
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
fn embassy_walking_skeleton_completes_ping_pong_round_trip() {
  let _guard = HookGuard::acquire();
  let profile = EmbassyProfile::rp2040();
  assert_eq!(profile.mailbox_capacity(), 16);
  assert_eq!(profile.ticks_per_wheel(), 64);

  let host = Arc::new(FakeEmbassyHost::default());
  let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
  let boundary = Arc::new(EmbassyBoundary::from_profile(host.clone(), Arc::clone(&signal), profile));
  assert_eq!(boundary.capacity(), 16);
  assert_eq!(boundary.reentry_context_id(), None);

  let mut system = ActorSystem::with_setup("embassy-ping-pong", boundary, profile.actor_system_setup());
  let control = Arc::new(DriveControl::new(Arc::clone(&signal)));

  let received_pongs = Arc::new(Mutex::new(Vec::new()));
  let pong = system.actor_of(Props::new(|| PongActor));
  let ping_pongs = Arc::clone(&received_pongs);
  let ping_control = Arc::clone(&control);
  let ping = system.actor_of(Props::new(move || PingActor {
    peer: pong.clone(),
    received_pongs: Arc::clone(&ping_pongs),
    target_rounds: 3,
    control: Arc::clone(&ping_control),
  }));

  ping.tell(Ping(1), system.dead_letters());

  let mut driver = EmbassyDriver::start(system, control, host.clone());
  let pumps = drive_until_terminated(&host, &signal, &mut driver);

  assert!(pumps >= 6, "expected cooperative pumps for 3 ping-pong rounds, got {pumps}");
  assert_eq!(*received_pongs.lock().expect("lock received pongs"), vec![1, 2, 3]);
}

#[test]
fn embassy_profile_bounds_actor_mailboxes_to_profile_capacity() {
  let _guard = HookGuard::acquire();
  let profile = EmbassyProfile::rp2040();
  let host = Arc::new(FakeEmbassyHost::default());
  let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
  let boundary = Arc::new(EmbassyBoundary::from_profile(host.clone(), Arc::clone(&signal), profile));
  let mut system = ActorSystem::with_setup("embassy-bounded", boundary, profile.actor_system_setup());
  let control = Arc::new(DriveControl::new(Arc::clone(&signal)));

  let received = Arc::new(Mutex::new(Vec::new()));
  let actor_received = Arc::clone(&received);
  let actor_control = Arc::clone(&control);
  let collector = system.actor_of(Props::new(move || CollectorActor {
    received: Arc::clone(&actor_received),
    stop_after: profile.mailbox_capacity(),
    control: Arc::clone(&actor_control),
  }));

  let overflow = 5;
  for seq in 0..(profile.mailbox_capacity() + overflow) {
    collector.tell(u32::try_from(seq).expect("seq fits u32"), system.dead_letters());
  }

  let mut driver = EmbassyDriver::start(system, control, host.clone());
  drive_until_terminated(&host, &signal, &mut driver);

  let delivered = received.lock().expect("lock received");
  assert_eq!(delivered.len(), profile.mailbox_capacity());
  assert_eq!(*delivered, (0..u32::try_from(profile.mailbox_capacity()).expect("cap fits")).collect::<Vec<_>>());
}

struct HookCase {
  rng_fn: fn() -> u64,
  expected_rng: u64,
  clock_fn: fn() -> Duration,
  expected_clock: Duration,
  ctx_fn: fn() -> Option<usize>,
  expected_ctx: Option<usize>,
}

#[test]
fn embassy_execution_host_wires_clock_context_id_and_rng_hooks() {
  let _guard = HookGuard::acquire();
  let cases = [
    HookCase {
      rng_fn: || 0xDEAD_BEEF_CAFE_BABE,
      expected_rng: 0xDEAD_BEEF_CAFE_BABE,
      clock_fn: || Duration::from_millis(42),
      expected_clock: Duration::from_millis(42),
      ctx_fn: || Some(7),
      expected_ctx: Some(7),
    },
    HookCase {
      rng_fn: || 0x0123_4567_89AB_CDEF,
      expected_rng: 0x0123_4567_89AB_CDEF,
      clock_fn: || Duration::from_millis(125),
      expected_clock: Duration::from_millis(125),
      ctx_fn: || Some(2),
      expected_ctx: Some(2),
    },
    HookCase {
      rng_fn: || 0xDEAD_BEEF_CAFE_BABE,
      expected_rng: 0xDEAD_BEEF_CAFE_BABE,
      clock_fn: || Duration::from_millis(42),
      expected_clock: Duration::from_millis(42),
      ctx_fn: || None,
      expected_ctx: None,
    },
  ];

  for case in cases {
    EmbassyExecutionHost::set_random_provider(Some(case.rng_fn));
    EmbassyExecutionHost::set_monotonic_clock(Some(case.clock_fn));
    EmbassyExecutionHost::set_context_id_provider(Some(case.ctx_fn));

    assert_eq!(EmbassyExecutionHost.random_u64(), case.expected_rng);
    assert_eq!(EmbassyExecutionHost::monotonic_now(), Some(case.expected_clock));
    assert_eq!(EmbassyExecutionHost.wait_time(), Some(case.expected_clock));
    assert_eq!(EmbassyExecutionHost.context_id(), case.expected_ctx);
  }

  EmbassyExecutionHost::set_context_id_provider(None);
  EmbassyExecutionHost::set_monotonic_clock(None);

  assert_eq!(EmbassyExecutionHost.context_id(), Some(1));
  assert_eq!(EmbassyExecutionHost::monotonic_now(), None);
  assert_eq!(EmbassyExecutionHost.wait_time(), None);
}

#[test]
#[should_panic(expected = "EmbassyExecutionHost has no randomness provider installed")]
fn embassy_execution_host_panics_without_random_provider() {
  let _guard = HookGuard::acquire();
  EmbassyExecutionHost::set_random_provider(None);
  let _ = EmbassyExecutionHost.random_u64();
}

#[test]
fn embassy_boundary_enforces_capacity_and_reports_overflow() {
  let _guard = HookGuard::acquire();
  let default_host = Arc::new(FakeEmbassyHost::default());
  let default_signal = Arc::new(EmbassyWakeSignal::new(default_host.clone()));
  let default_boundary = Arc::new(EmbassyBoundary::new(default_host, default_signal));
  assert_eq!(default_boundary.capacity(), 64);
  assert_eq!(default_boundary.dropped_envelopes(), 0);

  for (requested, expected_cap) in [(0_usize, 1_usize), (1, 1), (2, 2), (4, 4)] {
    let host = Arc::new(FakeEmbassyHost::default());
    let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
    let boundary = Arc::new(EmbassyBoundary::with_capacity(host, signal, requested));
    let system = ActorSystem::new("embassy-boundary-cap", boundary.clone());
    let dead = system.dead_letters();

    assert_eq!(boundary.capacity(), expected_cap);
    assert_eq!(boundary.dropped_envelopes(), 0);
    while boundary.poll().is_some() {}

    let selection = system.actor_selection(&system.guardian().path());
    let mut harvested = Vec::with_capacity(expected_cap + 1);
    for seq in 0..=expected_cap {
      selection.tell(u32::try_from(seq).expect("seq fits u32"), dead.clone());
      harvested.push(boundary.poll().expect("envelope posted to boundary"));
    }

    for env in harvested.drain(..expected_cap) {
      assert!(boundary.try_post(env).is_ok());
    }
    let overflow_env = boundary
      .try_post(harvested.pop().expect("overflow envelope"))
      .expect_err("excess envelope must trigger backpressure");
    assert_eq!(boundary.dropped_envelopes(), 0, "try_post returns Err without counting a silent drop");

    boundary.post(overflow_env);
    assert_eq!(boundary.dropped_envelopes(), 1, "post must drop excess envelopes and count overflow");

    let popped = boundary.poll().expect("queued envelope should be polled");
    assert!(boundary.try_post(popped).is_ok(), "polling frees capacity for subsequent posts");
  }
}

#[test]
fn embassy_wake_signal_isolates_concurrent_waiters_and_shared_host_tokens() {
  let host = Arc::new(FakeEmbassyHost::default());
  let signal_a = Arc::new(EmbassyWakeSignal::new(host.clone()));
  let signal_b = Arc::new(EmbassyWakeSignal::new(host.clone()));

  let waker_a1 = CountingWaker::new();
  let waker_a2 = CountingWaker::new();
  let waker_b = CountingWaker::new();

  let mut fut_a1 = Box::pin(signal_a.wait_async(Some(dilated(Duration::from_millis(10)))));
  let mut fut_a2 = Box::pin(signal_a.wait_async(Some(dilated(Duration::from_millis(20)))));
  let mut fut_b = Box::pin(signal_b.wait_async(Some(dilated(Duration::from_millis(30)))));

  let raw_a1 = Waker::from(Arc::clone(&waker_a1));
  let raw_a2 = Waker::from(Arc::clone(&waker_a2));
  let raw_b = Waker::from(Arc::clone(&waker_b));

  assert!(matches!(Pin::as_mut(&mut fut_a1).poll(&mut Context::from_waker(&raw_a1)), Poll::Pending));
  assert!(matches!(Pin::as_mut(&mut fut_a2).poll(&mut Context::from_waker(&raw_a2)), Poll::Pending));
  assert!(matches!(Pin::as_mut(&mut fut_b).poll(&mut Context::from_waker(&raw_b)), Poll::Pending));

  // All three waits armed distinct tokens on the shared host without collision.
  assert_eq!(host.armed_count(), 3);
  let tokens_before_drop = host.armed_tokens();

  // Dropping fut_a2 cancels only its own timer and leaves fut_a1's waker/timer intact.
  drop(fut_a2);
  assert_eq!(host.armed_count(), 2);

  // Advance to fut_a1's timer (10 ms) and fire it: only waker_a1 wakes.
  let due_a1 = host.advance_to_next_timer();
  assert_eq!(due_a1.len(), 1);
  assert!(tokens_before_drop.contains(&due_a1[0]));
  assert!(signal_a.on_timer(due_a1[0]));
  assert_eq!(waker_a1.count(), 1);
  assert_eq!(waker_a2.count(), 0);
  assert_eq!(waker_b.count(), 0);
  assert!(matches!(Pin::as_mut(&mut fut_a1).poll(&mut Context::from_waker(&raw_a1)), Poll::Ready(())));

  // Advance to fut_b's timer (30 ms) on the second signal sharing the same host.
  let due_b = host.advance_to_next_timer();
  assert_eq!(due_b.len(), 1);
  assert!(!signal_a.on_timer(due_b[0]), "signal_a must not match signal_b's token");
  assert!(signal_b.on_timer(due_b[0]));
  assert_eq!(waker_b.count(), 1);
  assert!(matches!(Pin::as_mut(&mut fut_b).poll(&mut Context::from_waker(&raw_b)), Poll::Ready(())));
  assert_eq!(host.armed_count(), 0);
}
