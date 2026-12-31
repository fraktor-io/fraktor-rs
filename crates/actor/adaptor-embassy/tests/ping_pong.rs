// SPDX-License-Identifier: Apache-2.0

//! Walking-skeleton integration tests for `fraktor-actor-adaptor-embassy`:
//! Ping-Pong round-trip, execution host hooks, bounded boundary backpressure,
//! concurrent wake signals, disjoint timer tokens, and profile mailbox bounds.

use std::{
  collections::BTreeMap,
  env,
  future::Future,
  pin::Pin,
  ptr,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex, MutexGuard,
  },
  task::{Context, Poll, Wake, Waker},
  thread,
  time::Duration,
};

use fraktor_actor_adaptor_embassy::{
  EmbassyBoundary, EmbassyExecutionHost, EmbassyHost, EmbassyProfile, EmbassyPump, EmbassyRuntimeSetup,
  EmbassyWakeSignal,
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, system_driver::DriveEnd, Actor,
    ActorContext, Props,
  },
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_port::{define_execution_host, AsyncWakeSignal, ExecutionHost, PanicPayload, UniqueContextId};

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
    // SAFETY: a cleared provider makes no proof, and the lock keeps the other tests away.
    unsafe { EmbassyExecutionHost::set_unique_context_id_provider(None) };
    Self { _lock: lock }
  }
}

impl Drop for HookGuard {
  fn drop(&mut self) {
    EmbassyExecutionHost::set_random_provider(Some(next_test_rng));
    EmbassyExecutionHost::set_monotonic_clock(None);
    EmbassyExecutionHost::set_context_id_provider(None);
    // SAFETY: a cleared provider makes no proof, and the lock keeps the other tests away.
    unsafe { EmbassyExecutionHost::set_unique_context_id_provider(None) };
  }
}

struct TestEmbassyExecutionHost;

impl ExecutionHost for TestEmbassyExecutionHost {
  fn caller_may_block(&self) -> Option<bool> {
    EmbassyExecutionHost.caller_may_block()
  }

  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    EmbassyExecutionHost.catch(body)
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    EmbassyExecutionHost.resume(payload)
  }

  fn context_id(&self) -> Option<usize> {
    EmbassyExecutionHost.context_id()
  }

  fn unique_context_id(&self) -> Option<UniqueContextId> {
    EmbassyExecutionHost.unique_context_id()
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
}

impl Actor for PingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Ping(seq)) = message.downcast_ref::<Ping>() {
      self.peer.tell(Ping(*seq), context.self_ref());
    } else if let Some(Pong(seq)) = message.downcast_ref::<Pong>() {
      let mut received = self.received_pongs.lock().expect("lock received pongs");
      received.push(*seq);
      if *seq >= self.target_rounds {
        drop(context.system().terminate());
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
}

impl Actor for CollectorActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(value) = message.downcast_ref::<u32>() {
      let mut received = self.received.lock().expect("lock received");
      received.push(*value);
      if received.len() >= self.stop_after {
        drop(context.system().terminate());
      }
    }
    Ok(())
  }
}

fn drive_until_terminated(host: &Arc<FakeEmbassyHost>, pump: &mut EmbassyPump) -> usize {
  let mut pumps = 0;
  for _ in 0..10_000 {
    if host.take_pump_request() {
      pumps += 1;
      if let Poll::Ready(end) = pump.pump() {
        assert!(matches!(end, DriveEnd::Terminated(_)), "expected normal termination, got {end:?}");
        assert_eq!(host.armed_count(), 0, "no host timers should outlive termination");
        assert!(!host.take_pump_request(), "a pump request outlived the terminated system");
        return pumps;
      }
      continue;
    }
    let due = host.advance_to_next_timer();
    assert!(!due.is_empty(), "pump stalled without pump request or pending timer");
    for token in due {
      assert!(pump.on_timer(token), "timer token {token} had no pending wait");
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
  let boundary = EmbassyBoundary::new(host.clone(), Arc::new(EmbassyWakeSignal::new(host.clone())));
  assert_eq!(boundary.reentry_context_id(), None);

  let mut system =
    ActorSystem::create_with_setup("embassy-ping-pong", EmbassyRuntimeSetup::new(host.clone()).with_profile(profile))
      .expect("embassy system starts");

  let received_pongs = Arc::new(Mutex::new(Vec::new()));
  let pong = system.actor_of(Props::new(|| PongActor));
  let ping_pongs = Arc::clone(&received_pongs);
  let ping = system.actor_of(Props::new(move || PingActor {
    peer: pong.clone(),
    received_pongs: Arc::clone(&ping_pongs),
    target_rounds: 3,
  }));

  ping.tell(Ping(1), system.dead_letters());

  let mut pump = EmbassyPump::attach(&system).expect("attach embassy pump");
  let pumps = drive_until_terminated(&host, &mut pump);

  assert!(pumps >= 6, "expected cooperative pumps for 3 ping-pong rounds, got {pumps}");
  assert_eq!(*received_pongs.lock().expect("lock received pongs"), vec![1, 2, 3]);
}

#[test]
fn embassy_profile_bounds_actor_mailboxes_to_profile_capacity() {
  let _guard = HookGuard::acquire();
  let profile = EmbassyProfile::rp2040();
  let host = Arc::new(FakeEmbassyHost::default());
  let mut system =
    ActorSystem::create_with_setup("embassy-bounded", EmbassyRuntimeSetup::new(host.clone()).with_profile(profile))
      .expect("embassy system starts");

  let received = Arc::new(Mutex::new(Vec::new()));
  let actor_received = Arc::clone(&received);
  let collector = system.actor_of(Props::new(move || CollectorActor {
    received: Arc::clone(&actor_received),
    stop_after: profile.mailbox_capacity(),
  }));

  let overflow = 5;
  for seq in 0..(profile.mailbox_capacity() + overflow) {
    collector.tell(u32::try_from(seq).expect("seq fits u32"), system.dead_letters());
  }

  let mut pump = EmbassyPump::attach(&system).expect("attach embassy pump");
  drive_until_terminated(&host, &mut pump);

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

/// The proof of the thread that asks: the address of a variable of its own.
fn prove_this_thread() -> UniqueContextId {
  thread_local!(static OWN: u8 = const { 0 });
  let own = OWN.with(|own| ptr::from_ref(own).addr());
  // SAFETY: no other living thread has a variable at this address, and nobody else makes a proof in this binary.
  unsafe { UniqueContextId::new(own) }
}

/// A name is no proof, so the host has none until a board vouches for its contexts (#3925).
#[test]
fn embassy_execution_host_proves_a_context_only_with_a_provider_of_the_board() {
  type Name = fn() -> Option<usize>;
  type Proof = fn() -> Option<UniqueContextId>;
  let _guard = HookGuard::acquire();
  let names: [Option<Name>; 3] = [None, Some(|| Some(7)), Some(|| None)];
  // Each provider is followed by a cleared one, so that nothing of it stays.
  let proofs: [Option<Proof>; 5] = [None, Some(|| Some(prove_this_thread())), None, Some(|| None), None];
  let number = || EmbassyExecutionHost.unique_context_id().map(|proof| proof.number());

  for (name, proof) in names.into_iter().flat_map(|name| proofs.map(|proof| (name, proof))) {
    EmbassyExecutionHost::set_context_id_provider(name);
    // SAFETY: `prove_this_thread` gives every living thread a number of its own, and the others make no proof.
    unsafe { EmbassyExecutionHost::set_unique_context_id_provider(proof) };

    let expected = proof.and_then(|proof| proof());
    assert_eq!(EmbassyExecutionHost.unique_context_id(), expected, "only the provider of the board proves a context");
    assert_eq!(EmbassyExecutionHost.context_id(), name.map_or(Some(1), |name| name()), "a proof changes no name");
    let there = thread::scope(|scope| scope.spawn(number).join().expect("the other thread"));
    assert_eq!(there.is_some(), expected.is_some(), "the provider answers on every thread");
    assert!(there.is_none() || there != number(), "two living threads have the same proof");
  }
}

#[test]
#[should_panic(expected = "EmbassyExecutionHost has no randomness provider installed")]
fn embassy_execution_host_panics_without_random_provider() {
  let _guard = HookGuard::acquire();
  EmbassyExecutionHost::set_random_provider(None);
  let _ = EmbassyExecutionHost.random_u64();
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
