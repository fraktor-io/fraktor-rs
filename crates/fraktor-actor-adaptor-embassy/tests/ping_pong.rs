// SPDX-License-Identifier: Apache-2.0

//! Walking-skeleton integration test booting a real `ActorSystem` through
//! `EmbassyBoundary` and `EmbassyDriver` to complete a Ping-Pong round-trip.

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
  },
  task::Poll,
  time::Duration,
};

use fraktor_actor_adaptor_embassy::{
  EmbassyBoundary, EmbassyDriver, EmbassyExecutionHost, EmbassyHost, EmbassyProfile, EmbassyWakeSignal,
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, DriveControl},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};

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
  rng: AtomicU64,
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
    self.timers.lock().expect("lock fake timers").insert(token, deadline);
  }

  fn clear_timer(&self, token: u32) {
    self.timers.lock().expect("lock fake timers").remove(&token);
  }

  fn request_pump(&self) {
    self.pump_requested.store(true, Ordering::Release);
  }

  fn random_u64(&self) -> u64 {
    self.rng.fetch_add(1, Ordering::AcqRel).wrapping_add(0x1234_5678_9ABC_DEF0)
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
  let profile = EmbassyProfile::rp2040();
  assert_eq!(profile.mailbox_capacity(), 16);
  assert_eq!(profile.ticks_per_wheel(), 64);

  let host = Arc::new(FakeEmbassyHost::default());
  let signal = Arc::new(EmbassyWakeSignal::new(host.clone()));
  let boundary = Arc::new(EmbassyBoundary::new(host.clone(), Arc::clone(&signal)));
  let setup = ActorSystemSetup::empty().with_setup(profile.scheduler_settings());
  let mut system = ActorSystem::with_setup("embassy-ping-pong", boundary, setup);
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
fn embassy_execution_host_supports_pluggable_clock_and_rng_hooks() {
  fn fixed_rng() -> u64 {
    0xDEAD_BEEF_CAFE_BABE
  }
  fn fixed_clock() -> Duration {
    Duration::from_millis(42)
  }

  EmbassyExecutionHost::set_random_provider(Some(fixed_rng));
  EmbassyExecutionHost::set_monotonic_clock(Some(fixed_clock));

  assert_eq!(EmbassyExecutionHost.context_id(), Some(1));
  assert_eq!(EmbassyExecutionHost.random_u64(), 0xDEAD_BEEF_CAFE_BABE);
  assert_eq!(EmbassyExecutionHost::monotonic_now(), Some(Duration::from_millis(42)));

  EmbassyExecutionHost::set_random_provider(None);
  EmbassyExecutionHost::set_monotonic_clock(None);

  assert_eq!(EmbassyExecutionHost::monotonic_now(), None);
  let first = EmbassyExecutionHost.random_u64();
  let second = EmbassyExecutionHost.random_u64();
  assert_ne!(first, second, "fallback RNG should advance across calls");
}
