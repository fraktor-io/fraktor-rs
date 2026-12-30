// SPDX-License-Identifier: Apache-2.0
//! Stops a generation with queued work and an armed host timer, creates the
//! next one in the same slot, and checks that nothing of the old generation
//! reaches the new one. Each generation runs a real `ActorSystem` on its own
//! fake host, as the JavaScript host keys its timers by generation.
#[path = "support/clock.rs"]
mod clock;
mod support;

use std::{
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, system_driver::DriverAttachError, Actor,
    ActorContext, Props,
  },
  message::Message,
};
use fraktor_actor_port::WakeSignal;
use support::FakeHost;
use wasm_browser_prototype::{
  Entry, Host, HostBoundary, HostWakeSignal, InstanceSlot, Phase, Pumped, Refused, WasmPump, WasmRuntimeSetup,
};

const DELAY: Duration = Duration::from_millis(30);

struct Arm;
struct Tick(Duration);

/// Counts `u32` messages and starts a single timer of [`DELAY`] per `Arm`.
struct Worker {
  host:    Arc<FakeHost>,
  handled: Arc<AtomicU32>,
  ticks:   Arc<Mutex<Vec<Duration>>>,
}

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<u32>().is_some() {
      self.handled.fetch_add(1, Ordering::AcqRel);
    } else if message.downcast_ref::<Arm>().is_some() {
      context.timers().start_single_timer("tick", Message::new(Tick(self.host.now())), DELAY)?;
    } else if let Some(Tick(armed_at)) = message.downcast_ref::<Tick>() {
      self.ticks.lock().unwrap().push(self.host.now() - *armed_at);
    }
    Ok(())
  }
}

struct Generation {
  id:      u32,
  host:    Arc<FakeHost>,
  signal:  Arc<HostWakeSignal>,
  worker:  ActorRef,
  handled: Arc<AtomicU32>,
  ticks:   Arc<Mutex<Vec<Duration>>>,
}

fn create(slot: &mut InstanceSlot<()>, id: u32) -> Generation {
  let host = Arc::new(FakeHost::default());
  let mut system = ActorSystem::create_with_setup("slot", WasmRuntimeSetup::new(host.clone())).expect("wasm system");
  let (handled, ticks) = (Arc::new(AtomicU32::new(0)), Arc::new(Mutex::new(Vec::new())));
  let (actor_host, actor_handled, actor_ticks) = (host.clone(), Arc::clone(&handled), Arc::clone(&ticks));
  let worker = system.actor_of(Props::new(move || Worker {
    host:    actor_host.clone(),
    handled: Arc::clone(&actor_handled),
    ticks:   Arc::clone(&actor_ticks),
  }));
  assert_eq!(slot.create(id, system, ()), Ok(()));
  let signal = slot.wake_signal(id).expect("active generation has wake signal");
  Generation { id, host, signal, worker, handled, ticks }
}

/// Plays the generation's host until `done` holds after a step, pumping while
/// pumps are requested and otherwise firing the next timer through the slot.
/// Returns whether the generation terminated.
fn run_until(slot: &mut InstanceSlot<()>, generation: &Generation, done: impl Fn() -> bool) -> bool {
  for _ in 0..10_000 {
    if done() {
      return false;
    }
    if clock::take_pump_request(&generation.host) {
      match slot.pump(generation.id) {
        | Entry::Accepted(Pumped::Pending) => {},
        | Entry::Accepted(Pumped::Terminated(())) => return true,
        | Entry::Stale => panic!("generation {} is not active", generation.id),
      }
      continue;
    }
    let due = clock::advance_to_next_deadline(&generation.host);
    assert!(!due.is_empty(), "generation {} waits with nothing to wake it", generation.id);
    for token in due {
      assert!(generation.host.fire(token));
      assert_eq!(slot.on_timer(generation.id, token), Entry::Accepted(true));
    }
  }
  panic!("generation {} never got there", generation.id);
}

/// Generation 1 stops with a queued backlog and an armed host timer, and
/// generation 2 runs until it too waits on a host timer. Returns both
/// generations along with their armed tokens.
fn stop_one_and_wait_in_two(slot: &mut InstanceSlot<()>) -> (Generation, u32, Generation, u32) {
  let one = create(slot, 1);
  one.worker.tell(Arm, one.worker.no_sender());
  run_until(slot, &one, || one.host.armed().len() == 1 && one.host.pumps.load(Ordering::Acquire) == 0);
  let token_one = one.host.armed()[0];
  for number in 0..100_u32 {
    one.worker.tell(number, one.worker.no_sender());
  }
  assert_eq!(slot.request_stop(1), Entry::Accepted(()));
  assert!(run_until(slot, &one, || false), "generation 1 did not terminate");
  assert!(one.handled.load(Ordering::Acquire) < 100, "the queued backlog ran to the end");
  assert!(one.ticks.lock().unwrap().is_empty(), "the pending tick of generation 1 was delivered");
  assert_eq!(one.host.armed(), Vec::<u32>::new(), "generation 1 left a host timer armed");

  let two = create(slot, 2);
  two.worker.tell(Arm, two.worker.no_sender());
  run_until(slot, &two, || two.host.armed().len() == 1 && two.host.pumps.load(Ordering::Acquire) == 0);
  let token_two = two.host.armed()[0];
  assert_ne!(token_one, token_two, "distinct generations allocate disjoint timer tokens");
  (one, token_one, two, token_two)
}

#[test]
fn a_recreated_generation_ignores_every_callback_of_the_stopped_one() {
  let mut slot = InstanceSlot::new();
  let (one, token_one, two, token_two) = stop_one_and_wait_in_two(&mut slot);

  assert_eq!(slot.on_timer(1, token_one), Entry::Stale);
  assert_eq!(slot.pump(1), Entry::Stale);
  assert_eq!(slot.request_stop(1), Entry::Stale);
  assert_eq!(slot.with(1, |()| ()), Entry::Stale);
  one.worker.tell(7_u32, one.worker.no_sender());
  one.signal.notify();
  assert_eq!(slot.stale_rejections(), 4);
  assert_eq!(two.host.armed(), [token_two], "a stale callback touched the timer of generation 2");
  assert!(!clock::take_pump_request(&two.host), "a stale callback woke generation 2");
  assert_eq!(two.handled.load(Ordering::Acquire), 0, "an old reference reached generation 2");

  run_until(&mut slot, &two, || !two.ticks.lock().unwrap().is_empty());
  let ticks = two.ticks.lock().unwrap().clone();
  assert_eq!(ticks.len(), 1);
  assert!(ticks[0] >= DELAY, "the tick of generation 2 came after {:?}, before its delay", ticks[0]);
}

/// Negative control: delivering an active token directly to the new
/// generation's signal without the slot's generation check wakes it early and
/// orphans the host timer.
#[test]
fn a_callback_that_skipped_the_generation_check_would_corrupt_the_new_generation() {
  let mut slot = InstanceSlot::new();
  let (_one, _token_one, two, token_two) = stop_one_and_wait_in_two(&mut slot);

  assert!(two.signal.on_timer(token_two), "the active token was taken for the timer of generation 2");
  assert!(clock::take_pump_request(&two.host), "generation 2 was woken before its deadline");
  assert!(matches!(slot.pump(2), Entry::Accepted(Pumped::Pending)));
  let armed = two.host.armed();
  assert_eq!(armed.len(), 2, "the host still holds the real timer alongside the re-armed timer");
  assert!(armed.contains(&token_two), "original host timer remains armed");
  assert!(!two.signal.on_timer(token_two), "and its real callback is now ignored");
}

#[test]
fn create_propagates_attach_errors_without_mutating_slot_state() {
  let mut slot: InstanceSlot<()> = InstanceSlot::new();

  // Wrong setup: manual HostBoundary without WasmRuntimeSetup.
  let wrong_host = Arc::new(FakeHost::default());
  let wrong_signal = Arc::new(HostWakeSignal::new(wrong_host.clone()));
  let wrong_system = ActorSystem::new("wrong-setup", Arc::new(HostBoundary::new(wrong_host, wrong_signal)));
  assert_eq!(
    slot.create(1, wrong_system, ()),
    Err(Refused::Attach(DriverAttachError::WrongSetup("WasmRuntimeSetup")))
  );
  assert_eq!(slot.phase(), Phase::Empty);

  // Already attached: system already has a WasmPump attached.
  let attached_host = Arc::new(FakeHost::default());
  let attached_system =
    ActorSystem::create_with_setup("already-attached", WasmRuntimeSetup::new(attached_host)).expect("wasm system");
  let _existing_pump = WasmPump::attach(&attached_system).expect("first pump attaches");
  assert_eq!(slot.create(1, attached_system, ()), Err(Refused::Attach(DriverAttachError::AlreadyAttached)));
  assert_eq!(slot.phase(), Phase::Empty);

  // Failed creations must not have advanced `newest`, so generation 1 can still be created.
  let valid = create(&mut slot, 1);
  assert_eq!(slot.phase(), Phase::Running(valid.id));
}
