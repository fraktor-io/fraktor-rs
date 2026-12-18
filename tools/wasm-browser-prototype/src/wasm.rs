// SPDX-License-Identifier: Apache-2.0
//! The module's imports from and exports to the JavaScript host.
//!
//! The host provides the `env` functions below and calls `start` once, then
//! `pump` whenever `host_request_pump` asked for it and `on_timer` whenever a
//! timer armed by `host_set_timer` fires.

use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, DriveControl},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};

use crate::{lock::lock, Driver, Host, HostBoundary, HostWakeSignal};

#[link(wasm_import_module = "env")]
extern "C" {
  fn host_now_ms() -> f64;
  fn host_set_timer(token: u32, millis: f64);
  fn host_clear_timer(token: u32);
  fn host_request_pump();
  fn host_random_u64() -> u64;
}

fraktor_actor_kernel::wasm_library_extensions!(0;);

pub(crate) fn random_u64() -> u64 {
  // SAFETY: the host import takes no arguments and touches no module memory.
  unsafe { host_random_u64() }
}

struct WasmHost {
  last_nanos: AtomicU64,
}

impl Host for WasmHost {
  fn now(&self) -> Duration {
    // SAFETY: the host import takes no arguments and touches no module memory.
    let sample = (unsafe { host_now_ms() } * 1_000_000.0) as u64;
    Duration::from_nanos(self.last_nanos.fetch_max(sample, Ordering::AcqRel).max(sample))
  }

  fn set_timer(&self, token: u32, after: Duration) {
    // SAFETY: the host import receives plain numbers and touches no module memory.
    unsafe { host_set_timer(token, after.as_secs_f64() * 1000.0) }
  }

  fn clear_timer(&self, token: u32) {
    // SAFETY: the host import receives a plain number and touches no module memory.
    unsafe { host_clear_timer(token) }
  }

  fn request_pump(&self) {
    // SAFETY: the host import only schedules a later call of `pump`.
    unsafe { host_request_pump() }
  }
}

struct Start;

struct Tick {
  number:   u32,
  armed_at: Duration,
}

/// Fires `ticks` single timers of `delay` in a row, then asks for shutdown.
struct Ticker {
  host:    Arc<WasmHost>,
  delay:   Duration,
  ticks:   u32,
  elapsed: Arc<Mutex<Vec<Duration>>>,
  control: Arc<DriveControl<HostWakeSignal>>,
}

impl Ticker {
  fn arm(&self, context: &mut ActorContext<'_>, number: u32) {
    let tick = Tick { number, armed_at: self.host.now() };
    context.timers().start_single_timer("tick", Message::new(tick), self.delay);
  }
}

impl Actor for Ticker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Start>().is_some() {
      self.arm(context, 1);
    } else if let Some(tick) = message.downcast_ref::<Tick>() {
      lock(&self.elapsed).push(self.host.now() - tick.armed_at);
      if tick.number < self.ticks {
        self.arm(context, tick.number + 1);
      } else {
        self.control.request_shutdown();
      }
    }
    Ok(())
  }
}

struct Demo {
  driver:     Driver,
  signal:     Arc<HostWakeSignal>,
  delay:      Duration,
  elapsed:    Arc<Mutex<Vec<Duration>>>,
  terminated: bool,
}

static DEMO: Mutex<Option<Demo>> = Mutex::new(None);

/// Starts a system whose one actor fires `ticks` timers of `delay_ms` in a row.
#[no_mangle]
pub extern "C" fn start(delay_ms: u32, ticks: u32) {
  let host = Arc::new(WasmHost { last_nanos: AtomicU64::new(0) });
  let signal = Arc::new(HostWakeSignal::new(host.clone()));
  let mut system = ActorSystem::new("wasm-browser", Arc::new(HostBoundary::new(host.clone(), Arc::clone(&signal))));
  let control = Arc::new(DriveControl::new(Arc::clone(&signal)));
  let delay = Duration::from_millis(u64::from(delay_ms));
  let elapsed = Arc::new(Mutex::new(Vec::new()));
  let (actor_host, actor_elapsed, actor_control) = (host.clone(), Arc::clone(&elapsed), Arc::clone(&control));
  let ticker = system.actor_of(Props::new(move || Ticker {
    host: actor_host.clone(),
    delay,
    ticks,
    elapsed: Arc::clone(&actor_elapsed),
    control: Arc::clone(&actor_control),
  }));
  ticker.tell(Start, system.dead_letters());
  let driver = Driver::start(system, control, host);
  *lock(&DEMO) = Some(Demo { driver, signal, delay, elapsed, terminated: false });
}

/// Runs at most one turn of the system. Returns 1 once its driver has finished.
#[no_mangle]
pub extern "C" fn pump() -> u32 {
  let mut demo = lock(&DEMO);
  let Some(demo) = demo.as_mut() else { return 0 };
  if !demo.terminated {
    demo.terminated = demo.driver.pump().is_ready();
  }
  u32::from(demo.terminated)
}

/// The host's timer callback. Returns 1 if a pending wait still owned `token`.
#[no_mangle]
pub extern "C" fn on_timer(token: u32) -> u32 {
  let signal = lock(&DEMO).as_ref().map(|demo| Arc::clone(&demo.signal));
  u32::from(signal.is_some_and(|signal| signal.on_timer(token)))
}

/// The number of ticks the actor received.
#[no_mangle]
pub extern "C" fn ticks_fired() -> u32 {
  lock(&DEMO).as_ref().map_or(0, |demo| lock(&demo.elapsed).len() as u32)
}

/// The number of ticks the actor received before their delay had passed.
#[no_mangle]
pub extern "C" fn early_ticks() -> u32 {
  lock(&DEMO)
    .as_ref()
    .map_or(0, |demo| lock(&demo.elapsed).iter().filter(|elapsed| **elapsed < demo.delay).count() as u32)
}
