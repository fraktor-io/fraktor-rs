// SPDX-License-Identifier: Apache-2.0
//! The module's imports from and exports to the JavaScript host.
//!
//! Every export names the generation it is meant for, and every import that
//! schedules a callback says which generation asked. The host calls `create`
//! for each new generation, then `pump` whenever `host_request_pump` asked for
//! it and `on_timer` whenever a timer armed by `host_set_timer` fires. A call
//! for another generation than the active one returns [`STALE`] and changes
//! nothing.

use std::{
  sync::{
    atomic::{AtomicU32, AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

use crate::{
  ask::{AskCounts, AskDemo},
  lock::lock,
  ping::{Pinger, Ponger, StartPings},
  Entry, Host, HostBoundary, HostWakeSignal, InstanceSlot, Pumped,
};

#[link(wasm_import_module = "env")]
extern "C" {
  fn host_now_ms() -> f64;
  fn host_set_timer(generation: u32, token: u32, millis: f64);
  fn host_clear_timer(generation: u32, token: u32);
  fn host_request_pump(generation: u32);
}

fraktor_actor_kernel::wasm_library_extensions!(0;);

/// The answer of an export called for a generation that is not active.
const STALE: u32 = 2;
/// The answer of a result getter for a generation never created.
const UNKNOWN: u32 = u32::MAX;

static LAST_NANOS: AtomicU64 = AtomicU64::new(0);

fn now() -> Duration {
  // SAFETY: the host import takes no arguments and touches no module memory.
  let sample = (unsafe { host_now_ms() } * 1_000_000.0) as u64;
  Duration::from_nanos(LAST_NANOS.fetch_max(sample, Ordering::AcqRel).max(sample))
}

/// The host as one generation sees it: every callback it schedules names it.
struct WasmHost {
  generation: u32,
}

impl Host for WasmHost {
  fn now(&self) -> Duration {
    now()
  }

  fn set_timer(&self, token: u32, after: Duration) {
    // SAFETY: the host import receives plain numbers and touches no module memory.
    unsafe { host_set_timer(self.generation, token, after.as_secs_f64() * 1000.0) }
  }

  fn clear_timer(&self, token: u32) {
    // SAFETY: the host import receives plain numbers and touches no module memory.
    unsafe { host_clear_timer(self.generation, token) }
  }

  fn request_pump(&self) {
    // SAFETY: the host import only schedules a later call of `pump`.
    unsafe { host_request_pump(self.generation) }
  }
}

struct ArmTick;
struct Tick {
  armed_at: Duration,
}

/// Starts one single timer of `delay` per `ArmTick` and records each tick.
struct Ticker {
  delay: Duration,
  elapsed: Arc<Mutex<Vec<Duration>>>,
}

impl Actor for Ticker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<ArmTick>().is_some() {
      context.timers().start_single_timer("tick", Message::new(Tick { armed_at: now() }), self.delay)?;
    } else if let Some(tick) = message.downcast_ref::<Tick>() {
      lock(&self.elapsed).push(now() - tick.armed_at);
    }
    Ok(())
  }
}

/// What a generation keeps outside its system.
struct Demo {
  pinger: ActorRef,
  ponger: ActorRef,
  ticker: ActorRef,
  delay: Duration,
  pongs: Arc<AtomicU32>,
  elapsed: Arc<Mutex<Vec<Duration>>>,
  asks: AskDemo,
}

/// A generation's results.
#[derive(Clone, Copy)]
struct Results {
  pongs: u32,
  ticks: u32,
  /// Ticks delivered before their delay.
  early_ticks: u32,
  asks: AskCounts,
}

impl Demo {
  fn results(&self) -> Results {
    let elapsed = lock(&self.elapsed);
    let early = elapsed.iter().filter(|waited| **waited < self.delay).count() as u32;
    Results {
      pongs: self.pongs.load(Ordering::Acquire),
      ticks: elapsed.len() as u32,
      early_ticks: early,
      asks: self.asks.counts(),
    }
  }
}

static SLOT: Mutex<InstanceSlot<Demo>> = Mutex::new(InstanceSlot::new());
static FINISHED: Mutex<Vec<(u32, Results)>> = Mutex::new(Vec::new());

fn status(entry: Entry<()>) -> u32 {
  match entry {
    | Entry::Accepted(()) => 1,
    | Entry::Stale => STALE,
  }
}

/// Starts generation `generation`, whose ticker uses `delay_ms`. Returns 1,
/// or 0 if a generation is still active or `generation` is not newer.
#[no_mangle]
pub extern "C" fn create(generation: u32, delay_ms: u32) -> u32 {
  let host: Arc<dyn Host> = Arc::new(WasmHost { generation });
  let signal = Arc::new(HostWakeSignal::new(Arc::clone(&host)));
  let boundary = HostBoundary::new(Arc::clone(&host), Arc::clone(&signal));
  let mut system = ActorSystem::new("wasm-browser", Arc::new(boundary));
  let pongs = Arc::new(AtomicU32::new(0));
  let elapsed = Arc::new(Mutex::new(Vec::new()));
  let delay = Duration::from_millis(u64::from(delay_ms));
  let actor_pongs = Arc::clone(&pongs);
  let pinger = system.actor_of(Props::new(move || Pinger::new(Arc::clone(&actor_pongs))));
  let ponger = system.actor_of(Props::new(|| Ponger));
  let actor_elapsed = Arc::clone(&elapsed);
  let ticker = system.actor_of(Props::new(move || Ticker { delay, elapsed: Arc::clone(&actor_elapsed) }));
  let asks = AskDemo::new(&mut system);
  let demo = Demo { pinger, ponger, ticker, delay, pongs, elapsed, asks };
  u32::from(lock(&SLOT).create(generation, system, signal, host, demo).is_ok())
}

/// Starts `count` round trips between the two actors of `generation`.
#[no_mangle]
pub extern "C" fn ping(generation: u32, count: u32) -> u32 {
  status(lock(&SLOT).with(generation, |demo| {
    demo.pinger.tell(StartPings { count, ponger: demo.ponger.clone() }, demo.pinger.no_sender());
  }))
}

/// Starts one delayed tick in `generation`.
#[no_mangle]
pub extern "C" fn arm_tick(generation: u32) -> u32 {
  status(lock(&SLOT).with(generation, |demo| demo.ticker.tell(ArmTick, demo.ticker.no_sender())))
}

/// Asks an actor of `generation` that never replies, with a deadline of `timeout_ms`.
#[no_mangle]
pub extern "C" fn ask_silent(generation: u32, timeout_ms: u32) -> u32 {
  let timeout = Duration::from_millis(u64::from(timeout_ms));
  status(lock(&SLOT).with(generation, |demo| demo.asks.ask_silent(now(), timeout)))
}

/// Asks an actor of `generation` that replies at once, with a deadline of `timeout_ms`.
#[no_mangle]
pub extern "C" fn ask_answering(generation: u32, timeout_ms: u32) -> u32 {
  let timeout = Duration::from_millis(u64::from(timeout_ms));
  status(lock(&SLOT).with(generation, |demo| demo.asks.ask_answering(now(), timeout)))
}

/// Asks `generation` to terminate.
#[no_mangle]
pub extern "C" fn request_stop(generation: u32) -> u32 {
  status(lock(&SLOT).request_stop(generation))
}

/// Runs at most one turn of `generation`, then observes its asks. Returns 0 while it runs, and 1 once
/// it has terminated and its results are recorded.
#[no_mangle]
pub extern "C" fn pump(generation: u32) -> u32 {
  let pumped = lock(&SLOT).pump(generation);
  match pumped {
    | Entry::Accepted(Pumped::Pending) => {
      if let Some(demo) = lock(&SLOT).payload(generation) {
        demo.asks.observe(now());
      }
      0
    },
    | Entry::Accepted(Pumped::Terminated(demo)) => {
      lock(&FINISHED).push((generation, demo.results()));
      1
    },
    | Entry::Stale => STALE,
  }
}

/// The host's timer callback. Returns 1 if a pending wait of `generation`
/// still owned `token`, and 0 if none did.
#[no_mangle]
pub extern "C" fn on_timer(generation: u32, token: u32) -> u32 {
  match lock(&SLOT).on_timer(generation, token) {
    | Entry::Accepted(owned) => u32::from(owned),
    | Entry::Stale => STALE,
  }
}

/// The number of calls rejected for naming an inactive generation.
#[no_mangle]
pub extern "C" fn stale_rejections() -> u32 {
  lock(&SLOT).stale_rejections() as u32
}

/// The results of `generation` so far while it is active, or as it terminated.
fn results(generation: u32) -> Option<Results> {
  let live = lock(&SLOT).payload(generation).map(Demo::results);
  live.or_else(|| lock(&FINISHED).iter().find(|(id, _)| *id == generation).map(|(_, results)| *results))
}

/// The pongs the pinger of `generation` has received.
#[no_mangle]
pub extern "C" fn pongs(generation: u32) -> u32 {
  results(generation).map_or(UNKNOWN, |results| results.pongs)
}

/// The ticks `generation` has delivered.
#[no_mangle]
pub extern "C" fn ticks(generation: u32) -> u32 {
  results(generation).map_or(UNKNOWN, |results| results.ticks)
}

/// The ticks `generation` delivered before their delay.
#[no_mangle]
pub extern "C" fn early_ticks(generation: u32) -> u32 {
  results(generation).map_or(UNKNOWN, |results| results.early_ticks)
}

/// The asks of `generation` that completed with the expected reply.
#[no_mangle]
pub extern "C" fn ask_replies(generation: u32) -> u32 {
  results(generation).map_or(UNKNOWN, |results| results.asks.replies)
}

/// The answered asks of `generation` whose scheduled timeout was cancelled.
#[no_mangle]
pub extern "C" fn ask_cancelled_timeouts(generation: u32) -> u32 {
  results(generation).map_or(UNKNOWN, |results| results.asks.cancelled_timeouts)
}

/// The asks of `generation` that completed with their timeout error.
#[no_mangle]
pub extern "C" fn ask_timeouts(generation: u32) -> u32 {
  results(generation).map_or(UNKNOWN, |results| results.asks.timeouts)
}

/// The asks of `generation` that timed out before their deadline.
#[no_mangle]
pub extern "C" fn early_ask_timeouts(generation: u32) -> u32 {
  results(generation).map_or(UNKNOWN, |results| results.asks.early_timeouts)
}

/// The asks of `generation` that completed in any other way.
#[no_mangle]
pub extern "C" fn ask_failures(generation: u32) -> u32 {
  results(generation).map_or(UNKNOWN, |results| results.asks.failures)
}
