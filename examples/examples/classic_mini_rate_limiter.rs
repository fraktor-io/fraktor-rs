// SPDX-License-Identifier: Apache-2.0
//
// Adapted from Apache Pekko v2.0.0:
//   docs/src/test/scala/docs/stream/cookbook/RecipeGlobalRateLimit.scala
//   (label: #global-limiter-actor)

//! Classic mini-app: actor-based rate limiter (`Limiter` actor).
//!
//! Teaches:
//! - Building a standalone classic `Limiter` actor with `Open` and `Closed` states
//! - Scheduling periodic token replenishment with `ActorContext::timers`
//! - Queueing requests in FIFO order while tokens are exhausted, and rejecting
//!   excess or interrupted callers via `Status::failure`
//! - Driving the actor system deterministically with a manual `Clock`,
//!   `ActorSystem::set_clock`, and `ActorSystem::run_until_idle`
//!
//! Upstream reference (Apache Pekko v2.0.0):
//! - `docs/src/test/scala/docs/stream/cookbook/RecipeGlobalRateLimit.scala`
//!   (`#global-limiter-actor`, adapted as a standalone actor without Pekko Streams)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_mini_rate_limiter`

use std::{
  collections::VecDeque,
  error::Error,
  fmt,
  io::{self, Write},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::pattern::AskFuture;
use fraktor_actor_port::Clock;
use fraktor_examples::run_example;

const TICK_DURATION: Duration = Duration::from_millis(10);
const REPLENISH_TIMER_KEY: &str = "replenish-tokens";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WantToPass;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MayPass;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReplenishTokens;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RateLimitError {
  QueueFull,
  LimiterStopped,
}

impl fmt::Display for RateLimitError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::QueueFull => write!(f, "rate limit wait queue is full"),
      | Self::LimiterStopped => write!(f, "limiter stopped"),
    }
  }
}

impl Error for RateLimitError {}

#[derive(Clone, Copy, Debug)]
struct LimiterConfig {
  max_available_tokens: usize,
  token_refresh_period: Duration,
  token_refresh_amount: usize,
  max_wait_queue: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LimiterState {
  Open,
  Closed,
}

struct Limiter {
  config: LimiterConfig,
  permit_tokens: usize,
  wait_queue: VecDeque<ActorRef>,
  state: LimiterState,
}

impl Limiter {
  fn props(config: LimiterConfig) -> Props {
    Props::new(move || {
      let state = if config.max_available_tokens > 0 { LimiterState::Open } else { LimiterState::Closed };
      Self { config, permit_tokens: config.max_available_tokens, wait_queue: VecDeque::new(), state }
    })
  }

  fn add_tokens(&mut self) {
    self.permit_tokens =
      self.permit_tokens.saturating_add(self.config.token_refresh_amount).min(self.config.max_available_tokens);
  }

  fn handle_open(&mut self, ctx: &mut ActorContext<'_>, message: &Message) {
    if message.downcast_ref::<ReplenishTokens>().is_some() {
      self.add_tokens();
      return;
    }
    if message.downcast_ref::<WantToPass>().is_some() {
      self.permit_tokens -= 1;
      ctx.sender().tell(MayPass, ctx.self_ref());
      if self.permit_tokens == 0 {
        self.state = LimiterState::Closed;
      }
    }
  }

  fn handle_closed(&mut self, ctx: &mut ActorContext<'_>, message: &Message) {
    if message.downcast_ref::<ReplenishTokens>().is_some() {
      self.add_tokens();
      self.release_waiting(ctx);
      return;
    }
    if message.downcast_ref::<WantToPass>().is_some() {
      if self.wait_queue.len() >= self.config.max_wait_queue {
        ctx.sender().tell(Status::failure(RateLimitError::QueueFull), ctx.self_ref());
      } else {
        self.wait_queue.push_back(ctx.sender());
      }
    }
  }

  fn release_waiting(&mut self, ctx: &mut ActorContext<'_>) {
    while self.permit_tokens > 0 {
      let Some(waiter) = self.wait_queue.pop_front() else {
        break;
      };
      self.permit_tokens -= 1;
      waiter.tell(MayPass, ctx.self_ref());
    }
    if self.permit_tokens > 0 {
      self.state = LimiterState::Open;
    }
  }
}

impl Actor for Limiter {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.timers().start_timer_with_fixed_delay(
      REPLENISH_TIMER_KEY,
      Message::new(ReplenishTokens),
      self.config.token_refresh_period,
    );
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match self.state {
      | LimiterState::Open => self.handle_open(ctx, &message),
      | LimiterState::Closed => self.handle_closed(ctx, &message),
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.timers().cancel(REPLENISH_TIMER_KEY);
    while let Some(waiter) = self.wait_queue.pop_front() {
      waiter.tell(Status::failure(RateLimitError::LimiterStopped), ctx.self_ref());
    }
    Ok(())
  }
}

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new() -> Self {
    Self { nanos: AtomicU64::new(0) }
  }

  fn advance(&self, delta: Duration) {
    let delta_nanos = u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX);
    self.nanos.fetch_add(delta_nanos, Ordering::AcqRel);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

fn create_deterministic_system(name: &str) -> (ActorSystem, Arc<ManualClock>) {
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK_DURATION).with_ticks_per_wheel(32))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let clock = Arc::new(ManualClock::new());
  system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  (system, clock)
}

fn advance_and_drain(system: &mut ActorSystem, clock: &ManualClock, total: Duration) {
  let mut remaining = total;
  system.run_until_idle();
  while !remaining.is_zero() {
    let step = remaining.min(TICK_DURATION);
    clock.advance(step);
    remaining = remaining.saturating_sub(step);
    system.run_until_idle();
  }
}

fn describe_ask(ask: &AskFuture) -> io::Result<String> {
  if !ask.is_completed() {
    return Ok("waiting".to_string());
  }
  match ask.try_await_result(Duration::ZERO) {
    | Ok(message) if message.downcast_ref::<MayPass>().is_some() => Ok("granted (MayPass)".to_string()),
    | Ok(_) => Err(io::Error::other("unexpected reply message from limiter")),
    | Err(AskError::Failed(cause)) => Ok(format!("rejected ({cause})")),
    | Err(err) => Err(io::Error::other(format!("unexpected ask error: {err}"))),
  }
}

fn request_permit(system: &mut ActorSystem, limiter: &ActorRef) -> AskFuture {
  let ask = limiter.ask(WantToPass);
  system.run_until_idle();
  ask
}

fn run_burst_and_queue_phase(
  out: &mut dyn Write,
  system: &mut ActorSystem,
  limiter: &ActorRef,
) -> io::Result<(AskFuture, AskFuture)> {
  writeln!(out, "[phase 1] open burst (max_tokens=2, refresh=1/100ms, max_queue=2)")?;
  let req1 = request_permit(system, limiter);
  writeln!(out, "req-1: {}", describe_ask(&req1)?)?;
  let req2 = request_permit(system, limiter);
  writeln!(out, "req-2: {}", describe_ask(&req2)?)?;

  writeln!(out, "[phase 2] closed queueing and overflow rejection")?;
  let req3 = request_permit(system, limiter);
  writeln!(out, "req-3: {}", describe_ask(&req3)?)?;
  let req4 = request_permit(system, limiter);
  writeln!(out, "req-4: {}", describe_ask(&req4)?)?;
  let req5 = request_permit(system, limiter);
  writeln!(out, "req-5: {}", describe_ask(&req5)?)?;
  Ok((req3, req4))
}

fn run_replenish_and_stop_phase(
  out: &mut dyn Write,
  system: &mut ActorSystem,
  clock: &ManualClock,
  limiter: &ActorRef,
  req3: &AskFuture,
  req4: &AskFuture,
) -> io::Result<()> {
  writeln!(out, "[phase 3] deterministic replenishment ticks")?;
  advance_and_drain(system, clock, Duration::from_millis(100));
  writeln!(out, "after +100ms -> req-3: {}, req-4: {}", describe_ask(req3)?, describe_ask(req4)?)?;

  advance_and_drain(system, clock, Duration::from_millis(100));
  writeln!(out, "after +200ms -> req-4: {}", describe_ask(req4)?)?;

  advance_and_drain(system, clock, Duration::from_millis(300));
  let req6 = request_permit(system, limiter);
  let req7 = request_permit(system, limiter);
  writeln!(
    out,
    "after +500ms (capped at 2 tokens) -> req-6: {}, req-7: {}",
    describe_ask(&req6)?,
    describe_ask(&req7)?
  )?;

  writeln!(out, "[phase 4] stop limiter while request is waiting")?;
  let req8 = request_permit(system, limiter);
  writeln!(out, "req-8 before stop: {}", describe_ask(&req8)?)?;
  system.stop(limiter);
  system.run_until_idle();
  writeln!(out, "req-8 after stop: {}", describe_ask(&req8)?)?;
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (mut system, clock) = create_deterministic_system("classic-mini-rate-limiter");
  let config = LimiterConfig {
    max_available_tokens: 2,
    token_refresh_period: Duration::from_millis(100),
    token_refresh_amount: 1,
    max_wait_queue: 2,
  };
  let limiter = system.actor_of(Limiter::props(config));
  system.run_until_idle();

  let (req3, req4) = run_burst_and_queue_phase(out, &mut system, &limiter)?;
  run_replenish_and_stop_phase(out, &mut system, &clock, &limiter, &req3, &req4)?;

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
