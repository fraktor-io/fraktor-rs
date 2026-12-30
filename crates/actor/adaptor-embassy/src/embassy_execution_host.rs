// SPDX-License-Identifier: Apache-2.0

//! Execution host for `no_std` Embassy targets under the `panic = "abort"` contract.

#[cfg(all(target_arch = "arm", target_os = "none"))]
use core::arch::asm;
use core::{cell::Cell, time::Duration};

use critical_section::Mutex;
#[cfg(feature = "embassy-time")]
use embassy_time::Instant;
use fraktor_actor_port::{ExecutionHost, PanicPayload};

type RandomProvider = fn() -> u64;
type ClockProvider = fn() -> Duration;
type ContextIdProvider = fn() -> Option<usize>;

static RANDOM_PROVIDER: Mutex<Cell<Option<RandomProvider>>> = Mutex::new(Cell::new(None));
static CLOCK_PROVIDER: Mutex<Cell<Option<ClockProvider>>> = Mutex::new(Cell::new(None));
static CONTEXT_ID_PROVIDER: Mutex<Cell<Option<ContextIdProvider>>> = Mutex::new(Cell::new(None));

/// `no_std` execution host for Embassy targets (#2063).
///
/// Embedded targets run with `panic = "abort"`, so [`ExecutionHost::catch`]
/// executes the closure directly and [`ExecutionHost::resume`] panics.
///
/// Board crates install process-wide hooks before starting an actor system:
/// - [`set_random_provider`](Self::set_random_provider) supplies hardware
///   entropy (RP2350 TRNG / RP2040 ROSC) for [`ExecutionHost::random_u64`].
/// - [`set_monotonic_clock`](Self::set_monotonic_clock) supplies a real-time
///   monotonic clock (`embassy_time::Instant`) for [`ExecutionHost::wait_time`]
///   and [`monotonic_now`](Self::monotonic_now). Actor system scheduler time
///   comes from [`EmbassyBoundary::monotonic_time`](crate::EmbassyBoundary) via
///   [`EmbassyHost::now`](crate::EmbassyHost::now).
/// - [`set_context_id_provider`](Self::set_context_id_provider) distinguishes
///   concurrently runnable execution contexts (such as multi-core or RTOS
///   executors). On bare-metal Cortex-M targets without a custom provider,
///   [`ExecutionHost::context_id`] reads hardware `IPSR` so Thread Mode and
///   preempting interrupt handlers receive distinct identifiers.
pub struct EmbassyExecutionHost;

impl EmbassyExecutionHost {
  /// Installs (or clears when `None`) the global 64-bit randomness provider
  /// used by [`ExecutionHost::random_u64`].
  pub fn set_random_provider(provider: Option<fn() -> u64>) {
    critical_section::with(|cs| {
      RANDOM_PROVIDER.borrow(cs).set(provider);
    });
  }

  /// Installs (or clears when `None`) the global real-time monotonic clock
  /// provider used by [`ExecutionHost::wait_time`] and
  /// [`monotonic_now`](Self::monotonic_now).
  pub fn set_monotonic_clock(provider: Option<fn() -> Duration>) {
    critical_section::with(|cs| {
      CLOCK_PROVIDER.borrow(cs).set(provider);
    });
  }

  /// Installs `embassy_time::Instant::now` as the global monotonic clock
  /// provider used by [`ExecutionHost::wait_time`] and
  /// [`monotonic_now`](Self::monotonic_now).
  #[cfg(feature = "embassy-time")]
  pub fn install_embassy_time_clock() {
    fn embassy_time_now() -> Duration {
      Duration::from_micros(Instant::now().as_micros())
    }
    Self::set_monotonic_clock(Some(embassy_time_now));
  }

  /// Installs (or clears when `None`) the global execution context identity
  /// provider used by [`ExecutionHost::context_id`].
  ///
  /// Returning `None` from the provider refuses same-context re-entry for that
  /// caller; returning distinct non-`usize::MAX` values separates concurrently
  /// runnable contexts (such as Thread Mode, interrupt executors, or cores).
  pub fn set_context_id_provider(provider: Option<fn() -> Option<usize>>) {
    critical_section::with(|cs| {
      CONTEXT_ID_PROVIDER.borrow(cs).set(provider);
    });
  }

  /// Returns the current monotonic timestamp from the installed clock
  /// provider, if one has been registered.
  #[must_use]
  pub fn monotonic_now() -> Option<Duration> {
    let provider = critical_section::with(|cs| CLOCK_PROVIDER.borrow(cs).get());
    provider.map(|clock| clock())
  }

  #[cfg(all(target_arch = "arm", target_os = "none"))]
  fn default_context_id() -> usize {
    let ipsr: u32;
    // SAFETY: `mrs Rd, ipsr` is a read-only ARMv6-M/ARMv7-M/ARMv8-M instruction
    // available in both Thread and Handler mode with no memory or stack effects.
    // Thread Mode reads 0 (`Some(1)`); each active exception reads `1..=255`
    // (`Some(2..=256)`), distinguishing preempting handlers from Thread Mode.
    unsafe {
      asm!("mrs {}, ipsr", out(reg) ipsr, options(nomem, nostack, preserves_flags));
    }
    (ipsr as usize) + 1
  }

  #[cfg(not(all(target_arch = "arm", target_os = "none")))]
  fn default_context_id() -> usize {
    1
  }
}

impl ExecutionHost for EmbassyExecutionHost {
  fn caller_may_block(&self) -> Option<bool> {
    Some(false)
  }

  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: PanicPayload) -> ! {
    panic!("a termination callback panicked on EmbassyExecutionHost")
  }

  fn context_id(&self) -> Option<usize> {
    let provider = critical_section::with(|cs| CONTEXT_ID_PROVIDER.borrow(cs).get());
    match provider {
      | Some(context_id) => context_id(),
      | None => Some(Self::default_context_id()),
    }
  }

  fn wait_time(&self) -> Option<Duration> {
    Self::monotonic_now()
  }

  fn random_u64(&self) -> u64 {
    let provider = critical_section::with(|cs| RANDOM_PROVIDER.borrow(cs).get());
    let Some(rng) = provider else {
      panic!(
        "EmbassyExecutionHost has no randomness provider installed: call \
         EmbassyExecutionHost::set_random_provider(Some(..)) with a board entropy source before starting an ActorSystem"
      );
    };
    rng()
  }
}
