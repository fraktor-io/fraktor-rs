// SPDX-License-Identifier: Apache-2.0

//! Execution host for `no_std` Embassy targets under the `panic = "abort"` contract.

use core::time::Duration;
use portable_atomic::{AtomicU64, Ordering};
use spin::Mutex;

use fraktor_actor_port::{ExecutionHost, PanicPayload};

static RANDOM_PROVIDER: Mutex<Option<fn() -> u64>> = Mutex::new(None);
static CLOCK_PROVIDER: Mutex<Option<fn() -> Duration>> = Mutex::new(None);
static FALLBACK_SEED: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

/// `no_std` execution host for Embassy single-executor targets (#2063).
///
/// Embedded targets run with `panic = "abort"`, so [`ExecutionHost::catch`]
/// executes the closure directly and [`ExecutionHost::resume`] panics.
/// [`ExecutionHost::context_id`] reports the single cooperative executor
/// context (`Some(1)`).
///
/// Board crates can install hardware entropy (RP2350 TRNG / RP2040 ROSC) and
/// monotonic clock (`embassy_time::Instant`) providers via
/// [`set_random_provider`](Self::set_random_provider) and
/// [`set_monotonic_clock`](Self::set_monotonic_clock).
pub struct EmbassyExecutionHost;

impl EmbassyExecutionHost {
  /// Installs (or clears when `None`) the global 64-bit randomness provider
  /// used by [`ExecutionHost::random_u64`].
  pub fn set_random_provider(provider: Option<fn() -> u64>) {
    *RANDOM_PROVIDER.lock() = provider;
  }

  /// Installs (or clears when `None`) the global monotonic clock provider
  /// read by [`monotonic_now`](Self::monotonic_now).
  pub fn set_monotonic_clock(provider: Option<fn() -> Duration>) {
    *CLOCK_PROVIDER.lock() = provider;
  }

  /// Returns the current monotonic timestamp from the installed clock
  /// provider, if one has been registered.
  #[must_use]
  pub fn monotonic_now() -> Option<Duration> {
    let provider = *CLOCK_PROVIDER.lock();
    provider.map(|clock| clock())
  }

  fn next_fallback_u64() -> u64 {
    let mut z = FALLBACK_SEED.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::AcqRel);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }
}

impl ExecutionHost for EmbassyExecutionHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: PanicPayload) -> ! {
    panic!("a termination callback panicked on EmbassyExecutionHost")
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  fn random_u64(&self) -> u64 {
    let provider = *RANDOM_PROVIDER.lock();
    provider.map_or_else(Self::next_fallback_u64, |rng| rng())
  }
}
