// SPDX-License-Identifier: Apache-2.0

//! The single-definer bundle. It is the one crate that defines the execution
//! host symbol: adaptor-std's host with `std`, its own without. The two
//! definitions are under exclusive `cfg`s, and naming adaptor-std's host
//! keeps adaptor-std linked.

#![cfg_attr(not(feature = "std"), no_std)]

/// The adaptors of the standard library.
use fraktor_actor_port::define_execution_host;
#[cfg(feature = "std")]
pub mod adaptor {
  use fraktor_actor_adaptor_std::ChannelBoundary as StdChannelBoundary;
  use fraktor_actor_kernel::{Envelope, ShardBoundary};

  /// The standard boundary: adaptor-std's channel, carrying envelopes.
  #[derive(Default)]
  pub struct ChannelBoundary(StdChannelBoundary<Envelope>);

  impl ChannelBoundary {
    /// The public constructor.
    pub fn new() -> Self {
      Self::default()
    }

    /// Posts an envelope.
    pub fn post(&self, envelope: Envelope) {
      self.0.post(envelope);
    }
  }

  impl ShardBoundary for ChannelBoundary {}
}

#[cfg(feature = "std")]
define_execution_host!(fraktor_actor_adaptor_std::StdExecutionHost);

/// The execution host of a build without std: catches nothing and names no
/// execution context.
#[cfg(not(feature = "std"))]
mod default_host {
  use fraktor_actor_port::define_execution_host;
  use fraktor_actor_port::{ExecutionHost, PanicPayload};

  struct NoopExecutionHost;

  impl ExecutionHost for NoopExecutionHost {
    fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
      body();
      Ok(())
    }

    fn resume(&self, _payload: PanicPayload) -> ! {
      panic!("a termination callback panicked")
    }

    fn context_id(&self) -> Option<usize> {
      None
    }

    fn random_u64(&self) -> u64 {
      0x5eed
    }
  }

  define_execution_host!(NoopExecutionHost);
}
