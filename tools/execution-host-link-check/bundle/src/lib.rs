// SPDX-License-Identifier: Apache-2.0

//! The bundle of the link check. It picks the execution host by its
//! features: adaptor-std's with `std`, its own without.

#![cfg_attr(not(feature = "std"), no_std)]

// A dependency the bundle names nowhere else is not linked. This keeps
// adaptor-std, and the host it defines, in every binary built with `std`
// (design §2.8).
#[cfg(all(feature = "std", not(feature = "no-link-anchor")))]
extern crate fraktor_actor_adaptor_std as _;

/// The adaptors of the standard library.
#[cfg(all(feature = "std", not(feature = "no-channel-boundary")))]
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

/// The execution host of a build without std: catches nothing and names no
/// execution context.
#[cfg(all(any(not(feature = "std"), feature = "force-default-host"), not(feature = "no-default-host")))]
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
