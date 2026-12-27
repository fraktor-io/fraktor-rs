// SPDX-License-Identifier: Apache-2.0

//! An actor system and a materializer that the calling thread drives.

use std::{
  io, thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};

use super::Collector;

const POLL_INTERVAL: Duration = Duration::from_millis(1);

/// Runs streams on the actors of one system and waits for them with a time limit.
pub struct StreamHost {
  system: ActorSystem,
  materializer: StreamMaterializer,
  limit: Duration,
}

impl StreamHost {
  /// Starts the stream supervisor of `system`. Each wait of this host takes at most `limit`.
  ///
  /// # Errors
  ///
  /// Returns a [`StreamError`] when the supervisor cannot start.
  pub fn new(system: ActorSystem, limit: Duration) -> Result<Self, StreamError> {
    let supervisor = StreamSupervisor::start(&system).map_err(|error| StreamError::from_message(error.to_string()))?;
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    Ok(Self { system, materializer, limit })
  }

  /// Runs `graph` and lets its stages start.
  ///
  /// # Errors
  ///
  /// Returns the [`StreamError`] of [`RunnableGraph::run`].
  pub fn run<M: Send + 'static>(&mut self, graph: &RunnableGraph<M>) -> Result<M, StreamError> {
    let value = graph.run(&self.materializer)?;
    self.system.run_until_idle();
    Ok(value)
  }

  /// Runs the actors until `poll` returns a value.
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] of kind `TimedOut`, as a [`StreamError`], when the limit passes first.
  pub fn wait_for<R>(&mut self, mut poll: impl FnMut() -> Option<R>) -> Result<R, StreamError> {
    let deadline = Instant::now() + self.limit;
    loop {
      self.system.run_until_idle();
      if let Some(value) = poll() {
        return Ok(value);
      }
      if Instant::now() >= deadline {
        return Err(StreamError::from_error(io::Error::from(io::ErrorKind::TimedOut)));
      }
      thread::sleep(POLL_INTERVAL);
    }
  }

  /// Runs `source` to its end and returns its elements (`runWith(Sink.seq)`).
  ///
  /// # Errors
  ///
  /// Returns the failure of the stream, or the error of [`Self::wait_for`].
  pub fn collect<T, M>(&mut self, source: Source<T, M>) -> Result<Vec<T>, StreamError>
  where
    T: Clone + Send + 'static,
    M: Send + 'static,
  {
    let collector = self.run(&source.to_mat(Collector::sink(), |_, collector| collector))?;
    self.wait_for(|| collector.end())??;
    Ok(collector.elements())
  }

  /// Stops the streams that still run.
  pub fn shutdown(mut self) {
    self.materializer.shutdown();
    self.system.run_until_idle();
  }
}
