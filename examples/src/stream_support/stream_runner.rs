// SPDX-License-Identifier: Apache-2.0

//! Runs the graphs of the stream examples and their tests on the actors of a real actor system.

use std::{io, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{configuration::LoggingSettings, ActorSystem},
    logging::LogLevel,
    setup::ActorSystemSetup,
  },
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  dsl::RunnableGraph, error::StreamError, materializer::StreamMaterializer, operators::basic_sources_sinks::SinkValue,
  stage_actor::StreamSupervisor,
};

/// An actor system with a [`StreamMaterializer`] that starts the actors of each graph under its stream supervisor.
pub struct StreamRunner {
  system: ActorSystem,
  materializer: StreamMaterializer,
}

impl StreamRunner {
  /// Starts the actor system `name` on `boundary` without log output.
  ///
  /// # Errors
  ///
  /// Returns an I/O error when the stream supervisor cannot be started.
  pub fn start(name: &str, boundary: Arc<dyn ShardBoundary>) -> io::Result<Self> {
    let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let system = ActorSystem::with_setup(name, boundary, setup);
    let supervisor = StreamSupervisor::start(&system).map_err(io::Error::other)?;
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    Ok(Self { system, materializer })
  }

  /// Materializes `graph` and runs its actors on this thread until they have no more work.
  ///
  /// # Errors
  ///
  /// Returns the [`StreamError`] of [`RunnableGraph::run`].
  pub fn run<M: Send + 'static>(&mut self, graph: &RunnableGraph<M>) -> Result<M, StreamError> {
    let materialized = graph.run(&self.materializer)?;
    self.system.run_until_idle();
    Ok(materialized)
  }

  /// Runs `graph` like [`run`](Self::run) and returns what its sink completed with.
  ///
  /// # Errors
  ///
  /// Returns the failure of the stream, or an error when the sink is still waiting for elements.
  pub fn run_value<T: Clone + Send + 'static>(
    &mut self,
    graph: &RunnableGraph<SinkValue<T>>,
  ) -> Result<T, StreamError> {
    let value = self.run(graph)?.value();
    value.unwrap_or_else(|| Err(StreamError::from_message("the stream has not completed")))
  }
}
