use fraktor_actor_port::ExecutionHost;

/// Calls no `execution_host().context_id()` of its own.
fn forms(event: &dyn LogEvent, system: &WeakActorSystem, boundary: &dyn ShardBoundary) {
  LogEvent::context_id(event);
  system.caller_context_id();
  effective_context_id(None).or_else(|| effective_context_id(Some(boundary)));
  boundary.reentry_context_id();
  let context_id = 3;
  assert_eq!(context_id, 3);
}

struct TokioExecutionHost;

impl ExecutionHost for TokioExecutionHost {
  fn context_id(&self) -> Option<usize> {
    StdExecutionHost.context_id()
  }
}

impl LogEvent for Warning {
  fn context_id(&self) -> Option<usize> {
    self.origin.context_id()
  }
}
