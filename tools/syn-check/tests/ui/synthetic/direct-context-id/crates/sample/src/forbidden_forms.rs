use fraktor_actor_port::{execution_host, ExecutionHost};

use crate::kernel::execution_host::{catch_unwind, context_id as here};

fn forms(host: &dyn ExecutionHost, linked: &StdExecutionHost) {
  execution_host().context_id();
  host.context_id();
  ExecutionHost::context_id(host);
  <StdExecutionHost as ExecutionHost>::context_id(linked);
  StdExecutionHost::context_id(linked);
  fraktor_actor_port::execution_context_id();
  context_id();
  let ask = ExecutionHost::context_id;
  assert_eq!(host.context_id(), None, "the caller is {:?}", here());
}

struct Cell {
  host: &'static dyn ExecutionHost,
}

impl Cell {
  fn caller(&self) -> Option<usize> {
    self.host.context_id()
  }

  fn context_id(&self) -> Option<usize> {
    execution_host().context_id()
  }
}
