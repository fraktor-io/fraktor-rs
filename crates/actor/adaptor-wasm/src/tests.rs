// SPDX-License-Identifier: Apache-2.0

use fraktor_actor_port::{define_execution_host, execution_context_id, execution_host};

use crate::WasmExecutionHost;

#[cfg(test)]
define_execution_host!(WasmExecutionHost);

#[test]
fn the_linked_host_and_locks_share_the_single_wasm_context() {
  assert_eq!(execution_host().context_id(), Some(1));
  assert_eq!(execution_context_id(), Some(1));
}
