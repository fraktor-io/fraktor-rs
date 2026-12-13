// SPDX-License-Identifier: Apache-2.0

//! The execution context of the caller, as the linked host names it.

use fraktor_actor_port::execution_host;

/// The value `ExecutionHost::context_id` uses to name no context.
pub(crate) const NO_CONTEXT: usize = usize::MAX;

/// Names the caller's execution context through the host the binary links
/// (on `std`, the thread), or `None` when the host cannot tell contexts
/// apart. A host that answers `usize::MAX` names none either, as
/// `GatedExecutor::declared_context` reads it.
pub fn host_context() -> Option<usize> {
  execution_host().context_id().filter(|context| *context != NO_CONTEXT)
}
