// SPDX-License-Identifier: Apache-2.0

use fraktor_actor_port::{define_execution_host, execution_context_id, execution_host};

use crate::EmbassyExecutionHost;

#[cfg(test)]
define_execution_host!(EmbassyExecutionHost);

#[test]
fn the_linked_host_uses_the_board_context_provider() {
  EmbassyExecutionHost::set_context_id_provider(Some(|| Some(7)));
  let context = execution_host().context_id();
  let lock_context = execution_context_id();
  EmbassyExecutionHost::set_context_id_provider(None);

  assert_eq!(context, Some(7));
  assert_eq!(lock_context, Some(7));
}
