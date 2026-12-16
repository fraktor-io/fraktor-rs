// SPDX-License-Identifier: Apache-2.0

//! Custom `CoordinatedShutdown` reason for the typed coordinated shutdown example.

use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::Reason;

/// Shutdown reason representing an operator- or application-initiated stop.
#[derive(Debug)]
pub struct UserInitiatedShutdown;

impl Reason for UserInitiatedShutdown {}
