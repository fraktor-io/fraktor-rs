// SPDX-License-Identifier: Apache-2.0

//! Replays the contract of the mailbox against real actor systems, through the public API only.
//!
//! The systems here run their actors on threads of their own. No test drives them: the replays wait
//! on channels of the standard library, and a receive on such a channel does not know the system.

mod balancing_team;
mod caller_driven_system;
mod cast;
mod one_actor;
mod replay;
mod separate_mailboxes;
mod shared_thread;
