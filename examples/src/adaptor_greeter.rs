// SPDX-License-Identifier: Apache-2.0

//! Shared actor definition reused across the `std` and `tokio` adaptor examples.

mod adaptor_greeter_actor;
mod greeter_command;
mod greeter_reply;

pub use adaptor_greeter_actor::AdaptorGreeterActor;
pub use greeter_command::GreeterCommand;
pub use greeter_reply::GreeterReply;
