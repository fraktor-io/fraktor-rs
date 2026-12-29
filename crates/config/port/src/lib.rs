// SPDX-License-Identifier: Apache-2.0

//! Sans-IO `#![no_std]` (`alloc`) ports through which the configuration kernel reaches the outside world (#974, #1018).

#![no_std]

extern crate alloc;

mod env_error;
mod env_provider;

pub use env_error::EnvError;
pub use env_provider::EnvProvider;
