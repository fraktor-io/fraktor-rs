// SPDX-License-Identifier: Apache-2.0

//! Sans-IO `#![no_std]` (`alloc`) HOCON and JSON-compatible configuration kernel (#974, #1006).

#![no_std]

extern crate alloc;

mod config;
mod config_error;
pub mod include;
mod parse;
pub mod render;
pub mod resolve;
mod unit_query;
pub mod value;

pub use config::Config;
pub use config_error::ConfigError;
