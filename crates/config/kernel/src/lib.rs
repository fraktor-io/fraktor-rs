// SPDX-License-Identifier: Apache-2.0

//! Sans-IO `#![no_std]` (`alloc`) HOCON and JSON-compatible configuration kernel (#974, #1006).

#![no_std]
#![deny(missing_docs, clippy::missing_safety_doc, clippy::missing_errors_doc, clippy::missing_panics_doc)]

extern crate alloc;

mod config;
mod config_error;
mod parse;
pub mod resolve;
mod unit_query;
pub mod value;

pub use config::Config;
pub use config_error::ConfigError;
