// SPDX-License-Identifier: Apache-2.0

//! The entry point of the configuration family (#974, #1023). [`ConfigFactory`] puts the configuration of an
//! application over the references that its modules register. The result is a [`Config`](fraktor_config_kernel::Config)
//! of `fraktor-config-kernel`.
//!
//! The feature `std` reads files and the environment of the process. Without it, the crate is `#![no_std]` with `alloc`.

#![no_std]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

mod config_factory;
#[cfg(feature = "std")]
mod load_options;
#[cfg(feature = "std")]
mod parse_options;
#[cfg(feature = "std")]
mod std_loader;

pub use config_factory::ConfigFactory;
#[cfg(feature = "std")]
pub use load_options::LoadOptions;
#[cfg(feature = "std")]
pub use parse_options::ParseOptions;
