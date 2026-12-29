// SPDX-License-Identifier: Apache-2.0

//! Sans-IO `#![no_std]` (`alloc`) ports through which the configuration kernel reaches the outside world (#974, #1018, #1020).

#![no_std]

extern crate alloc;

mod config_source;
mod env_error;
mod env_provider;
mod include_error;
mod include_kind;
mod include_outcome;
mod include_request;
mod include_resolver;
mod source_syntax;

pub use config_source::ConfigSource;
pub use env_error::EnvError;
pub use env_provider::EnvProvider;
pub use include_error::IncludeError;
pub use include_kind::IncludeKind;
pub use include_outcome::IncludeOutcome;
pub use include_request::IncludeRequest;
pub use include_resolver::IncludeResolver;
pub use source_syntax::SourceSyntax;
