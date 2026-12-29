// SPDX-License-Identifier: Apache-2.0

//! The ports of the configuration kernel on the standard library (#974, #1022): included documents from the file system
//! with [`FsIncludeResolver`], and environment variables with [`StdEnvProvider`]. Nothing here parses a document.

mod fs_include_resolver;
mod sandbox_root;
mod source_syntax_probe;
mod std_env_provider;

pub use fs_include_resolver::FsIncludeResolver;
pub use std_env_provider::StdEnvProvider;
