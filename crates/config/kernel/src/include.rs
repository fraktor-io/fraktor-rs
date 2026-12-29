// SPDX-License-Identifier: Apache-2.0

//! Reading the documents that `include` statements name through the port, within limits (#1020).

mod include_context;
mod include_options;

pub(crate) use include_context::IncludeContext;
pub use include_options::IncludeOptions;
