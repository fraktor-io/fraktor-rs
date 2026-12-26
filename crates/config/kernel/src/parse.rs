// SPDX-License-Identifier: Apache-2.0

//! Internal HOCON/JSON tokenizer and iterative stack-based parser.

mod include;
mod parser;
mod tokenizer;

pub(crate) use include::IncludeHandling;
pub(crate) use parser::{parse_hocon_object, parse_hocon_value};
