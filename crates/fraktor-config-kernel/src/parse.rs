// SPDX-License-Identifier: Apache-2.0

//! Internal JSON tokenizer and iterative stack-based parser.

mod parser;
mod tokenizer;

pub(crate) use parser::parse_json_object;
