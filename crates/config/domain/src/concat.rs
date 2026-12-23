// SPDX-License-Identifier: Apache-2.0

//! HOCON value concatenation decisions and list index keys.

mod concat_decision;
mod concat_kind;
mod index_key;

pub use concat_decision::ConcatDecision;
pub use concat_kind::ConcatKind;
pub use index_key::IndexKey;
