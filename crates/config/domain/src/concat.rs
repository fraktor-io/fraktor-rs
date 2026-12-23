// SPDX-License-Identifier: Apache-2.0

//! HOCON value concatenation decisions per `HOCON.md` "Value concatenation".

mod concat_decision;
mod concat_kind;

pub use concat_decision::ConcatDecision;
pub use concat_kind::ConcatKind;
