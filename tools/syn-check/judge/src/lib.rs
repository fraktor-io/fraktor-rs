//! Rules of syn-check written as data, and the small engine that reads them.
//!
//! The checker lowers the syn AST to the small syntax here (`syn-check`'s
//! `rules/lock_callback/lowering.rs`), and the engine judges that syntax by
//! the rule's data alone. Aeneas translates this crate to Lean
//! (`tools/lean/tooling/syn-check`), where the engine is proved to catch every
//! dangerous form and no fixed form. So the code uses only `while` loops over
//! indices, `match`, `Vec`, arrays and `Option`: no iterators, closures,
//! traits or strings.

pub mod replaced_drop;
pub mod section_drop;
