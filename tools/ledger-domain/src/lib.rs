//! The completion accounting of the ledger (`ledger/nodes.yaml`) as a pure
//! domain model, with the case-file reader kept apart in `adaptor`.
//!
//! `domain` mirrors `ledger/tools/rollup.py` (`not_built_problems`, `is_done`,
//! the goal completion) and the count part of
//! `ledger/tools/ledger_node_check.py` (`_check_counts`). The Lean proofs in
//! `tools/lean/LedgerDomain` are written against it.

pub mod adaptor;
pub mod domain;
