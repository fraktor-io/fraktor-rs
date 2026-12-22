//! The decisions of the seven Quint Verify PR shards as a pure domain model,
//! and the balance of a split by measured weights (#1065).
//!
//! `domain` mirrors `scripts/quint_pr_shards.py` (`checks_all`, `validate`)
//! and `scripts/quint_empty_shards.py` (`empty_shards`). The split itself is
//! the registered-weight LPT split of `scripts/mbt_registry.py`, taken as
//! given. The specs are indices and a split is the shard index of each spec,
//! so the model cannot hold a spec twice or lose one. The Lean proofs in
//! `tools/lean/tooling/QuintShards` are written against it, and `differential.py`
//! compares it with the Python.
//!
//! `domain::shard_balance` judges a split from measured weights: which items
//! alone exceed a budget, the wall-clock floor, and `k_eff`, the shard count
//! past which another shard cannot lower that floor. `xtask quint-shards`
//! prints it as a report.
#![no_std]

pub mod domain;
