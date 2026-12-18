<!-- SPDX-License-Identifier: Apache-2.0 -->
# tools/xtask

English | [日本語](README.ja.md)

Isolated CI tooling workspace for `#767` (Stage 1a, read-only and non-switching).
This workspace does not modify `.github/workflows/` and does not switch live CI routing.

## Crate Boundary

- `xtask-domain`: `#![no_std]` library with zero external dependencies. Owns the Shared selector core (`selection`, `graph`, `derive`, `evidence` identity binding).
- `xtask`: read-only CLI (`inventory`, `shadow`, `trees`, `compare`) and source/manifest scanners (`syntax`, `augment`). Depends on `xtask-domain`, never the reverse.
- `bypass-merge-domain`: `#![no_std]` library with zero dependencies and no I/O. Owns the pure decisions of the safe bypass merge (#1074): admission (`judge`), the merge queue guard (`guard`), batch aggregation (`tally`, `plan`), the target lifecycle (`next`), and the non-empty, unique, bounded `Batch`. The shell reads GitHub, builds these facts, and acts on the returned values. The domain never depends on the shell. `tools/lean/BypassMerge.lean` proves the decisions on the Aeneas extraction, and `tools/xtask/tests/bypass_merge_domain.rs` tests them.

### Mandatory Architectural Invariant

The Shared selector core (`xtask-domain` `selection`, `graph`, `derive`, `evidence`) MUST NOT depend on Tool-only target modules (`release`, `merge_line`) or on `xtask`.
Changes to any Shared selector file route to `"both"` (Product + Tools CI), while isolated Tool-only targets route to `"tools"`.
This boundary is enforced by `tools/xtask/xtask-domain/Cargo.toml` (zero dependencies) and verified by `tools/xtask/xtask-domain/tests/selection_graph_test.rs`.

## Stage 1a Read-Only Commands

- `xtask inventory <rev>`: scans a Git revision for regular files and read/generate/register edges and emits a JSON inventory.
- `xtask shadow <pull_request|merge_group>`: reads `git diff --raw --no-abbrev -z --no-renames` from stdin and prints the selected route and obligations.
- `xtask trees <pull_request|merge_group> <base> <head>`: evaluates base and head inventories against Git history and augments missing edges before selecting obligations.
- `xtask compare <pull_request|merge_group> <base> <head>`: evaluates `trees` and verifies a candidate proposal matches the computed summary.
