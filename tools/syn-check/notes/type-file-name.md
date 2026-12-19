# Full public type names in filenames

`type-file-name` compares the filename with the entire identifier in snake case plus `.rs`.
The checker strips the raw identifier marker `r#` and uses `heck::ToSnakeCase`.
A directory name cannot supply a missing prefix.

| Public type | Rejected path | Expected path |
|---|---|---|
| `JournalPort` | `journal/port.rs` | `journal/journal_port.rs` |
| `ReadJournalPort` | `read_journal/port.rs` | `read_journal/read_journal_port.rs` |
| `DurableStateStorePort` | `durable_state/store_port.rs` | `durable_state/durable_state_store_port.rs` |
| `SnapshotStorePort` | `snapshot/store_port.rs` | `snapshot/snapshot_store_port.rs` |

## Scope

Both `type-file-name` and [`type-per-file`](type-per-file.md) inspect plain `pub` structs, enums, and traits, including declarations in inline modules and blocks.
Both skip restricted visibility, aliases, unions, and test or build paths.
The path exclusions cover `target`, `tests` directories except `tests/ui`, `tests.rs`, `*_test.rs`, and `*_tests.rs`.
Declarations with the same name in one scope count once to accommodate mutually exclusive `cfg` variants.
The checker parses source without expanding macros.

`type-per-file` reports each declaration after the first. It remains on by default.
`type-file-name` reports each mismatched declaration independently.
Both text and JSON diagnostics include the path, type, and suggested filename.

## Rollout

The `syn-check tests` CI step exercises the rule through the CLI.
The default `syn checker` scan keeps the rule off until the inventory reaches zero across all CI roots.
The following command inventories the same roots from the repository root.

```sh
cargo run --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- \
  --format json --rules type-file-name crates/*/ examples
```

The initial scan of commit `71d4c7641` found 353 mismatches in 3,804 files.
The 21 affected crates accounted for 341 mismatches, including 16 in `fraktor-persistence-port`.
The other 12 were in `examples`. The scan had no parse failures.

## Verification

[The Quint model](../specs/type_file_name.qnt) supplies full spellings independently of the Rust converter.
[The CLI replay](../tests/type_file_name.rs) checks both rules at every step.
The negative controls supply a missing prefix and omit the count rule, respectively.
[The Lean model](../../lean/TypeFileName/Spec.lean) takes the normalized name as input.
[Its theorems](../../lean/TypeFileName/Proofs.lean) cover exact matches, shortened names, visibility, and independent diagnostics for a second declaration.

Regenerate the fixture from the repository root with the pinned Quint version.

```sh
traces=$(mktemp -d)
node_modules/.bin/quint test --out-itf "$traces/{test}_{seq}.itf.json" tools/syn-check/specs/type_file_name.qnt
cargo run --quiet --locked --manifest-path tools/syn-check/Cargo.toml --example cohesion_traces -- \
  "$traces"/namesTest_*.itf.json > tools/syn-check/tests/type_file_name_traces.json
```
