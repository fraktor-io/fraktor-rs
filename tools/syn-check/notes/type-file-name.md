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

The rule runs in the default `syn checker` scan as a warning until the
inventory reaches zero across all CI roots. Text output prints
`warning[type-file-name]`, JSON puts the findings under `warnings`, and a run
with warnings alone exits with status 0. Errors and unparsable files still
exit with status 1. There is no allowlist, exemption, or lock file.

The `syn-check tests` CI step exercises the default scan and the CLI
diagnostics. The following command inventories the same roots from the
repository root.

```sh
cargo run --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- \
  --format json --rules type-file-name crates/*/ examples
```

The initial scan of commit `71d4c7641` found 353 mismatches in 3,804 files.
The 21 affected crates accounted for 341 mismatches, including 16 in `fraktor-persistence-port`.
The other 12 were in `examples`. The scan had no parse failures.
The default scan of commit `0980d28d5` reported 356 `type-file-name` warnings
(482 warnings in total with the complexity warnings) in 3,876 files, with no
violations or parse failures, and exited with status 0.

## Verification

[The Quint model](../specs/type_file_name.qnt) supplies full spellings independently of the Rust converter.
[The CLI replay](../tests/type_file_name.rs) checks both rules, their warning and error collections, and the exit status at every step.
The negative controls supply a missing prefix, omit the count rule, and promote a filename warning to an error, respectively.
The CLI passes the leaf and the complete expected filename, including the extension, to [`wrong_name`](../type-file-name-domain/src/lib.rs) as byte slices.
The [Lean target](../../lean/targets/TypeFileName.json) selects this function for extraction.
The [refinement](../../lean/TypeFileName/Proofs.lean) compares its result with [the model](../../lean/TypeFileName/Spec.lean) on those bytes.
Visibility and the second declaration are modeled separately.
The CLI tests cover path selection, Rust parsing, raw identifiers, `heck` conversion, and diagnostic rendering outside the extraction boundary.

Regenerate the fixture from the repository root with the pinned Quint version.

```sh
traces=$(mktemp -d)
node_modules/.bin/quint test --out-itf "$traces/{test}_{seq}.itf.json" tools/syn-check/specs/type_file_name.qnt
cargo run --quiet --locked --manifest-path tools/syn-check/Cargo.toml --example cohesion_traces -- \
  "$traces"/namesTest_*.itf.json > tools/syn-check/tests/type_file_name_traces.json
```
