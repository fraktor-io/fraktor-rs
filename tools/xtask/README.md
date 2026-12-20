<!-- SPDX-License-Identifier: Apache-2.0 -->
# tools/xtask

English | [日本語](README.ja.md)

Isolated CI tooling workspace for `#767` (Stage 1a, read-only and non-switching).
This workspace does not modify `.github/workflows/` and does not switch live CI routing.

## Crate Boundary

- `xtask-domain`: `#![no_std]` library with zero external dependencies. Owns the Shared selector core (`selection`, `graph`, `derive`, `evidence` identity binding).
- `xtask`: read-only CLI (`inventory`, `shadow`, `trees`, `compare`) and source/manifest scanners (`syntax`, `augment`). Depends on `xtask-domain`, never the reverse.
- `fsm-timer-scan-domain`: `#![no_std]` library with zero dependencies and no I/O. Owns the decisions of the FSM timer scan coverage check (#1163): the counter difference of a cancelling run over its setup-only run (`extra`), the rows a method reads (`scan`), the entry and row checks of one sample (`entered`, `scanned`) with the expected rows (`expected_rows`), and the counter that changed most between the 1,000 and the 2,000 timer runs (`compare`, `grown`). `xtask fsm-timer-scan-coverage` finds the measured methods in the syntax tree of `crates/fraktor-actor-kernel/src`, reads llvm-cov counters, and reports what these decisions return. `tools/lean/FsmTimerScan.lean` proves the decisions on the Aeneas extraction, and `tools/xtask/tests/fsm_timer_scan.rs` replays the command against them.

### Mandatory Architectural Invariant

The Shared selector core (`xtask-domain` `selection`, `graph`, `derive`, `evidence`) MUST NOT depend on Tool-only target modules (`release`, `merge_line`) or on `xtask`.
Changes to any Shared selector file route to `"both"` (Product + Tools CI), while isolated Tool-only targets route to `"tools"`.
This boundary is enforced by `tools/xtask/xtask-domain/Cargo.toml` (zero dependencies) and verified by `tools/xtask/xtask-domain/tests/selection_graph_test.rs`.

## Stage 1a Read-Only Commands

- `xtask inventory <rev>`: scans a Git revision for regular files and read/generate/register edges and emits a JSON inventory.
- `xtask shadow <pull_request|merge_group>`: reads `git diff --raw --no-abbrev -z --no-renames` from stdin and prints the selected route and obligations.
- `xtask trees <pull_request|merge_group> <base> <head>`: evaluates base and head inventories against Git history and augments missing edges before selecting obligations.
- `xtask compare <pull_request|merge_group> <base> <head>`: evaluates `trees` and verifies a candidate proposal matches the computed summary.

## Markdown Links

- `xtask md-links`: checks the relative Markdown links and images in the Markdown files that `git ls-files --cached --others --exclude-standard` lists from the repository root (#1124). It does not check links in raw HTML (`<a href>`, `<img src>`), code spans, code blocks, URIs with a scheme (`https:`, `mailto:`, `ftp:`, and so on), scheme-relative `//host` links, email autolinks, footnotes, or same-page `#anchor` links. A link starting with `/` resolves from the repository root. A Markdown symlink is not scanned when it points at a tracked Markdown file that is scanned itself; any other Markdown symlink is reported as `unchecked-symlink`. If a listed file cannot be inspected for a reason other than being deleted, the command fails. A link must resolve to a listed file or directory, a `*.ja.md` page must link `foo.ja.md` when it exists, and an English page must not link a `*.ja.md` page, except for the language switcher to its own counterpart. Each violation is printed as `<file>:<line>: <missing|ja-to-en|en-to-ja>: (<link>) <fix>`, and the command exits 1.
- `md-links-domain`: `#![no_std]` library with zero dependencies that holds the verdict (`verdict`). `tools/lean/MdLinks.lean` proves it, and `xtask/tests/md_links_mbt.rs` replays `specs/md_links.qnt` through the CLI.
- `xtask ledger-scala-cases read <file> [--require-heading] [--steps-per-character N]`: the ScalaTest cases of a Pekko Scala original, as the ledger counts them (#1183). It folds the verdicts of `lines` into cases. Prints `{"headings": [heading, ...], "cases": [[heading index | null, name], ...], "unreadable": null}`, each heading once and the index `null` for a case outside a heading block, or `{"headings": null, "cases": null, "unreadable": "<reason>"}` for a file the reader cannot account for in full: a declaration it does not read, a nested heading, a duplicate case, no case at all, a pass past the ledger's bound, a file that is not `.scala`, and with `--require-heading` a case outside a heading block. No ledger check uses it yet.
- `xtask ledger-scala-cases lines <file> [--steps-per-character N]`: what each line of a Pekko Scala original declares, as the ledger reads it (#1183): for each line read, the `}` it opens with, whether it opens a heading (with its terms and keyword) or a case (with its name), the binding it declares, and the braces it opens and closes. Reading stops at the first line it cannot read, with the reason (a declaration this parser does not read, or a pass past the bound). `read` folds this output into cases.
- `xtask ledger-scala-cases declarations <file> [--steps-per-character N]`: the ScalaTest declarations on each line of a Pekko Scala original, as the ledger reads them (#1183). Comments are removed, string literals blanked and triple-quoted strings replaced first. Prints `{"lines": [<count> | "exceeded", ...], "unreadable": null}`, or `{"lines": null, "unreadable": "<reason>"}` for a triple-quoted string the lexer cannot place. A line is `exceeded` when its scan would examine more than `N` characters per character of the line, and the file is unreadable when the triple-quote pass would examine more than `N` per character of the file (both `within_bound`). `N` is 8, the ledger's bound, unless given; the replay also reads with a bound of 1, under which the triple-quote pass stops on any file with a quote. The other passes read each character once, so the work on a file is linear in its length whatever the input.
- `ledger-scala-cases-domain`: `#![no_std]` library with zero dependencies and no I/O that holds the reader (`read_scala_cases`) and the line pass it folds (`line_verdicts`), their line and file rules (`line_unread`, `file_outcome`), the lexer, the declaration scan (`declaration_lines`) and its bound (`StepsPerCharacter`, `within_bound`), and a table of the code points where Rust's alphanumeric class is wider than Python's `\w`. `tools/lean/LedgerScalaCases.lean` proves the bound on the Aeneas extraction, `tests/ledger_scala_cases_declarations.rs` tests the scan, and `xtask/tests/ledger_scala_cases_mbt.rs`, `xtask/tests/ledger_scala_cases_lines_mbt.rs` and `xtask/tests/ledger_scala_cases_read_mbt.rs` replay `specs/ledger_scala_cases_declarations.qnt`, `specs/ledger_scala_cases_lines.qnt` and `specs/ledger_scala_cases_read.qnt` through the CLI.

## Veil Spec Registrations

- `xtask veil check`: reads the `veil` entry of each `quint-verify/<spec>.json` and the proof files directly under `tools/lean-veil/`, as `git ls-files --cached --others --exclude-standard` lists them (#1353). `"veil": {}` registers a Veil model check of the entry's `main` and `invariant`; `"veil": {"proof": "tools/lean-veil/<Name>.lean", "invariants": [...]}` also registers the kernel proofs of the proof file. `invalid-name` means a value the entry gives Quint is not a name (`[A-Za-z_][A-Za-z0-9_]*` for `main`, `invariant` and each of `invariants`; a `.qnt` path not starting with `-` for `spec`), so it could read as an option such as `--trust-smt`. This command only validates the registrations; it runs no Veil check. It prints `<file>: <model-check|prove>` for each checked entry, and `<file>: <invalid-name|invariants-without-proof|proof-without-invariants|proof-outside-dir|missing-proof|reserved-invariant>` or `<proof file>: unregistered` on stderr, and then exits 1. `scripts/check_fast_gates.sh` runs it on every diff.
- `xtask veil hourly`: writes `veil=true` or `veil=false` to `$GITHUB_OUTPUT`: whether this workflow run is the hourly Veil run of `main`, a `schedule` or `workflow_dispatch` event on exactly `refs/heads/main`. It compares `GITHUB_REF` and `GITHUB_EVENT_NAME` byte for byte, because GitHub's expression `==` ignores case and would admit `refs/heads/Main`. The decision is `veil-domain::hourly`.
- `veil-domain`: `#![no_std]` library with zero dependencies that holds the verdict (`verdict`). `tools/lean/VeilRegistration.lean` proves it, and `xtask/tests/veil_registration_mbt.rs` replays `specs/veil_registration.qnt` through the CLI.

## Wasm Runs

- `xtask wasm deps <artifacts.jsonl> <target>`: prints each directory of the rlibs that a `cargo build --message-format=json` wrote for `<target>`, once, and exits 1 when there is none. `tools/wasm-registration/replay.sh` passes them to `rustc` as `-L dependency=`, because cargo 1.100 writes dependency rlibs under `build/<package>/<hash>/out/` instead of `deps/`.
- `wasm-deps-domain`: `#![no_std]` library with zero dependencies beyond `alloc` that holds which files `deps` lists (`listed`: a `compiler-artifact` line, a name ending in `.rlib`, and the target as a whole path component), which of their directories it prints (`first`: each once), and whether the listing passes (`outcome`). `tools/lean/WasmDeps.lean` proves them, including that no two printed directories are equal and that none is lost, and `xtask/tests/wasm_deps_mbt.rs` replays `specs/wasm_deps.qnt` through the CLI.

## Spec Kinds

- `xtask spec-kind <root> [--list]`: checks the `// spec-kind: interface | boundary | impl` line of every `crates/*/specs/*.qnt` and `tools/*/specs/*.qnt` (#1191). An `interface` spec is rejected when a positive replay in `mbt-replays/` runs under `src/` or names a package that is not a library crate under `crates/`. A spec without the line is rejected. `--list` prints each spec's kind and each replay's host. See [docs/design/spec-kind.md](../../docs/design/spec-kind.md).
- `spec-kind-domain`: `#![no_std]` library with zero dependencies that holds the decisions. `tools/lean/SpecKind.lean` proves them, and `tests/spec_kind_mbt.rs` replays `specs/spec_kind.qnt` through the CLI.
