<!-- SPDX-License-Identifier: Apache-2.0 -->
# tools/xtask

English | [日本語](README.ja.md)

Isolated CI tooling workspace for `#767` (Stage 1a, read-only and non-switching).
This workspace does not modify `.github/workflows/` and does not switch live CI routing.

## Crate Boundary

- `xtask-domain`: `#![no_std]` library with zero external dependencies. Owns the Shared selector core (`selection`, `graph`, `derive`, `evidence` identity binding).
- `xtask`: read-only CLI (`inventory`, `shadow`, `trees`, `compare`) and source/manifest scanners (`syntax`, `augment`). Depends on `xtask-domain`, never the reverse.
- `bypass-merge-domain`: `#![no_std]` library with zero dependencies and no I/O. Owns the pure decisions of the safe bypass merge (#1074): admission (`judge`), the merge queue guard (`guard`), batch aggregation (`tally`, `plan`), the target lifecycle (`next`), and the non-empty, unique, bounded `Batch`. The shell reads GitHub, builds these facts, and acts on the returned values. The domain never depends on the shell. `tools/lean/BypassMerge.lean` proves the decisions on the Aeneas extraction, and `tools/xtask/tests/bypass_merge_domain.rs` tests them.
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
- `xtask ledger-scala-cases lines <file> [--steps-per-character N]`: what each line of a Pekko Scala original declares, as the ledger reads it (#1183): for each line read, the `}` it opens with, whether it opens a heading (with its terms and keyword) or a case (with its name), the binding it declares, and the braces it opens and closes. Reading stops at the first line it cannot read, with the reason (a declaration this parser does not read, or a pass past the bound). This output is the input of the reader that folds the lines into cases; no ledger check uses it yet.
- `xtask ledger-scala-cases declarations <file> [--steps-per-character N]`: the ScalaTest declarations on each line of a Pekko Scala original, as the ledger reads them (#1183). Comments are removed, string literals blanked and triple-quoted strings replaced first. Prints `{"lines": [<count> | "exceeded", ...], "unreadable": null}`, or `{"lines": null, "unreadable": "<reason>"}` for a triple-quoted string the lexer cannot place. A line is `exceeded` when its scan would examine more than `N` characters per character of the line, and the file is unreadable when the triple-quote pass would examine more than `N` per character of the file (both `within_bound`). `N` is 8, the ledger's bound, unless given; the replay also reads with a bound of 1, under which the triple-quote pass stops on any file with a quote. The other passes read each character once, so the work on a file is linear in its length whatever the input.
- `ledger-scala-cases-domain`: `#![no_std]` library with zero dependencies and no I/O that holds the line pass (`line_verdicts`), its line rule (`line_unread`), the lexer, the declaration scan (`declaration_lines`) and its bound (`StepsPerCharacter`, `within_bound`), and a table of the code points where Rust's alphanumeric class is wider than Python's `\w`. `tools/lean/LedgerScalaCases.lean` proves the bound on the Aeneas extraction, `tests/ledger_scala_cases_declarations.rs` tests the scan, and `xtask/tests/ledger_scala_cases_mbt.rs` replays `specs/ledger_scala_cases_declarations.qnt` through the CLI.
