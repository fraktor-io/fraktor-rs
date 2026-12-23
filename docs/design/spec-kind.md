# Spec kinds and `xtask spec-kind`

Issue #1191, the first step of #1190. Every Quint spec says which contract it states. `xtask spec-kind` rejects a spec without a declared kind, and checks that an `interface` spec is replayed only through the public API. There is no lock and no exception list: every spec in the repository declares its kind.

```
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- spec-kind <repository root> [--list]
```

## 1. Kinds

A spec declares its kind in one comment line before its first `module` line:

```quint
// spec-kind: interface
module retry { ... }
```

| Kind | What the spec states |
|---|---|
| `interface` | Behaviour a user of the crates can rely on: the behaviour of a public item, including the contract of a port trait. Port traits are public extension points. |
| `boundary` | A contract of an internal module boundary, or the contract of a package that is not a library crate (a tool, the examples). |
| `impl` | A mechanism: state that represents a data structure or a schedule, and steps no caller triggers directly. |

Only an external replay through public API proves `interface`. An `interface` spec with any other replay claims more than it shows. In this step a `boundary` or `impl` spec admits every replay.

A spec without the line is rejected. A tool cannot tell from the text what a spec models, so the author declares the kind and the command checks that the replays earn it.

### 1.1 The Pekko source and the intended differences

Every new spec, and every existing spec that a change edits, states three things in the comment at the top of the file, after the kind line and before the model:

1. The Pekko v2.0.0 code it corresponds to, as file and lines at the commit in [`pekko-baseline.env`](../../tools/pekko-source/pekko-baseline.env).
2. What it changes on purpose, and why.
3. If Pekko has no counterpart for the spec or for a part of it, that it has none.

A replay shows that the code follows the model. It does not show that the model follows Pekko. A spec of a mechanism that Pekko does not have can pass every check, and nobody notices the difference unless the spec names it.

The statement is prose. It has no fixed format or tag. This example is modelled on `crates/actor/bundle/specs/scheduler_catch_up.qnt`:

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// How one turn of the system's driver catches the scheduler up after a clock jump.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:
// - `schedule` (:223-240) puts a task with a positive delay into a queue.
// - `checkQueue` (:284-305) moves the queued tasks into the wheel.
// - `nextTick` (:331-369) steps one bucket per pass, with no limit, on a thread of its own.
//
// Changed on purpose: a tick budget can limit the ticks of one turn. fraktor runs the
// scheduler inside the system's driver, and a host such as a browser main thread cannot
// preempt a long turn. Without a budget the turn steps every due tick, as Pekko does.
//
// Also changed on purpose: a turn moves an empty wheel to the clock in one step, where Pekko
// steps every empty bucket. Pekko's thread steps the wheel even when no task is scheduled.
// A turn with nothing scheduled does nothing here, so the wheel can fall far behind the
// clock, and stepping the empty buckets would run no task.
//
// The budget itself has no counterpart in Pekko.
module scheduler_catch_up { ... }
```

How far a spec may differ depends on its kind:

| Kind | Relation to Pekko |
|---|---|
| `interface` | Matches Pekko's public contract closely. Each difference also needs its record in [`docs/pekko-differences/`](../pekko-differences/README.md). |
| `boundary`, `impl` | May differ in detail, but stays close to Pekko's semantics. Where it differs, the comment says why. A difference needs the same record as for `interface` when a user can observe it or when it is on the list in [Managing `docs/pekko-differences/`](../guides/porting-and-design.md#8-managing-docspekko-differences). |

A spec of a tool, or of a module that Pekko does not have, states only that there is no counterpart. `crates/edge/kernel/specs/edge_frame_stream.qnt` does this.

Read and cite only the sources that the [clean-room policy](../guides/porting-and-design.md#9-clean-room-policy-no-gpl-family-code-or-dependencies) allows. Where Pekko calls the JDK, cite the line in Pekko that makes the call, never JDK source.

The independent reviewer opens the cited Pekko code next to the spec and checks that:

- the cited lines exist at the baseline commit and are the code that the spec models;
- every difference between the two is stated, with a reason that holds;
- a claim that Pekko has no counterpart is true;
- a difference that needs a record in `docs/pekko-differences/` has one.

A missing statement or an unstated difference is a review finding. No CI check covers this section, and `xtask spec-kind` reads only the kind line. Existing specs that no change edits are not rewritten.

## 2. Public surface

The public API is every `pub` item of a public library crate that appears in rustdoc. Such an item is declared `pub`, is reachable through `pub mod` paths from the crate root, and is not `#[doc(hidden)]`. Re-exports are forbidden in this repository, so no rule here depends on them.

Every library crate sets `publish = false` until the first release. Until then, every library crate under `crates/` counts as public. The examples package and the packages under `tools/` never do.

The command derives this from `cargo metadata --no-deps` for the root workspace, and from every other `Cargo.toml` in the repository (the `tools/` workspaces) for the crate names a replay may import. No configuration file lists crates. A package is a library crate when its manifest is `crates/<name>/Cargo.toml`, it is in the root workspace, and it has a library target. Every other package is another package.

For an external replay, `rustc` already rejects any item that is not `pub` and reachable. So for such a replay the command checks which package each named item belongs to.

Not checked yet, and added by the next step of #1191: items that rustdoc hides (`#[doc(hidden)]`) or that the `test-support` feature gates, the module files a replay pulls in through `mod` and `#[path]`, path roots written as `::name`, `use name as alias` or `extern crate name`, and a `boundary` or `impl` spec whose replay proves `interface`. The `publish` key is added by #1193.

## 3. Rules

The command reads the positive replays of `mbt-replays/*.json`.

| Fact | How the command reads it |
|---|---|
| Host | `in-crate` when a directory on the repository-relative `source` path is `src` (at any depth, a `tests` directory below it included). `external` otherwise. |
| Packages a replay names | Its `target_crate`, plus every package of the repository whose crate name the source uses as a path root, `name::` not preceded by an identifier character or `:`. |
| Surface of a replay | Public when every package it names is a library crate under `crates/`, internal as soon as one is not. |

| Code | Rejects |
|---|---|
| `INTERFACE_REPLAY_IN_CRATE` | An `interface` spec with a positive replay that runs in-crate. When the replay also names another package, only this code is reported. |
| `INTERFACE_REPLAY_OFF_SURFACE` | An `interface` spec with an external replay that names a tool or the examples package. The line ends with `names <package>`. |
| `KIND_UNDECLARED` | A spec without a `// spec-kind:` line before its first `module` line. |
| `SPEC_KIND_INPUT` | An input the command cannot read: an unknown kind, two header lines, an unreadable registry, replay source or manifest, or a failed `cargo metadata`. |

Each finding is printed on stderr as `[CODE] <path>: <detail>`, followed by one `  fix: <hint>` line. The command exits 1 when it prints a finding and 0 otherwise. No hint offers a weaker kind as a way out: a weaker header that hides an in-crate replay is the exception list this command exists to forbid. A `boundary` or `impl` spec admits every replay in this step. The reach of in-crate replays (#1195) and the other rules of #1190 come in later steps.

A downgrade is not caught by this command. An `interface` spec whose replays are all in-crate, relabelled `impl`, passes: nothing on the tree proves what its text states. Review of the header line is the check for that case, and the header PR records each decision with its citation in its description. fraktor-io/fraktor-rs#1481 adds a mechanical check (a comparison of headers with the merge base). Until it lands, this written rule stands in for that check: no replay-move slice (section 3.2, step 2) changes a `// spec-kind:` line, except for the new `impl` spec of a section 3.3 split.

`--list` prints each spec with its declared kind (`undeclared` when it has none). Under each spec it prints one line per positive replay with its host and the packages it names that are not library crates (`-` when there are none).

### 3.1 How the existing specs got their kinds

The headers of the specs that predate the command were derived by a tool step from the inventory of the analysis behind #1190 (a per-file table with one content class per spec). A class maps to a kind:

| Inventory class | Kind |
|---|---|
| public contract (read, unread, or a port adaptor) | `interface` |
| internal module contract | `boundary` |
| mechanism | `impl` |
| a file that mixes a contract and a mechanism | `interface` when its text states the contract of a `pub` item; otherwise `impl` until the owner decides, since its text does both |
| repository tooling | `boundary` |
| no positive replay | `impl` |
| any class, when a replay proves `interface` | `interface` |
| companion file that only instantiates another file's model | the kind of that file |

A spec newer than the inventory takes the kind its replays prove. The 8 example specs model programs of the examples package, which is never public API, so they are `boundary`. A spec that states a public contract stays `interface` even when its replay runs inside the crate: relabelling it to pass the command would be an exception under another name. The result is 284 `interface`, 34 `boundary` and 49 `impl` specs (this spec included).

### 3.2 Order of landing

`interface` specs whose positive replays do not prove the kind are reported. With the reader of this step that is 85 `INTERFACE_REPLAY_IN_CRATE` findings (replays under `src/`) and 1 `INTERFACE_REPLAY_OFF_SURFACE` finding (through `no-std-reentry-verify`) on 69 specs. The next step's reader finds more: replays through hidden items and helper modules. There is no allow list and no temporary acceptance of them. The work lands in this order:

1. The declarations: every spec gets its header with its true kind.
2. The replay moves: each of those replays moves to an external test crate, so that it names only public items. The moves are grouped by crate and module into slices of at most 8 points each. A slice whose model the public API cannot drive follows section 3.3.
3. The command, with its test that runs it on the repository, once it reports nothing.

### 3.3 When the public API cannot drive the model

A replay that has to move may drive steps of its model through items that are not public: the executor (`Executor::lend`), an actor cell's state, a stage's private fields, a restricted constructor, or `test_support`. The slice that moves it does this, in order, and stops at the first step that works:

1. Drive the step through public API. Most steps have a public trigger: a message, a public method, or a public setting that the restricted item stands in for. Replace the restricted call with that trigger.
2. When the step has no public trigger, check what the spec states. A model step no caller can trigger is mechanism, not contract. Split the spec in the same slice: the contract (the steps a user triggers and what a user observes) stays in the `interface` spec with an external replay, and the mechanism moves to a new `impl` spec, whose header and text state only the mechanism and which keeps the in-crate replay. The new spec names its own Pekko source and intended differences (section 1.1). The split is reviewed as part of the slice; a split whose `interface` part loses a step a user can observe is a relabel and is rejected.
3. When the contract itself needs an item that is not public, the slice stops and asks the owner. The answer is either a new public item that Pekko v2.0.0 has as public API, added with its own test, or a change to the spec's contract. Never a `#[doc(hidden)]` or `test-support` item, a test-only constructor, or a weaker header. The first two are not public API even when `rustc` accepts them from an external test crate, and the reader of the next step reports them as in-crate (section 2). The repository forbids the third, and the fourth is an exception under another name.

The header is the line after a first SPDX or editor-mode line, otherwise the first line. Line references to a spec in tracked documents moved down by one, except commit-pinned links.

## 4. What is proved and what is tested

| Part | Verified by |
|---|---|
| `package_surface`, `replay_surface`, `replay_verdict`, `header_verdict`, `hint` in `tools/xtask/spec-kind-domain` | Lean 4 over the Aeneas extraction (`tools/lean/tooling/SpecKind.lean`), the Quint model, and the replay |
| Reading the header lines of `.qnt` files, and walking `crates/*/specs` and `tools/*/specs` | Tested only: the replay, `spec_kind_reads_headers_and_kinds`, `spec_kind_reads_tools_specs_and_rejects_bad_inputs` |
| Reading `mbt-replays/` (positive registrations only), `cargo metadata` and the other manifests | Tested only: the replay (a tool in its own workspace), `spec_kind_names_a_tool_outside_the_root_workspace`, `spec_kind_skips_negative_registrations` |
| The crate names a replay source roots a path at | Tested only: the replay (a non-library package arrives only by `use`) |
| The host | Tested only: the replay writes in-crate sources directly in `src/`, two directories down and in `src/tests/` |

Every decision taken on the facts the readers yield is in the domain crate and proved. The readers are adaptor code, which is exemption category 3 of [the Lean guide](../guides/lean-aeneas.md#changes-exempt-from-lean-verification). The command does not call the `quint` CLI, because the fast gates do not install it.

A `target_crate` the command does not recognise counts as another package. A crate name in a source that is no package of the repository (`std`, `tokio`) names nothing.

| Lean theorem | Statement | Quint |
|---|---|---|
| `interface_needs_black_box` | `replay_verdict .Interface h s = ok .Allowed ↔ h = .External ∧ s = .Public` | `interfaceNeedsExternal`, `interfaceNeedsLibraries` |
| `weaker_kinds_admit_all` | `replay_verdict k h s = ok .Allowed` for `k ≠ .Interface` | `replayFindingsEarned` |
| `library_crate_public` | `package_surface` maps a library crate to `Public` and another package to `Internal` | `surface` |
| `replay_surface_spec`, `one_internal_item_denies_interface` | The surface is `Internal` exactly when one item is, and one such item rejects an external interface replay | `surface`, `interfaceNeedsLibraries` |
| `undeclared_rejected` | A spec passes the header check exactly when it declares a kind | `everySpecDeclared` |
| `hint_total` | `Allowed` has no hint, and every rejection has one | every code has a `fix:` line |

## 5. Quint model and replay

`tools/xtask/specs/spec_kind.qnt` declares `// spec-kind: boundary`: it models a tool, which is not a library crate. The repository starts with two specs that declare `impl`.

| Quint | Rust |
|---|---|
| `specs` (`absent`, `none` or a kind per path) | The `.qnt` files and their `// spec-kind:` lines, read by `spec_kind::specs` |
| `replays` (`spec`, `host`, `extra`): a replay names `lib-a` and at most one more package | `mbt-replays/*.json` (`spec`, `source`, `target_crate`) and the crates the source uses, read by `spec_kind::replays` |
| `LIBRARIES` | The packages under `crates/` with a library target in `cargo metadata` |
| `surface`, `replayCode` | `package_surface`, `replay_surface`, `replay_verdict` |
| `found` (header part) | `header_verdict` |
| `violations`, `passes` | The `[CODE] <path>:` lines on stderr and the exit code |
| `addSpec`, `annotate`, `addReplay` | Writing a spec file, its header (`none` deletes it), and a positive registration with its source |

`tools/xtask/tests/spec_kind_mbt.rs` writes each trace state as a repository in its own directory. Each repository holds a Cargo workspace (`crates/lib-a`, `crates/lib-b`, `examples`), a tool in its own workspace (`tools/demo-tool`), the specs, and the registrations and their sources. Every registration has `target_crate` `lib-a`, and its source names the replay's other package by `use` only. The test then runs the real binary on it and compares the passing flag and the set of `(code, path)` pairs with the model at every step. `spec_kind_traces_cover_every_verdict` fails when a `Verdict` variant is never replayed.

The traces are generated by `tools/xtask/examples/spec_kind_trace.rs`, which runs the pinned `quint test` on the model and on three mutants (`--check` compares instead of writing). Each negative control asserts the run, the step and the report entry only the command has:

| Negative control | Mutant of the model | First divergence |
|---|---|---|
| `interface_accepts_in_crate` | An interface spec admits an in-crate replay | `inCrateInterfaceTest[2]`: `INTERFACE_REPLAY_IN_CRATE crates/lib-a/specs/a.qnt` |
| `interface_accepts_non_library` | Every replay is public | `examplesInterfaceTest[2]`: `INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/b.qnt` |
| `undeclared_accepted` | A spec without a header passes | `undeclaredTest[1]`: `KIND_UNDECLARED crates/lib-b/specs/c.qnt` |

Bounds: three spec paths, four packages (two library crates, the examples, a tool), both hosts and all three kinds. A replay names `lib-a` plus at most one other package, which keeps Apalache within budget: a set of packages per replay took over 110 s at 4 steps. `quint-verify/spec_kind.json` sets 6 steps (8 in a full run). Measured locally on a shared machine: Apalache takes 14 s at 6 steps and 28 s at 8 steps, and `quint run` with 5,000 samples of 10 steps finds no violation.
