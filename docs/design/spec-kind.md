# Spec kinds and `xtask spec-kind`

Issues #1191 and #2745, two steps of #1190. Every Quint spec says which contract it states. `xtask spec-kind` rejects a spec without a declared kind and finds the specs that mix what a user can see with internals. The kind itself has no exception list. A spec that declares its kind and is not separated yet may stay on a list until it is (section 5).

```
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- spec-kind <repository root> [--list]
```

`scripts/check_fast_gates.sh` runs the command on every diff, and `xtask check-workflows` fails when it no longer does.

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

Only an external replay through public API proves `interface`. An `interface` spec with any other replay claims more than it shows. A `boundary` or `impl` spec admits every replay. It belongs to a contract instead: a `boundary` spec states one, and an `impl` spec keeps one (section 4).

A spec without the line is rejected. A tool cannot tell from the text what a spec models, so the author declares the kind and the command checks that the replays earn it.

### 1.1 The Pekko source and the intended differences

Every new spec, and every existing spec that a change edits, states three things in the comment at the top of the file, after the kind line and before the model:

1. The Pekko v2.0.0 code it corresponds to, as file and lines at the commit in [`pekko-baseline.env`](../../tools/pekko-source/pekko-baseline.env).
2. What it changes on purpose, and why.
3. If Pekko has no counterpart for the spec or for a part of it, that it has none.

A replay shows that the code follows the model. It does not show that the model follows Pekko. A spec of a mechanism that Pekko does not have can pass every check, and nobody notices the difference unless the spec names it.

The statement is prose. It has no fixed format or tag, except for the `CAUTION` of an `interface` spec, described below. This example is modelled on `crates/actor/kernel/specs/impl/scheduler_catch_up_impl.qnt`:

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
| `interface` | Matches Pekko's public contract closely. Each difference needs the approval of the owner, a `CAUTION` note, and its record in [`docs/pekko-differences/`](../pekko-differences/README.md). |
| `boundary`, `impl` | May differ in detail, but stays close to Pekko's semantics. Where it differs, the comment says why. A difference needs the same record as for `interface` when a user can observe it or when it is on the list in [Managing `docs/pekko-differences/`](../guides/porting-and-design.md#8-managing-docspekko-differences). |

The note in an `interface` spec says `CAUTION` and what differs, in English, and cites the approval in the same paragraph as `(YYYY-MM-DD, #<issue>)`, never with an internal item or tracking ID. The command checks only the form of the citation.

A spec of a tool, or of a module that Pekko does not have, states only that there is no counterpart. `crates/edge/kernel/specs/interface/edge_frame_stream_contract.qnt` does this.

Read and cite only the sources that the [clean-room policy](../guides/porting-and-design.md#9-clean-room-policy-no-gpl-family-code-or-dependencies) allows. Where Pekko calls the JDK, cite the line in Pekko that makes the call, never JDK source.

The independent reviewer opens the cited Pekko code next to the spec and checks that:

- the cited lines exist at the baseline commit and are the code that the spec models;
- every difference between the two is stated, with a reason that holds;
- a claim that Pekko has no counterpart is true;
- a difference that needs a record in `docs/pekko-differences/` has one;
- the owner gave the approval that a `CAUTION` cites, and gave it for this difference.

A missing statement or an unstated difference is a review finding. `xtask spec-kind` sees only whether an `interface` spec cites a line of a Pekko file at all (`NO_PEKKO_LINES`), and whether its `CAUTION` cites an approval (`CAUTION_NOT_APPROVED`). Existing specs that no change edits are not rewritten.

## 2. Public surface

The public API is every `pub` item of a public library crate that appears in rustdoc. Such an item is declared `pub`, is reachable through `pub mod` paths from the crate root, and is not `#[doc(hidden)]`. Re-exports are forbidden in this repository, so no rule here depends on them.

Every library crate sets `publish = false` until the first release. Until then, every library crate under `crates/` counts as public. The examples package and the packages under `tools/` never do.

The command derives this from `cargo metadata --no-deps` for the root workspace, and from every other `Cargo.toml` in the repository (the `tools/` workspaces) for the crate names a replay may import. No configuration file lists crates. A package is a library crate when its manifest is `crates/<name>/Cargo.toml`, it is in the root workspace, and it has a library target. Every other package is another package.

For an external replay, `rustc` already rejects any item that is not `pub` and reachable. So for such a replay the command checks which package each named item belongs to, and whether the source uses `test_support`.

The command looks for fixed words in the source file of the replay. It does not see an item that `#[doc(hidden)]` hides under another name, what a helper module behind `mod` or `#[path]` uses, or a path root written as `::name`, `use name as alias` or `extern crate name`. It does not report a `boundary` or `impl` spec whose replay proves `interface`. Review covers these cases.

## 3. Rules

The command judges every `.qnt` file under `crates/` that git tracks or would add. A `.qnt` file there that does not lie under a `specs/` directory is an error, because no other check would find it. Two groups of specs only declare their kind: the specs of the tools (`tools/*/specs/**/*.qnt`), and the specs whose positive replays all lie in `examples/`. A spec without a replay is left to the MBT gate, which rejects it (`UNREGISTERED_QNT`).

The command reads the positive replays of `mbt-replays/*.json` and the registered invariants of `quint-verify/*.json`.

| Fact | How the command reads it |
|---|---|
| Host | `in-crate` when a directory on the repository-relative `source` path is `src` (at any depth, a `tests` directory below it included). `external` otherwise. |
| Packages a replay names | Its `target_crate`, plus every package of the repository whose crate name the source uses as a path root, `name::` not preceded by an identifier character or `:`. |
| Surface of a replay | Public when every package it names is a library crate under `crates/`, internal as soon as one is not. |
| Hidden items of a replay | The word `test_support` in its source, outside comments. |
| State of a spec | The fields of the type `Observation` when the spec has a module of rules (section 4.1) and that type. Otherwise every variable, with the fields of a record in place of the variable. |
| State a replay names | Every word of its source outside comments. A name counts in its own spelling and in snake case. |
| Approval of a `CAUTION` | `(YYYY-MM-DD, #<issue>)` with a real day and a number, behind the whole word and before the next `CAUTION` or the next empty line. A line break counts as a space. |

| Code | Kind | Found when | Counts as |
|---|---|---|---|
| `INTERFACE_REPLAY_IN_CRATE` | `interface` | A positive replay runs in-crate. When the replay also names another package, only this code is reported. | certain |
| `INTERFACE_REPLAY_OFF_SURFACE` | `interface` | An external replay names a tool or the examples package. The line ends with `names <package>`. | certain |
| `HIDDEN_ITEM` | `interface` | A positive replay uses `test_support`. | certain |
| `NO_CONTRACT_FORM` | `boundary` | The spec states no contract in the form of section 4.1, or nothing checks it. | certain |
| `NO_CONTRACT_ABOVE` | `impl` | The model is not tied to a contract (section 4.2). | certain |
| `STATE_NOT_SEEN` | `interface` | No positive replay names a part of the state. | hint |
| `NO_PEKKO_LINES` | `interface` | The spec cites no line of a Pekko file. Pekko has no edge module, so `crates/edge/` is exempt. | hint |
| `CAUTION_NOT_APPROVED` | `interface` | The spec says `CAUTION` and cites no approval of the owner for it (section 1.1). | error |
| `KIND_UNDECLARED` | any | No `// spec-kind:` line comes before the first `module` line. | error |
| `SPEC_KIND_INPUT` | any | The command cannot read an input: an unknown kind, two header lines, a broken line of the list, an unreadable registry, replay source or manifest, or a failed `cargo metadata`. | error |

An error stops every spec. A certain finding stops a spec that has no row in the list. A hint goes by names alone and is often wrong, so it stops no new spec. Section 5 has the rules of the list.

Each finding that stops a spec is printed on stderr as `[CODE] <path>: <detail>`, followed by one `  fix: <hint>` line. The command exits 1 when it prints one and 0 otherwise. A header that it cannot read does not stop it, so one run names all of them.

No hint offers a weaker kind as a way out, and a weaker kind is none. A spec relabelled `impl` has to keep a contract, and one relabelled `boundary` has to state one, so it needs a row as before. For a spec of a tool the command reads only the header, and review covers a relabelled one.

`--list` prints each spec with its declared kind (`undeclared` when it has none) and its codes (`-` when it has none). Under each spec it prints one line per positive replay with its host and the packages it names that are not library crates (`-` when there are none).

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

### 3.2 Moving a replay out of the crate

A spec with `INTERFACE_REPLAY_IN_CRATE` or `INTERFACE_REPLAY_OFF_SURFACE` loses the finding when the replay moves to an external test crate and names only public items. The fix or the feature that touches the spec moves the replay as well (section 5). When the public API cannot drive the model, section 3.3 applies.

### 3.3 When the public API cannot drive the model

A replay that has to move may drive steps of its model through items that are not public: the executor (`Executor::lend`), an actor cell's state, a stage's private fields, a restricted constructor, or `test_support`. The change that moves it does this, in order, and stops at the first step that works:

1. Drive the step through public API. Most steps have a public trigger: a message, a public method, or a public setting that the restricted item stands in for. Replace the restricted call with that trigger.
2. When the step has no public trigger, check what the spec states. A model step no caller can trigger is mechanism, not contract. Split the spec in the same change: the contract (the steps a user triggers and what a user observes) stays in the `interface` spec with an external replay, and the mechanism moves to a new `impl` spec, whose header and text state only the mechanism and which keeps the in-crate replay. The new spec names its own Pekko source and intended differences (section 1.1) and is tied to the contract it keeps (section 4.2). Review rejects a split whose `interface` part loses a step a user can observe.
3. When the contract itself needs an item that is not public, the change stops and asks the owner. The answer is either a new public item that Pekko v2.0.0 has as public API, added with its own test, or a change to the spec's contract. Never a `#[doc(hidden)]` or `test-support` item, a test-only constructor, or a weaker header. The first two are not public API even when `rustc` accepts them from an external test crate. The repository forbids the third, and the fourth is an exception under another name.

The header is the line after a first SPDX or editor-mode line, otherwise the first line. Line references to a spec in tracked documents moved down by one, except commit-pinned links.

## 4. Contracts

The command looks for fixed one-line forms and resolves no names. A contract that is written another way is not found. Whether a model keeps its contract is quint's part (section 4.3).

### 4.1 The contract

```quint
// spec-kind: boundary
module message_queue_rules {
  type Contract = { arrival: int -> int, accepted: int, left: int, closed: bool, outOfOrder: bool }

  pure def fresh(messages: Set[int]): Contract = ...
  pure def enqueue(c: Contract, m: int): Contract = ...
  // `m` leaves the queue as the message number `place`.
  pure def leave(c: Contract, m: int, place: int): Contract =
    { ...c, left: c.left + 1, outOfOrder: c.outOfOrder or c.arrival.get(m) != place }

  pure def contractHolds(c: Contract): bool =
    and { not(c.outOfOrder), c.closed implies c.left == c.accepted }
}
```

The command asks for three things:

1. A module `<x>_rules` without `var`, `action` and `run`.
2. A `pure def contractHolds(...)` in it that uses its first argument. One that is always true promises nothing.
3. Something that checks the contract. A file of rules alone needs an `impl` spec that is tied to it. A `boundary` spec that takes steps of its own joins `contractHolds(...)`, or a `val contractKept = contractHolds(...)`, to the invariant that `quint-verify/` registers.

Two more things are good practice, and the command does not check them:

- Give the rules a file of their own. The MBT gate treats it as a library, so it needs no registration and no replay ([MBT definition and gate](mbt-definition-and-gate.md)).
- Keep the contract state in maps of a fixed size, numbers and flags. A list or a set that grows makes `quint verify` slow. Record a broken promise in a flag, so that the last state of a run still shows it.

### 4.2 The tie of an internal model

```quint
// spec-kind: impl
module unbounded_queue {
  import message_queue_rules as contract from "./message_queue_rules"

  var s: State
  var seen: contract::Contract

  action enqueue(m: int): bool = all { s' = ..., seen' = contract::enqueue(seen, m) }

  invariant contractKept = contract::contractHolds(seen)
  val invariant = and { contractKept, ... }
}
```

1. One line `import <x>_rules as contract from "<file>"`. The file is an `interface` or a `boundary` spec with the rules of section 4.1.
2. One variable of the type `contract::Contract` in the module that holds the model's own state. It is a variable of its own, because quint then rejects an action that does not say what becomes of it. It does not notice a forgotten field of a record.
3. One line `invariant contractKept = contract::contractHolds(<variable>, ...)`. Quint 0.35.0 checks an `invariant` after every step of `quint run`, and a `val` only where it is named.
4. The invariant that `quint-verify/` registers joins `contractKept`, as a term of `and { ... }`, `all { ... }` or `... and ...`.
5. Every other module of the file takes the model with `import <model>.*`. Only the registered main module may give it a name, and its invariant then joins `<name>::contractKept`. Quint does not check `contractKept` of a model that is imported under a name.

Tie a model to the nearest contract: the one of the trait it implements, or of the boundary it lies behind. A second module that repeats the model's steps next to the contract does not count. The replay drives the original, so nobody would notice a step that the copy leaves out.

A contract makes `quint verify` slower, and the form decides by how much. Let each action say in one line what can be seen from outside, and let a step that shows nothing keep the variable as it is. Name every state between two contract calls with a `val`. In `unbounded_queue`, calls inside the arguments of other calls took 3.6 times the instructions of the model without a contract, and named states took 1.3 times (7 steps, quint 0.35.0).

### 4.3 What checks a contract

| Check | When it looks at the contract |
|---|---|
| A replay by `quint run` | After every step of every trace |
| A replay by `quint test` | Only where a `run` expects the invariant. `quint test` ignores a declared `invariant` |
| A replay of a frozen fixture | Never |
| Apalache and the `quint` job | In every state that `step` reaches within the bounds |

So end each positive `run` with `.expect(... invariant)`. None of these checks shows that the contract names every promise, that a promise is strong enough, or that a step tells the contract what really happens in it. Review reads those lines.

A broken version of a model often breaks the contract as well, and quint then stops before the implementation can refuse the trace. A test that writes a broken copy therefore copies the contract file too, and turns `invariant` into `val` in the copy.

## 5. The list

`docs/verification/spec-separation.lock` names the specs of `crates/` that are not separated yet, one in each line and sorted by path:

```
crates/actor/kernel/specs/impl/boundary_turn_impl.qnt
crates/actor/bundle/specs/new_model.qnt  # <the reason>
```

The file lies beside the registrations of `quint verify`. A change under `tools/xtask/` would make every fix that deletes a row check the whole workspace.

The list only shrinks for the specs that `main` has. The fix or the feature that touches a listed spec separates it and deletes the row. No pull request only separates specs.

| Rule | Code |
|---|---|
| A spec with a certain finding has a row. | the code of the finding |
| No row excuses an error. | the code of the error |
| A row stands for a finding. It goes when the spec is gone or has no finding left. | `ROW_UNUSED` |
| It goes only then. A hint is enough to keep it. | `ROW_REMOVED` |
| A spec that the base has without a row gets none. | `ROW_ADDED` |
| A new row has a reason, and a row keeps the reason it has. | `REASON_MISSING` |
| Every line is `<path>` or `<path>  # <reason>`, sorted, once for each path. An empty or malformed reason is an error. | `SPEC_KIND_INPUT` |
| The file stays once the base has it, with or without rows. | `LIST_GONE` |

The base is the commit that `xtask mbt-replay-policy` compares with: the first parent of the merge commit in a pull request, `MBT_BASE_SHA` in the merge queue, and the merge base with `main` on a developer's machine. In CI, a missing base is an error. A base without the list has nothing to compare, which happens once.

### 5.1 When a new spec may get a row

A new spec is separated from the start. It may get a row with a reason in these cases only:

- The spec comes with an urgent bug fix.
- Another open pull request is changing the contract. The reason names it.
- `quint verify` does not fit its time limit with the contract. The reason gives the measured time. Do not lower the number of steps instead.
- A listed spec has moved. The reason is `moved from <old path>`, and the old row goes.

Everything else is no reason. "There is no contract yet" is none: write the contract. A difference from Pekko is none either: it goes to the owner. The command checks that a reason is there and prints it. Review decides whether it is one of these cases.

### 5.2 What a run prints

Every run prints these lines on stderr. A line with nothing to say is left out.

- For each row, `warning[unseparated-spec]: <path>: <codes>`.
- The number of rows: with a certain finding, with hints only, and with a reason.
- The number of lasting differences from Pekko that a user can see. These are the entries of [`docs/pekko-differences/`](../pekko-differences/README.md) that are not open and do not say `api_visible: false`.
- The new rows with their reasons.
- The listed specs that this tree changes and leaves on the list. Comments and imports are no change.
- The new internal specs with their length.

All but the first begin with `warning[spec-kind]`, and in GitHub Actions they are `::warning::` annotations as well. When no row is left, the run asks to delete the list together with its rules (`warning[empty-spec-separation-lock]`).

## 6. What is proved and what is tested

| Part | Verified by |
|---|---|
| The functions of `tools/xtask/spec-kind-domain` | Lean 4 over the Aeneas extraction (`tools/lean/tooling/SpecKind.lean`), the Quint models, and their replays |
| Which files are judged, and their header lines | Tested only: the replays, `every_spec_of_a_crate_is_judged`, `spec_kind_reads_headers_and_kinds`, `spec_kind_reads_the_header_of_a_tool`, `spec_kind_fails_closed_on_a_missing_input` |
| Reading `mbt-replays/` (positive registrations only), `cargo metadata` and the other manifests | Tested only: the replays (a tool in its own workspace), `spec_kind_names_a_tool_outside_the_root_workspace`, `spec_kind_skips_negative_registrations` |
| The crate names a replay source roots a path at | Tested only: the replays (a non-library package arrives only by `use`) |
| The host | Tested only: the replay of `spec_kind.qnt` writes in-crate sources directly in `src/`, two directories down and in `src/tests/` |
| What an API spec and its replay show | Tested only: `an_api_spec_shows_what_no_user_can_see`, `an_internal_spec_has_no_further_duty` |
| The forms of section 4 | Tested only: `a_boundary_spec_checks_its_contract`, `a_contract_that_promises_nothing_ties_no_model`, `a_model_may_keep_its_contract_in_these_forms`, `a_model_that_is_not_tied_says_which_piece_is_missing` |
| The lines of the list, and the base | Tested only: the replay of `spec_separation.qnt`, `every_line_of_the_list_is_a_path_or_a_path_with_a_reason`, `ci_needs_a_base_to_compare_the_list_with` |
| What a run prints | Tested only: the replay of `spec_separation.qnt` (the rows), `a_run_prints_every_row_and_the_totals`, `a_change_of_a_listed_spec_is_named`, `an_empty_list_asks_to_be_deleted_with_its_rules` |

Every decision on one spec and its row is in the domain crate and proved. That the file of the list stays (`LIST_GONE`) is one condition in the command, which the model and its replay cover. The readers are adaptor code, which is exemption category 3 of [the Lean guide](../guides/lean-aeneas.md#changes-exempt-from-lean-verification). The command does not call the `quint` CLI, because the fast gates do not install it.

A `target_crate` the command does not recognise counts as another package. A crate name in a source that is no package of the repository (`std`, `tokio`) names nothing.

| Lean theorem | Statement | Quint |
|---|---|---|
| `interface_needs_black_box` | `replay_verdict .Interface h s = ok .Allowed ↔ h = .External ∧ s = .Public` | `interfaceNeedsExternal`, `interfaceNeedsLibraries` |
| `weaker_kinds_admit_all` | `replay_verdict k h s = ok .Allowed` for `k ≠ .Interface` | `replayFindingsEarned` |
| `library_crate_public` | `package_surface` maps a library crate to `Public` and another package to `Internal` | `surface` |
| `replay_surface_spec`, `one_internal_item_denies_interface` | The surface is `Internal` exactly when one item is, and one such item rejects an external interface replay | `surface`, `interfaceNeedsLibraries` |
| `undeclared_rejected` | A spec passes the header check exactly when it declares a kind | `everySpecDeclared` |
| `hint_total` | `Allowed` has no hint, and every rejection has one | every code has a `fix:` line |
| `sign_counts_by_kind` | A missing contract counts against `boundary` and `impl` only, every other sign against `interface` only | the kind of each shape in `SHAPES` |
| `finding_weights`, `spec_weight_spec` | Every finding is an error, certain, a hint or nothing, and a spec weighs as much as its heaviest finding | `ERRORS`, `certain`, `HINTS` |
| `judged_by_the_rule` | For every list of findings, every row and every base, a spec passes exactly when it satisfies the rules of section 5 (`Passes`) | every invariant, for one change |
| `no_row_for_a_spec_of_the_base` | A spec that the base has without a row does not pass with one | `noRowForASpecOfMain` |
| `certain_finding_needs_a_row` | A spec with a certain finding does not pass without a row | `certainNeedsARow` |
| `row_without_a_finding_fails` | A row does not pass when its spec is gone or has no finding left | `everyRowStandsForAFinding` |

## 7. Quint models and replays

Both models declare `// spec-kind: boundary`: they model a tool, which is not a library crate.

### 7.1 Kinds and replays

In `tools/xtask/specs/spec_kind.qnt` the repository starts with two specs that declare `impl`.

| Quint | Rust |
|---|---|
| `specs` (`absent`, `none` or a kind per path) | The `.qnt` files and their `// spec-kind:` lines, read by `spec_kind::specs` |
| `replays` (`spec`, `host`, `extra`): a replay names `lib-a` and at most one more package | `mbt-replays/*.json` (`spec`, `source`, `target_crate`) and the crates the source uses, read by `spec_kind::replays` |
| `LIBRARIES` | The packages under `crates/` with a library target in `cargo metadata` |
| `surface`, `replayCode` | `package_surface`, `replay_surface`, `replay_verdict` |
| `found` (header part) | `header_verdict` |
| `violations`, `passes` | The `[CODE] <path>:` lines on stderr and the exit code |
| `addSpec`, `annotate`, `addReplay` | Writing a spec file, its header (`none` deletes it), and a positive registration with its source |

`tools/xtask/tests/spec_kind_mbt.rs` writes each trace state as a repository in its own directory. Each repository holds a Cargo workspace (`crates/lib-a`, `crates/lib-b`, `examples`), a tool in its own workspace (`tools/demo-tool`), the specs, and the registrations and their sources. Every registration has `target_crate` `lib-a`, and its source names the replay's other package by `use` only. The list has a row for each `boundary` and `impl` spec, because these specs name no contract. The test then runs the real binary on it and compares the passing flag and the set of `(code, path)` pairs with the model at every step. `spec_kind_traces_cover_every_verdict` fails when a `Verdict` variant of this model is never replayed.

The traces are generated by `tools/xtask/examples/spec_kind_trace.rs`, which runs the pinned `quint test` on the model and on three mutants (`--check` compares instead of writing). Each negative control asserts the run, the step and the report entry only the command has:

| Negative control | Mutant of the model | First divergence |
|---|---|---|
| `interface_accepts_in_crate` | An interface spec admits an in-crate replay | `inCrateInterfaceTest[2]`: `INTERFACE_REPLAY_IN_CRATE crates/lib-a/specs/a.qnt` |
| `interface_accepts_non_library` | Every replay is public | `examplesInterfaceTest[2]`: `INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/b.qnt` |
| `undeclared_accepted` | A spec without a header passes | `undeclaredTest[1]`: `KIND_UNDECLARED crates/lib-b/specs/c.qnt` |

Bounds: three spec paths, four packages (two library crates, the examples, a tool), both hosts and all three kinds. A replay names `lib-a` plus at most one other package, which keeps Apalache within budget: a set of packages per replay took over 110 s at 4 steps. `quint-verify/spec_kind.json` sets 6 steps (8 in a full run). Measured locally on a shared machine: Apalache takes 14 s at 6 steps and 28 s at 8 steps, and `quint run` with 5,000 samples of 10 steps finds no violation.
### 7.2 The list

`tools/xtask/specs/spec_separation.qnt` follows a tree with two specs and the list through edits and merges. `main` starts without a list. A spec is reduced to its shape, which stands for what the command finds in it.

| Quint | Rust |
|---|---|
| `main`, `tree` (a shape and a row for each path, and whether the file of the list is there) | The last commit and the working tree of a git repository |
| `SHAPES` (the codes of each shape) | `spec_kind::findings` for a real spec and replay of that shape |
| `codesAt` | `spec_verdict` |
| `reported`, `passes` | The `[CODE] <path>:` lines on stderr and the exit code |
| `warnings` | The `warning[unseparated-spec]` lines |
| `writeSpec`, `writeRow`, `removeList`, `merge` | Writing a spec with its replay, writing the list, deleting it, and `git commit` |

`tools/xtask/tests/spec_separation_mbt.rs` replays all seven named runs through quint-connect on the real command, which reads its base from the repository's `main`. The runs take every action and show every code. Each negative control hides what one rule reports, as a command without that rule would. It asserts the step, the event and the finding that is missing there:

| Negative control | First divergence |
|---|---|
| `rejects_a_command_that_accepts_an_unlisted_spec` | `firstListTest[0]`, `Started`: `HIDDEN_ITEM` |
| `rejects_a_command_that_accepts_a_row_for_a_spec_of_main` | `shrinkingListTest[7]`, `Listed`: `ROW_ADDED` |
| `rejects_a_command_that_accepts_a_row_without_a_finding` | `shrinkingListTest[3]`, `Wrote`: `ROW_UNUSED` |
| `rejects_a_command_that_accepts_a_removed_row` | `hintsTest[4]`, `Listed`: `ROW_REMOVED` |
| `rejects_a_command_that_accepts_a_row_without_a_reason` | `firstListTest[4]`, `Listed`: `REASON_MISSING` |
| `rejects_a_command_that_skips_a_line_it_cannot_read` | `brokenRowTest[1]`, `Listed`: `SPEC_KIND_INPUT` |
| `rejects_a_command_that_accepts_a_missing_list` | `listGoneTest[3]`, `RemovedList`: `LIST_GONE` |
| `rejects_a_command_whose_rows_excuse_a_difference_from_pekko` | `errorsTest[4]`, `Listed`: `CAUTION_NOT_APPROVED` |
| `rejects_a_command_that_prints_no_warning` | `firstListTest[1]`, `Listed`: the warning for `HIDDEN_ITEM` |

Bounds: two specs, 14 shapes and four forms of a row. The history of `main` has no bound: `quint-verify/spec_separation.json` checks one step from every state that satisfies the invariant (`spec_separation_induction`), so the proof covers any number of changes and merges. Apalache takes 14 s.

## 8. Owning-crate `specs/{interface,boundary,impl}/` layout and naming convention (#2782)

Every Quint specification under `crates/` follows three placement and naming rules:

1. **Owning crate**: Place each `.qnt` file under the `specs/` directory of the crate that owns the modeled types and implementation (`crates/<group>/kernel/specs/` for kernel specs, `crates/<group>/bundle/specs/` for bundle-owned specs, `crates/<group>/adaptor-*/specs/` for adaptors, `crates/<group>/typed/specs/` for typed specs). Under `crates/<group>/bundle/specs/`, specs of **all three kinds** (`interface`, `boundary`, `impl`) are allowed only when their positive replay does not exclusively target another crate and their filename stem matches a real leaf implementation module under `crates/<group>/bundle/src/**` (excluding `lib.rs`, `mod.rs`, `tests.rs`, `*_test.rs`, and parent module-wiring files such as `adaptor.rs` or `dsl.rs`, while recognizing `<group>_bundle` when `<prefix>_<group>_bundle.rs` modules exist). Non-bundle `boundary`/`impl` specs whose positive replays target another library crate belong in that target crate.
2. **Kind subdirectories**: Split each crate's `specs/` directory into three subdirectories matching `// spec-kind:`:
   - `specs/interface/` (`// spec-kind: interface`)
   - `specs/boundary/` (`// spec-kind: boundary`)
   - `specs/impl/` (`// spec-kind: impl`)
3. **Filename suffixes**:
   - `interface` specs end with `_contract.qnt`
   - `boundary` specs end with `_boundary.qnt`
   - `impl` specs end with `_impl.qnt`

`xtask spec-kind` enforces these rules (`SPEC_LAYOUT_SUBDIR`, `SPEC_LAYOUT_FILENAME`, `SPEC_OWNING_CRATE`) with a strictly non-increasing ratchet in `docs/verification/spec-layout.lock`:
- Untouched grandfathered specs listed in `docs/verification/spec-layout.lock` emit per-file `warning[spec-layout]` diagnostics on stderr and a single summary `::warning title=spec-layout::` annotation on GitHub Actions on every run.
- Any newly added or modified non-conforming spec fails with a hard error (`SPEC_LAYOUT_TOUCHED` for modified grandfathered specs, including import redirections whose resolved target content differs).
- Adding rows (`LAYOUT_ROW_ADDED`), leaving migrated/deleted rows (`LAYOUT_ROW_UNUSED`), duplicating or unsorting rows (`LAYOUT_LOCK_INVALID`), or deleting the lockfile while the ratchet is still active (`LAYOUT_LOCK_GONE`) fails with a hard error.
- When `docs/verification/spec-layout.lock` reaches 0 rows, `xtask spec-kind` emits `warning[empty-spec-layout-lock]` so the lockfile and ratchet code are deleted.

Pure content-preserving moves and renames (identical comment-stripped tokens, identical transitive imports, and identical `quint-verify/*.json` registration apart from `spec`) are reduced by `quint-pr-specs` to `quint typecheck` only and skip full Apalache verification.
