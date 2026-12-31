# Spec kinds and `xtask spec-kind`

English | [日本語](spec-kind.ja.md)

Issues #1191 and #2745, two steps of #1190. Every Quint spec says which contract it states. `xtask spec-kind` rejects a spec without a declared kind and finds the specs that mix what a user can see with internals. The kind itself has no exception list. A spec that declares its kind and is not separated yet may stay on a list until it is (section 5).

```
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- spec-kind <repository root> [--list]
```

`scripts/check_fast_gates.sh` runs the command on every diff, and `xtask check-workflows` fails when it no longer does.

## 1. Kinds

A spec declares its kind in one comment line before its first `module` line. A new spec also declares its version, which fixes its whole form (section 9):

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

The statement is prose. In a spec without `// spec-version: 0.2.x` it has no fixed format or tag, except for the `CAUTION` of an `interface` spec, described below. Section 9 has the fixed form for the others. This example is modelled on `crates/actor/kernel/specs/impl/scheduler_catch_up_impl.qnt`:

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

The note in an `interface` spec says `CAUTION` and what differs, in English, and cites the approval in the same paragraph as `(YYYY-MM-DD, #<issue>)`, never with an internal item or tracking ID. `xtask spec-kind` checks the form of the citation, and `xtask qnt-spec-lint` compares it with the record (section 9.6).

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
| `PROOF_PART` | any | The registration names a `proof_part_of`, and the spec breaks a rule of section 4.4. | error |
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

A `0.2.x` spec keeps the contract state in its one state record instead (section 9.3).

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

### 4.4 Proof parts of a 1-step induction

A 1-step induction that does not finish in one `quint verify` can be split into parts (#3212). A part is an `impl` spec that takes one step of some actions of its parent. The model, its state, its scenarios and its replay are those of the parent. The registration in `quint-verify/` names the parent:

```json
{
  "spec": "crates/actor/kernel/specs/impl/task_slot_cancel_impl.qnt",
  "main": "task_slot_cancel_impl",
  "invariant": "invariant",
  "max_steps": 1,
  "full_max_steps": 1,
  "proof_part_of": "crates/actor/kernel/specs/impl/task_slot_impl.qnt"
}
```

`crates/actor/kernel/specs/impl/task_slot_cancel_impl.qnt`:

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The cancellation of a task: one part of the proof by induction for `task_slot_impl`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:418-425
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-155
// Differences: those of `task_slot_impl`.
module task_slot_cancel_impl {
  import task_slot_rules as contract from "../boundary/task_slot_boundary"
  import task_slot_impl as model from "./task_slot_impl"

  // fraktor-added: any state of the parent in which this part may take its step.
  action init: bool = model::init

  // fraktor-added: the actions of this part.
  action step: bool = model::cancel

  // fraktor-added: the invariant of the parent.
  val invariant: bool = and {
    contract::contractHolds(model::state.seen),
    model::invariant,
  }
}
```

`xtask spec-kind` and `xtask qnt-spec-lint` treat a spec as a part only when all of these hold:

1. `quint-verify/<name of the spec>.json` is the one entry for the spec. `proof_part_of` is the normalized path of another `.qnt` file that exists. `max_steps` is `1`, and so is `full_max_steps` if it is there.
2. The parent has one entry under its own name, and that entry has no `proof_part_of`.
3. Both are `impl` specs. The promises of an `interface` or a `boundary` spec stay in one file.
4. The part imports the file of the parent directly.
5. The part declares no `var` and no `run`, and imports no file with a `var` that the parent does not import.

The key `proof_part_of` alone declares a part, whatever its value. When a rule is broken, both commands reject the spec, with `[PROOF_PART]` and with `error[qnt-spec-lint/proof-part]`, even if it follows all rules of an ordinary spec. No list excuses it.

A valid part differs from another `impl` spec in two points:

- `qnt-spec-lint` asks for no `type State`, no `var state` and no `run`. Every other rule of section 9 holds, also for a `type State` or an `initial` that the part declares.
- `spec-kind` asks for the tie of the parent in place of a tie with a state of its own. If the parent keeps no contract, the part gets `NO_CONTRACT_ABOVE`, even when the parent has a row in the list. The part imports the same contract as its parent, and its registered invariant joins `contract::contractHolds(<name of the parent>::<contract state of the parent>, ...)`. Without that term the proof would not cover the contract.

The MBT gate has rules of its own for the replay of the parent. No command checks that `init` covers every state that keeps the invariant, or that the parts together take every step of the parent. The `init` above is the one start state of the template and no induction. Review reads those lines.

## 5. The list

`docs/verification/spec-separation.lock` names the specs of `crates/` that are not separated yet, one in each line and sorted by path:

```
crates/actor/bundle/specs/old_model.qnt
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
| What the registration and the texts say about a proof part of section 4.4 | Tested only: the replay of `proof_part_boundary.qnt` and `tools/xtask/tests/proof_part.rs`, both on both commands. The verdict on it, `judge_part` in `spec-kind-domain::proof_part`, is proved in `tools/lean/tooling/SpecKind/ProofPart.lean` |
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
   - `boundary` specs end with `_boundary.qnt`, or with `_rules.qnt` when they have rules alone (section 9)
   - `impl` specs end with `_impl.qnt`

`xtask spec-kind` enforces these rules (`SPEC_LAYOUT_SUBDIR`, `SPEC_LAYOUT_FILENAME`, `SPEC_OWNING_CRATE`) with a strictly non-increasing ratchet in `docs/verification/spec-layout.lock`:
- Untouched grandfathered specs listed in `docs/verification/spec-layout.lock` emit per-file `warning[spec-layout]` diagnostics on stderr and a single summary `::warning title=spec-layout::` annotation on GitHub Actions on every run.
- Any newly added or modified non-conforming spec fails with a hard error (`SPEC_LAYOUT_TOUCHED` for modified grandfathered specs, including import redirections whose resolved target content differs).
- Adding rows (`LAYOUT_ROW_ADDED`), leaving migrated/deleted rows (`LAYOUT_ROW_UNUSED`), duplicating or unsorting rows (`LAYOUT_LOCK_INVALID`), or deleting the lockfile while the ratchet is still active (`LAYOUT_LOCK_GONE`) fails with a hard error.
- When `docs/verification/spec-layout.lock` reaches 0 rows, `xtask spec-kind` emits `warning[empty-spec-layout-lock]` so the lockfile and ratchet code are deleted.

Pure content-preserving moves and renames (identical comment-stripped tokens, identical transitive imports, and identical `quint-verify/*.json` registration apart from `spec`) are reduced by `quint-pr-specs` to `quint typecheck` only and skip full Apalache verification. This is only about the cost of the check. What a move means for the rows of the `spec-version` ratchet is in section 9.1, which compares every byte of the spec.

### 8.1 Types that the specs of one subsystem share (#3071)

Some specs of a subsystem use the same domain type, for example the directives of a supervisor or the outcomes of an ask. Such a type has one definition:

- **One definition for each subsystem.** Define the complete sum or record type once, in a module of a contract that the subsystem already has. A `<base>_rules` module can hold it as well. The other specs of the subsystem import that module by name: `import supervision_types.* from "./guardian_strategy_contract"`. Do not write a second copy, under the same name or another one.
- **No file for the whole repository.** Do not add a `common.qnt` or a `specs/common/` directory. A change to an imported file selects every spec that imports it for `quint verify`, and makes all of their entries in `itf-cache/` stale. The import must not reach beyond the subsystem.
- **All variants, also those that a spec does not use.** Do not leave variants out of a copy to keep a model small. Limit the inputs instead: the set that `nondet` draws from, or a guard of the action.
- **A `match` without `_`.** Each importing spec has at least one `match` over the imported sum type that names every variant, and says there what happens to the variants out of its scope. A new variant then fails the typecheck of every importing spec until each has decided about it.
- **A value that is not in the domain type gets a type of its own.** Wrap the shared type in the spec that needs the value. `actor_termination_core` has `type Answer = ByDefault | Decides(Directive)`, because "the decider does not match the cause" is no directive of Pekko.

| Module | File | Types | Imported by |
|---|---|---|---|
| `supervision_types` | `crates/actor/kernel/specs/interface/guardian_strategy_contract.qnt` | `Directive` | `guardian_strategy`, `supervisor_strategy`, `supervisor_hierarchy_stress`, `actor_termination_core` |
| `ask_types` | `crates/actor/kernel/specs/interface/ask_start_contract.qnt` | `Asker`, `Recipient`, `Outcome` | `ask_start`, `ask_await`, `ask_pipe_timeout`, `explicit_ask` |
| `stream_hub_types` | `crates/stream/kernel/specs/interface/partition_hub_contract.qnt` | `Signal`, `End`, `Delivery` | the contracts and the models of the three hubs |
| `stream_hub_impl_types` | `crates/stream/kernel/specs/impl/partition_hub_impl.qnt` | `LastAction` | `partition_hub_impl`, `broadcast_hub_internals` |
| `system_message_types` | `crates/actor/kernel/specs/impl/mailbox_scheduling_impl.qnt` | `SysMsg` | `mailbox_scheduling`, `system_replay_tail`, `bubble_walker` |
| `fsm_timer_types` | `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` | `TimerMode` | `fsm_timing`, `fsm_timing_replay`, `fsm_timer_cadence` |
| `typed_delivery_chunked_rules` | `crates/actor-typed/kernel/specs/interface/typed_delivery_chunked_contract.qnt` | `Asked` | `typed_delivery_chunked_contract`, `typed_delivery_only_flow_control` |
| `durable_producer_queue_rules` | `crates/actor-typed/kernel/specs/interface/durable_producer_queue_contract.qnt` | `Qualifier` | `durable_producer_queue_contract`, `typed_delivery_durable_queue_contract` |
| `xtask_spec_types` | `tools/xtask/specs/spec_kind.qnt` | `Finding` | `spec_kind`, `spec_separation` |

Types that only share a name stay apart. `State`, `Action`, `Phase` and similar names describe the role of a type in one spec, not a type of the domain.

The files above are older than section 9. In a `0.2.x` spec the module beside the primary one has the name `<base>_rules` (section 9.2), so the shared types go there.

A file that gets a second module needs the name of its main module in the replays (`main`) and in the entries of its manifest `itf-cache/manifests/<spec_stem>.json`. No command checks the rules of this section. Review does.

## 9. The form of a spec: `// spec-version: 0.2.0` and `xtask qnt-spec-lint` (#3000)

A spec names the version of the rules it is written to, `<major>.<minor>.<patch>` as in Semantic Versioning, without a suffix. `xtask spec-kind` asks what a spec states. `xtask qnt-spec-lint` asks how it is written.

```
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- qnt-spec-lint [--path <file> | <repository root>]
```

`--path <file>` checks one spec in a moment. Without it the command checks every `.qnt` file that git tracks or would add, and the ratchet. `scripts/check_fast_gates.sh` runs it on every diff, so `xtask light-check` does too, and `xtask check-workflows` fails when the script no longer does.

A violation is printed as `file:line: error[qnt-spec-lint/<rule>]: <message>` with a `help:` line, and the command exits 1.

### 9.1 Versions and the ratchet

| `// spec-version:` | Without a row | With a row |
|---|---|---|
| `0.2.x` | The rules of this section apply. | error `ratchet-row`: delete the row |
| `0.1.x`, or no line | error `spec-version` | warning `legacy-version` |
| any other version, a text that is no version, or two lines | error `spec-version` | error `spec-version` |

`docs/verification/spec-version-legacy.lock` names the specs that are older than these rules. So every new spec is a `0.2.x` one, and the number of rows never grows:

- A row that the base does not have is an error (`ratchet-growth`), except for the row of a pure move.
- A pure move takes the row of its spec along. Delete the old row and write `<new path>  # moved from <old path>`, with two spaces before the `#`. The row stands when the base has the row of the old path, no spec is at the old path any more, the spec has the same bytes as in the base, and no other row names the old path. Otherwise it is an error (`ratchet-growth`) that names what fails.
- A spec that changes while it moves, relative `import` paths included, gets no row. It follows `0.2.x` at its new path.
- The note is free to go once the base has the row. Any other text behind a path is an error (`ratchet-row`).
- A row without a spec, a duplicate row and an unsorted one are errors (`ratchet-row`), and so is a missing file once the base has it (`ratchet-gone`).
- Every run prints `warning[qnt-spec-lint/legacy-version]: <path>: ...` for each row, and in GitHub Actions a `::warning file=<path>,line=1,title=qnt-spec-lint/legacy-version::` annotation for each. No total stands in for them.
- At 0 rows the run asks to delete the file with its rules (`warning[qnt-spec-lint/empty-ratchet]`).

The base is the one of section 5.

### 9.2 File, modules and header

| Rule | What it asks for |
|---|---|
| `placement`, `file-name`, `owning-crate` | Section 8, and no lockfile excuses a spec. A tool places its specs in the same three directories. A `boundary` spec that has rules alone may also end with `_rules.qnt`. |
| `module-name` | The primary module has the name of the file without `.qnt`. One more module may stand beside it, `<base>_rules`, where `<base>` is that name without `_contract`, `_boundary`, `_impl` or `_rules`. |
| `rules-module` | `<base>_rules` has no `var`, no `action` and no `run`. |
| `header-order` | Line 1 is the license, line 2 is the kind, line 3 is the version. |
| `header-provenance` | The header names the commit in [`pekko-baseline.env`](../../tools/pekko-source/pekko-baseline.env), has the lines `// impl: <path>:<line>` and `// spec: <path>:<line>`, and has a line `// Differences:`. Several places are separated by `, `. One of `impl:` and `spec:` may be `no counterpart.` |
| `caution` | Every `CAUTION` cites an approval (section 1.1). An `interface` spec whose `Differences:` is not `none.` has one in its header. |
| `pekko-origin` | An `interface` spec has at least one declaration that comes from Pekko, and does not say `Pekko: no counterpart.` Only `crates/edge/` is exempt. |

A `boundary` or an `impl` spec of something that Pekko does not have, and any spec of `crates/edge/`, says `// Pekko: no counterpart.` in place of the commit, `impl:`, `spec:` and `Differences:`.

### 9.3 Declarations and the seven sections

Every declaration but an `import` has its origin in the comment directly above it (`provenance`), on a line of its own:

- `// Pekko <commit of pekko-baseline.env> <path>:<line>`, or `<path>:<line>-<end>`; or
- `// fraktor-added: <reason>`, for a mutant, a helper of the model, or an edge case that Rust adds.

An `interface` spec may add scenarios, mutants and edge cases with `fraktor-added` beside what it takes from Pekko. A difference in behaviour still needs an approved `CAUTION`.

The primary module has its declarations in this order (`section-order`). Imports come first.

| Section | Declarations | Rules |
|---|---|---|
| 1. Constants | `pure val` | `UPPER_SNAKE_CASE` |
| 2. Types | `type` | `UpperCamelCase`. `type State = { ... }` is required. |
| 3. State variables | `var` | `var state: State` is required. `var lastAction: Action` may stand beside it, for a replay. No other variable (`state-record`). |
| 4. Initial state and pure helpers | `pure val initial: State`, `pure def` | `initial` is left out when the model starts in more than one state. |
| 5. State transitions | `action` | `lowerCamelCase`. `action init: bool` and `action step: bool` are required. A mutant begins with `bug` or `mutant` (`mutant-name`). |
| 6. Invariants | `val` | `val invariant: bool` is required. In a `boundary` and an `impl` spec it joins `contractHolds(...)`, itself or through one `val` (`contract`). |
| 7. Witness scenarios | `run` | `<scenarioName>Test`, at least one. |

`const`, a `def` without `pure`, `assume`, `temporal` and a declared `invariant` have no section (`declaration-form`). A nested definition stands in braces, because the command reads a keyword outside all brackets as a declaration.

A state is a sum type (`state-code`). The command finds a raw `int` or `str` by its name (`phase: int`, `type Mode = int`, a field that ends in `State`, `Status`, `Phase`, `Mode`, `Stage`, `Kind` or `Code`), numbered constants (`PHASE_IDLE = 0`, `PHASE_BUSY = 1`), and a comment that gives numbers a meaning (`0 = idle`). A raw state under another name is left to review.

A file of rules alone is a `boundary` spec named `_rules.qnt`, or one whose only module is `<base>_rules`. It has no state, so sections 3, 5 and 7, `type State` and `val invariant` do not apply. It needs `pure def contractHolds` in their place.

A valid proof part (section 4.4) has the state and the scenarios of its parent, so it may leave out sections 3 and 7 and `type State`. A `type State` or an `initial` that it declares follows the rules above. Any other spec that names a `proof_part_of` gets `proof-part`.

The one state record also holds the contract state of an `impl` spec, as a field of the type `contract::Contract`. For a `0.2.x` spec, `xtask spec-kind` therefore asks for that field and for `contract::contractHolds(state.<field>, ...)` in the registered invariant, in place of points 2 to 5 of section 4.2. Quint notices a variable that an action forgets, but not a field, so name the field in every action that changes the record.

### 9.4 A template for each kind

The tests of the command lint these three files as they stand here.

`crates/actor/kernel/specs/interface/cancellable_once_contract.qnt`:

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A task that is scheduled once, as its `Cancellable` shows it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:449-466
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-135
// Differences: none.
module cancellable_once_contract {
  // fraktor-added: bound of the calls in one run of the model.
  pure val MAX_CALLS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:437-438
  type Phase = Pending | Cancelled | Executed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:458
  type Answer = NotAsked | Accepted | Refused

  // fraktor-added: one record for what a caller can see.
  type State = { phase: Phase, answer: Answer, calls: int }

  // fraktor-added: the step that a replay plays.
  type Action = Init | Cancel | Execute | MutantCancel

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:130
  pure val initial: State = { phase: Pending, answer: NotAsked, calls: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:418-425
  pure def cancelled(s: State): State =
    if (s.phase == Pending) { phase: Cancelled, answer: Accepted, calls: s.calls + 1 }
    else { ...s, answer: Refused, calls: s.calls + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:130
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:451-458
  action cancel: bool = all {
    state.calls < MAX_CALLS,
    state' = cancelled(state),
    lastAction' = Cancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-414
  action execute: bool = all {
    state.phase == Pending,
    state' = { ...state, phase: Executed },
    lastAction' = Execute,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { cancel, execute }

  // fraktor-added: negative control, a cancel that is accepted after the task ran.
  action mutantCancel: bool = all {
    state.phase == Executed,
    state' = { ...state, answer: Accepted },
    lastAction' = MutantCancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:148-155
  val refusedOnceExecuted: bool = state.phase == Executed implies state.answer != Accepted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:131-134
  val invariant: bool = and {
    refusedOnceExecuted,
    state.phase == Pending implies state.answer == NotAsked,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-135
  run cancelTwiceTest = init
    .then(cancel).expect(state.answer == Accepted and invariant)
    .then(cancel).expect(state.answer == Refused and state.phase == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:148-155
  run cancelAfterExecutionTest = init
    .then(execute).then(cancel).expect(state.answer == Refused and state.phase == Executed and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantCancelTest = init.then(execute).then(mutantCancel).expect(not(invariant))
}
```

`crates/actor/kernel/specs/boundary/task_slot_boundary.qnt`:

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the slot of a task promises: its task leaves it at most once.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392-435
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-155
// Differences: none.
module task_slot_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:396-401
  type Contract = { taken: int, cancelled: bool, ran: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392
  pure val initial: Contract = { taken: 0, cancelled: false, ran: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:418-425
  pure def cancel(c: Contract): Contract = { ...c, taken: c.taken + 1, cancelled: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-414
  pure def execute(c: Contract): Contract = { ...c, taken: c.taken + 1, ran: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:396-401
  pure def contractHolds(c: Contract): bool = and {
    c.taken <= 1,
    not(c.cancelled and c.ran),
  }
}
```

`crates/actor/kernel/specs/impl/task_slot_impl.qnt`:

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The task holder of the wheel: a marker takes the place of the task.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392-435
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-155
// Differences: none.
module task_slot_impl {
  import task_slot_rules as contract from "../boundary/task_slot_boundary"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:437-438
  type Slot = Task | CancelledTask | ExecutedTask

  // fraktor-added: the slot, and the contract state it has to keep.
  type State = { slot: Slot, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392
  pure val initial: State = { slot: Task, seen: contract::initial }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:418-425
  action cancel: bool = all {
    state.slot == Task,
    state' = { slot: CancelledTask, seen: contract::cancel(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-414
  action execute: bool = all {
    state.slot == Task,
    state' = { slot: ExecutedTask, seen: contract::execute(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:398
  action refuse: bool = all { state.slot != Task, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { cancel, execute, refuse }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:396-401
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    state.slot == Task iff state.seen.taken == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-135
  run cancelTwiceTest = init.then(cancel).then(refuse).expect(state.slot == CancelledTask and invariant)
}
```

### 9.5 What is proved and what is tested

The parser of the version and the decisions of section 9.1 are in `spec-kind-domain::version` and proved in `tools/lean/tooling/SpecKind/Version.lean` over the Aeneas extraction.

| Lean theorem | Statement |
|---|---|
| `parse_version_iff` | For every byte string, the parser gives a version exactly when the string is its three numerals, without leading zeros, with a dot between them |
| `parse_version_total` | The parser answers for every byte string |
| `strict_iff`, `legacy_iff` | The rules apply exactly to a `0.2.x` spec without a row, and a warning is enough exactly for a `0.1.x` or unversioned spec with one |
| `stale_row_iff`, `unlisted_legacy_iff` | A row is one too many exactly for a `0.2.x` spec, and is missing exactly for a `0.1.x` or unversioned spec without one |
| `new_spec_passes_only_strict` | Without a row, only `0.2.x` passes |
| `no_row_excuses`, `broken_header_fails` | Any other version, a malformed one and a duplicate one fail with a row and without |
| `legacy_row_iff` | A row stands exactly when its spec is there and the base, once it has the file, has the row, or the row stands for a pure move |

The theorems translate `tools/xtask/specs/boundary/qnt_spec_lint_version_boundary.qnt`, a `0.2.0` spec itself. `tools/xtask/tests/qnt_spec_lint_version_mbt.rs` replays it with quint-connect, live and from the ITF cache. At each step it writes the spec, the lockfile and the base commit to a git repository, runs `xtask qnt-spec-lint` on it, and reads the answer from what the command prints. Each negative control breaks one rule and names the step where the replay departs:

| Negative control | What it accepts |
|---|---|
| `accept_leading_zero_diverges` | `0.02.0` as a version |
| `accept_stale_row_diverges` | the row of a `0.2.x` spec |
| `accept_unlisted_legacy_diverges` | an older spec without a row |
| `accept_added_row_diverges` | a row that the base does not have |
| `accept_edited_move_diverges` | the row of a spec that changed while it moved |

The rules of sections 9.2 and 9.3 read text, so they are tested only: `tools/xtask/xtask/src/qnt_spec_lint_test.rs` has a violation of each, and `tools/xtask/tests/qnt_spec_lint.rs` runs the command on them. `tools/xtask/tests/proof_part.rs` does so for section 4.4.

`tools/xtask/specs/boundary/proof_part_boundary.qnt` models which specs are proof parts by section 4.4 and which broken rule a rejection names. `tools/xtask/tests/proof_part_mbt.rs` replays it with quint-connect, live and from the ITF cache. At each step it writes the registrations and the texts to a repository, runs `xtask qnt-spec-lint` and `xtask spec-kind` on them, and compares the answer of each command. The runs show every answer. Each negative control changes one command and names the step where the replay departs:

| Negative control | What the command does wrong |
|---|---|
| `lint_accepts_two_steps_diverges` | `qnt-spec-lint` accepts a part with `max_steps: 2` |
| `kind_accepts_own_declaration_diverges` | `spec-kind` accepts a part with a `var` of its own |
| `lint_rejects_absent_full_steps_diverges` | `qnt-spec-lint` rejects a part without `full_max_steps` |
| `kind_rejects_shared_state_diverges` | `spec-kind` rejects a part for a state that its parent imports as well |

### 9.6 `CAUTION` notes and the recorded differences (#3014)

Every run compares the `interface` specs, whatever their version, with `docs/pekko-differences/`, in both directions. A lasting difference is an entry whose `status` is not `open`.

| Rule | What it asks for |
|---|---|
| `caution-orphan` | The issue that a `CAUTION` cites is the `issue` of a lasting difference. No row excuses it. |
| `caution-link` | A lasting difference and an `interface` spec that belong together have a `CAUTION` that cites the approval: the `issue` of the entry, and a day that the text of the entry has. |
| `caution-row` | A row of the lockfile stands for a pair whose note is still missing. |

An entry and a spec belong together when the spec names the file of the entry or the entry names the file of the spec, or when a `CAUTION` of the spec cites the issue of the entry with a day that the entry does not have. An entry with `api_visible: false` needs no note. A note that names files of entries counts for those entries alone, and any other note counts for every entry whose approval it cites.

`docs/verification/spec-caution.lock` names the pairs from before the rule, as `<entry> <file name of the spec>`. The number of rows never grows: a row that the base does not have is an error (`ratchet-growth`), and so is an unsorted or a duplicate row (`ratchet-row`) and a missing file once the base has it (`ratchet-gone`). Every run prints `warning[qnt-spec-lint/caution-link]` and, in GitHub Actions, a `::warning` annotation for each row. At 0 rows it asks to delete the file.

The command does not see a difference that neither side links, and does not know whether a day in an entry is the day of the approval. Both are left to review. The two verdicts, `judge_citation` and `judge_link` in `spec-kind-domain::caution`, are proved over all their inputs in `tools/lean/tooling/SpecKind/Caution.lean`, and `tools/xtask/tests/qnt_spec_lint.rs` runs the command on each case.
