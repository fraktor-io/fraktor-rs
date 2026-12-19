# Spec kinds and `xtask spec-kind`

Issue #1191, the first step of #1190. Every Quint spec says which contract it states. `xtask spec-kind` rejects a spec without a declared kind, checks that an `interface` spec is replayed only through the public API, and checks that a `boundary` or `impl` spec has no replay that proves more. There is no lock and no exception list: every spec in the repository declares its kind.

```
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- spec-kind <repository root> [--list | --warn]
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

Only an external replay through public API proves `interface`. A spec declares `interface` exactly when its replays prove it: an `interface` spec with any other replay claims more than it shows, and a `boundary` or `impl` spec with such a replay claims less. Replays cannot tell `boundary` from `impl`, so the author's choice between those two stands.

A spec without the line is rejected. A tool cannot tell from the text what a spec models, so the author declares the kind and the command checks that the replays earn it.

## 2. Public surface

The public API is every `pub` item of a public library crate that appears in rustdoc. Such an item is declared `pub`, is reachable through `pub mod` paths from the crate root, and is not `#[doc(hidden)]`. Re-exports are forbidden in this repository, so no rule here depends on them.

Every library crate sets `publish = false` until the first release. Until then, every library crate under `crates/` counts as public. The examples package and the packages under `tools/` never do.

The command derives this from `cargo metadata --no-deps` for the root workspace, and from every other `Cargo.toml` in the repository (the `tools/` workspaces) for the crate names a replay may import. No configuration file lists crates. A package is a library crate when its manifest is `crates/<name>/Cargo.toml`, it is in the root workspace, and it has a library target. Every other package is another package.

A replay is judged by the library crates it drives, so a test-support crate it uses does not count. A package is a test-support crate when its manifest declares `[package.metadata.fraktor] role = "test-support"` and three facts hold: it is `publish = false`, every package that depends on it does so as a dev-dependency only (no `[dependencies]` or `[build-dependencies]` entry, `[target.*]` ones and renamed ones included), and it reaches no library crate under `crates/`: not through a dependency table of its own, not through the normal or build dependencies of any package those name, transitively, and not by compiling a library crate's file through `mod` or `#[path]`. A dependency written `workspace = true` counts under the package name its workspace's `[workspace.dependencies]` gives it, and a renamed one under its `package` name. A declaration whose facts do not hold is reported as `TEST_SUPPORT_MISDECLARED` on its manifest, naming each fact that fails, and the package counts as any other package. A package used without the declaration counts as any other package too. A replay is public only when it also names a library crate: one that names only test-support crates drives nothing public (`driven_surface`). Any other `role` value is `SPEC_KIND_INPUT`. The role is a fact of the package's own manifest, not a list in the command.

For an external replay, `rustc` already rejects any item that is not `pub` and reachable. So for such a replay the command checks which package each named item belongs to, and whether it names an item of a library crate it names that rustdoc hides (`#[doc(hidden)]`) or the `test-support` feature gates (a `#[cfg(...)]` that needs `feature = "test-support"`). Such an item is not public API, so a replay that names one is white-box even from an external test crate, and counts as in-crate. The hidden items are:

- Modules and module-level items, named as a path segment or in a `use` tree. A module's items are reached through its name.
- Methods (associated functions of a hidden `impl` block, or hidden ones of a visible block or trait), named after `.` or `::`. Without types a reader cannot tell which crate's method `x.name()` calls, so a hidden method counts only when no library crate defines a visible `pub fn` or visible trait method of the same name. A method of a trait impl is no visible definition: it implements a trait method, whose own attributes decide, so a hidden trait method stays hidden however many types implement it. `collect` therefore never counts, and neither does `resolve_actor_ref`, whose hidden `ActorContext` method shares its name with the public `ActorSystem` one. The fix for such a collision is renaming the hidden method, not a list of names.

A replay file that uses `include!` or `#[cfg_attr(..., path = "...")]` is rejected with `SPEC_KIND_INPUT`: the command does not follow either form, so it fails closed instead of reading less than the test crate compiles.

Every path the command reads goes through one enumeration, `spec_kind::paths`: a path that does not exist is absent, and any other failure is `SPEC_KIND_INPUT` naming the path. That covers a broken symlink, a directory it cannot list, an entry it cannot stat, and a file in place of a directory. The walks over `crates/`, `tools/`, `specs/`, `mbt-replays/`, `quint-verify/`, the library sources and the module files of a replay all use it, so no input the command cannot read is taken as absent (#1945).

Not checked yet:
- A hidden method whose name a visible definition shares, as above.
- A method that a replay defines in its own `impl` block. The reader records a name only after `.` or `::` or inside a `use` tree, so `fn name` in a replay names nothing. A replay that implements a hidden or `test-support` trait method is not reported for that definition. #1193 removes this limit by reading rustdoc's public surface instead of names.
- The `publish` key, added by #1193.
- A hidden item reached through a glob import (`use lib_a::*;` and then `test_support::Probe`). The reader compares hidden names with the names after `::`, after `.` and in `use` trees only, and a glob brings a module's names in without either. No registered replay glob-imports a library crate today. #1193 closes this together with the method limits above.
- A `cfg` with `not(...)` anywhere in it, which the reader takes as not gating `test-support`, and a `mod x;` whose file is missing, which the reader skips. Both read less than the test crate compiles.

## 3. Rules

The command reads the positive replays of `mbt-replays/*.json`.

| Fact | How the command reads it |
|---|---|
| Files of a replay | Its `source`, and every module file the source pulls in through `mod name;` or `#[path = "..."] mod name;`, recursively, resolved as `rustc` resolves them. |
| Host | `in-crate` when a directory on the repository-relative path of one of its files is `src` (at any depth, a `tests` directory below it included), when a file under `src/` of its package includes the `source` by `#[path]`, or when it names a hidden item of a library crate it names (section 2). `external` otherwise. |
| Packages a replay names | Its `target_crate`, plus every package of the repository whose crate name one of its files uses as a path root: `name::`, `::name`, `use name`, `use name as alias`, `extern crate name`, with any spacing. The files are read as Rust tokens, so comments and string literals name nothing, and a segment after another (`lib::name::`) is no root. |
| Surface of a replay | Public when every package it names is a library crate under `crates/`, internal as soon as one is not. |

| Code | Rejects |
|---|---|
| `INTERFACE_REPLAY_IN_CRATE` | An `interface` spec with a positive replay that runs in-crate. When the replay also names another package, only this code is reported. |
| `INTERFACE_REPLAY_OFF_SURFACE` | An `interface` spec with an external replay that names a tool or the examples package. The line ends with `names <package>`. |
| `KIND_UNDERSTATED` | A `boundary` or `impl` spec with an external replay that names library crates only and no hidden item, which proves `interface`. The fix is the `interface` header; the replays then have to earn it. |
| `KIND_UNDECLARED` | A spec without a `// spec-kind:` line before its first `module` line. |
| `TEST_SUPPORT_MISDECLARED` | A package that declares the test-support role (section 2) but is published, is a normal or build dependency of a package, or depends on a library crate under `crates/`. Reported on its manifest. |
| `PAIR_UNDISTINGUISHED` | A contract pair (section 3.4) whose `impl` spec has, in one dimension, no variable the contract does not observe. One line per such dimension, reported on the contract's path. |
| `CONTRACT_INVARIANT_READS_IMPL` | A contract pair (section 3.4) whose contract invariant reads a state variable of the `impl` spec. The line names the variables. |
| `CONTRACT_INVARIANT_EMPTY` | A contract pair (section 3.4) whose contract invariant reads none of the contract's state variables. |
| `SPEC_KIND_INPUT` | An input the command cannot read: an unknown kind, two header lines, an unreadable registry, replay source or manifest, a library source `syn` cannot parse, a failed `cargo metadata`, or for a contract pair a spec without a registered invariant or a positive replay without a readable `State` (section 3.4). |

Each finding is printed on stderr as `[CODE] <path>: <detail>`, followed by one `  fix: <hint>` line. The command exits 1 when it prints a finding and 0 otherwise. No hint offers a weaker kind as a way out: a weaker header that hides an in-crate replay is the exception list this command exists to forbid. A `boundary` or `impl` spec admits every replay that does not prove `interface`. The reach of in-crate replays (#1195) and the other rules of #1190 come in later steps.

A downgrade is caught only where a replay proves the stronger kind. An `interface` spec whose replays are all in-crate, relabelled `impl`, passes: nothing on the tree proves what its text states. Review of the header line is the check for that case, and the header PR records each decision with its citation in its description. fraktor-io/fraktor-rs#1481 adds a mechanical check (a comparison of headers with the merge base). Until it lands, this written rule stands in for that check: no replay-move slice (section 3.2, step 2) changes a `// spec-kind:` line, except for the new `impl` spec of a section 3.3 split.

`--list` prints each spec with its declared kind (`undeclared` when it has none). Under each spec it prints one line per positive replay with its host and the packages it names that are not library crates (`-` when there are none). Under a contract it also prints `pair <impl spec> <dimension> own:<names> shared:<names>` for each dimension of its pair, a `contract-invariant` line whose `shared` names the `impl` spec's variables the contract's invariant reads, and a `contract-scope` line whose `own` names the contract's state variables it reads.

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

90 `interface` specs have positive replays that do not prove the kind, and the command reports them: 108 `INTERFACE_REPLAY_IN_CRATE` findings (in `src/`, or through `test_support`, a hidden type, a hidden method or a hidden trait method) and 2 `INTERFACE_REPLAY_OFF_SURFACE` findings (through `no-std-reentry-verify`). There is no allow list and no temporary acceptance of them. The work lands in this order:

1. The declarations: every spec gets its header with its true kind.
2. The replay moves: each of those replays moves to an external test crate, so that it names only public items. The moves are grouped by crate and module into slices of at most 8 points each. A slice whose model the public API cannot drive follows section 3.3.
3. The command and its decisions, with their negative controls, Lean proofs, Quint model and replay. The check job then runs `xtask spec-kind . --warn` on the repository on every run: the count is printed as the first GitHub warning (GitHub shows ten per step), then each finding as a warning, and the step still passes. An input the command cannot read fails the step. Nothing is exempted and no count is locked.
4. The test that runs the command on the repository and fails on any finding, once the replay moves of #1499 to #1526 bring the count to zero. It switches the warning to a failure (#1893).

### 3.3 When the public API cannot drive the model

A replay that has to move may drive steps of its model through items that are not public: the executor (`Executor::lend`), an actor cell's state, a stage's private fields, a restricted constructor, or `test_support`. The slice that moves it does this, in order, and stops at the first step that works:

1. Drive the step through public API. Most steps have a public trigger: a message, a public method, or a public setting that the restricted item stands in for. Replace the restricted call with that trigger.
2. When the step has no public trigger, check what the spec states. A model step no caller can trigger is mechanism, not contract. Split the spec in the same slice: the contract (the steps a user triggers and what a user observes) stays in the `interface` spec with an external replay, and the mechanism moves to a new `impl` spec, whose header and text state only the mechanism and which keeps the in-crate replay. Both halves declare each other with `// spec-pair:` (section 3.4). The split is reviewed as part of the slice; a split whose `interface` part loses a step a user can observe is a relabel and is rejected.
3. When the contract itself needs an item that is not public, the slice stops and asks the owner. The answer is either a new public item that Pekko v2.0.0 has as public API, added with its own test, or a change to the spec's contract. Never a `#[doc(hidden)]` or `test-support` item, a test-only constructor, or a weaker header. The first two are not public API even when `rustc` accepts them from an external test crate, and the command reports them as in-crate (section 2). The repository forbids the third, and the fourth is an exception under another name.

The header is the line after a first SPDX or editor-mode line, otherwise the first line. Line references to a spec in tracked documents moved down by one, except commit-pinned links.

### 3.4 Contract pairs

A section 3.3 split leaves two specs of one subject in one `specs/` directory: the `interface` contract and the `impl` mechanism (#1681 to #1688). Each half declares the other in a `// spec-pair: <file name>` line right after its `// spec-kind:` line, with the bare name of the other file and nothing else; a second line, a line elsewhere in the header or a path is `SPEC_KIND_INPUT`. The headers are the pair; the command keeps no list of pairs:

| Code | Rejects, by the file's name |
|---|---|
| `PAIR_ONE_SIDED` | A spec whose `// spec-pair:` names a file that does not name it back. |
| `PAIR_DANGLING` | A spec whose `// spec-pair:` names a file that does not exist beside it. |
| `PAIR_KINDS` | Each half of a mutual declaration that is not one `interface` spec and one `impl` spec. |
| `PAIR_UNDECLARED` | A `<stem>_contract.qnt` with `<stem>.qnt` beside it that is not in a mutual declaration. |
| `PAIR_UNMATCHED` | A `<stem>_contract.qnt` with no `<stem>.qnt` beside it that is not in a mutual declaration. |

The judged pairs are every mutual declaration of an `interface` contract and an `impl` mechanism, whatever their names, and every `<stem>_contract.qnt` with `<stem>.qnt` beside it that is in no mutual declaration, so that an undeclared split is still judged while it is reported. A mutual declaration whose kinds are not one `interface` and one `impl` is not judged; it is reported as `PAIR_KINDS` instead. A comment line about `spec-pair` that is not the declaration in that form (`//spec-pair:`, `// spec-pair x.qnt`, or a declaration after the first `module`) is `SPEC_KIND_INPUT`.

A split that declares nothing and does not follow the `<stem>_contract.qnt` name is not caught mechanically; the review of a section 3.3 split checks it. The registrations cannot find it: an `mbt-replays/` entry records the spec, the source, the `target_crate` and the test target, not the public type the replay drives. On `main` at the time of writing, the interface and impl specs that share a `target_crate` form 3,574 candidate pairs, and those that share a test target 1,836, against one real split. Failing them all would reject unrelated specs, and narrowing them would need a list. The check becomes mechanical once registrations record what they drive.

For each pair it compares three dimensions, each as a set of Quint state variable names:

| Dimension | `impl` side | Contract side |
|---|---|---|
| `state` | The `var` declarations of the module | The same |
| `invariant` | The variables the invariant registered in `quint-verify/*.json` reads, through every `val` and `def` it names, transitively | The same |
| `compared` | The fields of each struct that a positive replay names as `type State` and that derives `Deserialize`, under their `#[serde(rename = "...")]` | The same; none when the contract has no positive replay |

Three rules follow.

1. In each dimension the `impl` side must have a variable the contract does not: the mechanism's own state, which the `impl` spec exists to check. Variables both sides observe are allowed beside it, since the two specs share their driving actions and the state a rollback restores (`on` of the Switch). Without a positive replay of the `impl` spec the `compared` dimension is not judged, and without one of the contract the contract compares nothing.
2. The contract's invariant reads no state variable of the `impl` spec, `on` included. It states what a user observes; an invariant over the mechanism's state belongs in the `impl` spec. The Switch contract's `depthIsBounded` reads `sections` only and passes. A contract that also declares `hasOwner` and `frames` and asserts `heldWhileInside` over them is rejected, even though the `impl` spec keeps `owner`, `lastChanger` and `onAtLock` of its own. The names the invariant uses count whether or not the contract declares them, so a contract cannot read `held` of the `impl` spec by leaving out its `var` line.
3. The contract's invariant reads at least one state variable of the contract. An invariant that reads none, such as `true`, constrains nothing, and is reported as `CONTRACT_INVARIANT_EMPTY`. A tautology over a contract variable (`sections.length() >= 0`) still passes: telling it apart needs a solver, so it is left to review.

Variables are matched by name, not by definition name or type. Both Switch specs define `depthIsBounded`, over `frames` and over `sections`; the invariant dimension reads the variables, so the shared name says nothing. `sections` (`Locked | Acting(from)`) and `frames` (`{ acting, from }`) have a similar shape, and `on`, `hasOwner` and `onAtLock` are all `bool`; matching by shape would take every `bool` for one variable and reject the shared `on` together with a leaked `hasOwner`. Matching by name has three limits, all left to review. A contract that renames a variable of the mechanism passes. A contract that leaks some of the mechanism's variables into its state variables and compared fields, but not into its invariant, passes while the `impl` side keeps one of its own in every dimension: a Switch contract that declares and compares `hasOwner` and `frames` with `depthIsBounded` as its only invariant is accepted. Telling such a leak from a rollback check such as `on` would need a list, and the command keeps none. `spec_kind_admits_a_leak_outside_the_contract_invariant` pins that this case is accepted today, as the candidate negative control for a later rule. A split that declares nothing under other names is not paired at all (above).

The reader reads the module that the spec's `quint-verify/` registration names as `main`, not the first module of the file; a registered name with no such module, and two registrations of one pair spec, are input errors. It enumerates the forms it reads and fails closed on the rest. A declaration word at the top level of the module starts a declaration only after a token that ends one: a name that is no keyword, a string or number literal, `]`, `}`, a `)` that does not close the condition of an `if`, or the `{` that opens the module. After any other token (`=`, `else`, `and`, `or`, an operator, the `)` of `if (..)`) the word starts a definition nested where an expression continues, which Quint does not end, and the spec is `SPEC_KIND_INPUT`; wrap the nested definition in `{ }`. A pair spec that uses `import` or `export` (it could bring the mechanism's variables in) is `SPEC_KIND_INPUT` too, as are a positive replay of a pair spec with no `type State` naming a struct that derives `Deserialize`, and a `serde` attribute other than `rename` on that struct. A `fixture` replay compares the keys of the trace states in its `fixture` that are state variables of its spec (a trace state is an object that is an element of an array); a fixture replay with no `fixture`, or whose keys name no state variable, is an input error, and so is any other `mode`. A `State` whose `Deserialize` is written by hand (a wrapper that delegates to the observed struct) adds no field; the reader does not check that it delegates, which is a limit left to review.

## 4. What is proved and what is tested

| Part | Verified by |
|---|---|
| `package_surface`, `replay_surface`, `replay_verdict`, `header_verdict`, `support_verdict`, `support_class`, `driven_surface`, `pair_verdict`, `contract_invariant_verdict`, `contract_invariant_scope`, `pair_link_verdict`, `contract_name_verdict`, `hint` in `tools/xtask/spec-kind-domain` | Lean 4 over the Aeneas extraction (`tools/lean/SpecKind.lean`), the Quint model, and the replay |
| Reading the header lines of `.qnt` files, and walking `crates/*/specs` and `tools/*/specs` | Tested only: the replay, `spec_kind_reads_headers_and_kinds`, `spec_kind_reads_tools_specs_and_rejects_bad_inputs` |
| Reading `mbt-replays/` (positive registrations only), `cargo metadata` and the other manifests | Tested only: the replay (a tool in its own workspace), `spec_kind_names_a_tool_outside_the_root_workspace`, `spec_kind_skips_negative_registrations` |
| The crate names a replay's files root a path at, and the module files it follows | Tested only: the replay (a non-library package arrives only by `use`), `spec_kind_names_every_path_root_form`, `spec_kind_ignores_comments_strings_and_nested_segments`, `spec_kind_reads_helper_modules` |
| The test-support declaration, its three facts and the dependency tables (section 2) | Tested only: the support replay, `spec_kind_names_every_failing_support_fact`, `spec_kind_reads_every_dependency_form`, `spec_kind_finds_a_library_behind_the_support_crate`, `spec_kind_reads_a_renamed_workspace_dependency`, `spec_kind_needs_a_library_behind_a_support_only_replay`, `spec_kind_rejects_an_unknown_role` |
| The `// spec-pair:` line and the pairs it declares (section 3.4) | Tested only: the declaration replay, `spec_kind_reads_the_pair_line_strictly`, `spec_kind_rejects_a_malformed_pair_line`, `spec_kind_judges_a_declared_pair_under_any_name`, `spec_kind_judges_an_undeclared_pair_by_its_names` |
| The variables of each dimension of a contract pair (section 3.4) | Tested only: the replay (pair files written from `merged`), `spec_kind_tells_pair_variables_apart_by_name`, `spec_kind_names_each_undistinguished_dimension`, `spec_kind_admits_a_leak_outside_the_contract_invariant`, `spec_kind_fails_closed_on_unread_pair_inputs`, `spec_kind_fails_closed_on_unread_quint_forms`, `spec_kind_follows_a_definition_called_after_a_dot`, `spec_kind_reads_the_registered_module`, `spec_kind_fails_closed_on_every_nested_definition`, `spec_kind_reads_a_declaration_after_a_literal`, `spec_kind_reads_the_fields_of_a_fixture_replay`, `spec_kind_rejects_a_pair_spec_registered_twice` |
| Failing closed on a path the command cannot read (#1945) | Tested only: `spec_kind_fails_closed_on_every_unreadable_path` (a broken `specs` symlink, a `crates` directory without search permission, an unlistable `specs/`, an unreadable registration) and `spec_kind_fails_closed_on_unreadable_source_paths` (a broken symlink for a replay's module file, an unlistable library source directory) |
| The host | Tested only: the replay writes in-crate sources directly in `src/`, two directories down and in `src/tests/`; `spec_kind_rejects_a_path_include_of_src`, `spec_kind_rejects_a_source_the_library_includes`, `spec_kind_rejects_hidden_and_test_support_items`, `spec_kind_admits_ambiguous_methods_and_negated_cfgs` |

Every decision taken on the facts the readers yield is in the domain crate and proved, `run_passes` included: in `Warn` mode a run that read every input passes. There are two exceptions. Which specs form the judged pairs (section 3.4) is taken in `spec_kind::pairing::pairing` from the facts `pair_link_verdict` and `contract_name_verdict` decide; the declaration replay covers it, and `spec_kind_judges_an_undeclared_pair_by_its_names` pins the name-shaped path. And whether the `compared` dimension of a pair is judged at all (only when the `impl` spec has a positive replay, against nothing when the contract has none) is taken in `spec_kind::pairs`. The replay covers it in `pairTest`, and `pairDistinguished` states it from the model's state. The readers are adaptor code, which is exemption category 3 of [the Lean guide](../guides/lean-aeneas.md#changes-exempt-from-lean-verification). The command does not call the `quint` CLI, because the fast gates do not install it.

A `target_crate` the command does not recognise counts as another package. A crate name in a source that is no package of the repository (`std`, `tokio`) names nothing.

| Lean theorem | Statement | Quint |
|---|---|---|
| `interface_needs_black_box` | `replay_verdict .Interface h s = ok .Allowed ↔ h = .External ∧ s = .Public` | `interfaceNeedsExternal`, `interfaceNeedsLibraries` |
| `verdict_matches_claim` | `replay_verdict k h s = ok .Allowed ↔ (k = .Interface ↔ (h = .External ∧ s = .Public))` | `replayCode`, `provesInterface` |
| `understated_iff_proves_interface` | For `k ≠ .Interface`, `KindUnderstated` exactly when `h = .External ∧ s = .Public` | `noUnderstatedKind`, `understatedEarned` |
| `library_crate_public` | `package_surface` maps a library crate to `Public` and another package to `Internal` | `surface` |
| `replay_surface_spec`, `one_internal_item_denies_interface` | The surface is `Internal` exactly when one item is, and one such item rejects an external interface replay | `surface`, `interfaceNeedsLibraries` |
| `undeclared_rejected` | A spec passes the header check exactly when it declares a kind | `everySpecDeclared` |
| `test_support_not_counted` | `package_surface` maps a test-support crate to `Public`: it does not count | `supportNotCounted` (`spec_kind_support.qnt`) |
| `support_verdict_iff` | A declaration is `Allowed` exactly when all three facts hold | `misdeclaredReported` (`spec_kind_support.qnt`) |
| `driven_surface_public` | A replay is public only when its packages are public and one of them is a library crate | `surface` |
| `undeclared_support_counts`, `misdeclared_support_counts` | Without the declaration, or with one whose facts fail, the package is another package | `supportNotCounted` (`spec_kind_support.qnt`) |
| `pair_verdict_spec`, `one_own_variable_distinguishes` | A dimension of a pair is `Allowed` exactly when the `impl` side has a variable of its own, and `PairUndistinguished` otherwise | `undistinguished`, `pairDistinguished` |
| `contract_invariant_verdict_spec`, `one_impl_variable_rejects_the_contract_invariant` | The contract's invariant is `Allowed` exactly when it reads no variable of the `impl` spec | `contractReadsImpl`, `contractInvariantOwn` |
| `contract_invariant_scope_spec`, `empty_invariant_rejected` | The contract's invariant is `Allowed` exactly when it reads a state variable of the contract | `contractEmpty`, `contractInvariantEmpty` |
| `pair_link_verdict_allowed`, `broken_link_rejected`, `contract_name_needs_declaration` | A declaration is `Allowed` exactly when it is mutual and pairs an `interface` spec with an `impl` spec; a `<stem>_contract.qnt` outside one is undeclared or unmatched | `oneSidedReported`, `danglingReported`, `kindsReported`, `undeclaredSplitReported`, `unmatchedReported` (`spec_kind_pair.qnt`) |
| `hint_total` | `Allowed` has no hint, and every rejection has one | every code has a `fix:` line |

## 5. Quint model and replay

`tools/xtask/specs/spec_kind.qnt` declares `// spec-kind: boundary`: it models a tool, which is not a library crate. The repository starts with two specs that declare `impl`.

| Quint | Rust |
|---|---|
| `specs` (`absent`, `none` or a kind per path) | The `.qnt` files and their `// spec-kind:` lines, read by `spec_kind::specs` |
| `replays` (`spec`, `host`, `extra`): a replay names `lib-a` and at most one more package | `mbt-replays/*.json` (`spec`, `source`, `target_crate`) and the crates the source uses, read by `spec_kind::replays` |
| `LIBRARIES` | The packages under `crates/` with a library target in `cargo metadata` |
| `surface`, `replayCode` | `package_surface`, `replay_surface`, `replay_verdict` |
| `provesInterface` | `replay_verdict` on `Host::External` and `Surface::Public` |
| `found` (header part) | `header_verdict` |
| `violations`, `passes` | The `[CODE] <path>:` lines on stderr and the exit code |
| `addSpec`, `annotate`, `addReplay` | Writing a spec file, its header (`none` deletes it), and a positive registration with its source |
| `declaresPair`, the `PAIR_UNDECLARED` and `PAIR_UNMATCHED` part of `found` | The `// spec-pair:` lines the replay writes on `c.qnt` and `c_contract.qnt` when they are an `impl` and an `interface`, and `pairing::pairing`; `pairNamesTest` passes through `c_contract.qnt` alone and through two `interface` specs |
| `merged`, `merge`, `separate` (`separate` only in the runs; `step` leaves it out, since it only undoes a `merge`): the dimensions in which the contract `c_contract.qnt` observes every variable of `c.qnt`, `leak`, a contract invariant that reads a variable of `c.qnt`, and `empty`, a contract invariant that is `true` | The `var` lines and invariant of `c_contract.qnt`, and the `State` its replays compare |

`tools/xtask/tests/spec_kind_mbt.rs` writes each trace state as a repository in its own directory. Each repository holds a Cargo workspace (`crates/lib-a`, `crates/lib-b`, `examples`), a tool in its own workspace (`tools/demo-tool`), the specs, and the registrations and their sources. Every registration has `target_crate` `lib-a`, and its source names the replay's other package by `use` only. The test then runs the real binary on it and compares the passing flag and the set of `(code, path)` pairs with the model at every step. `spec_kind_traces_cover_every_verdict` fails when a `Verdict` variant is never replayed.

The traces are generated by `tools/xtask/examples/spec_kind_trace.rs`, which runs the pinned `quint test` on the model and on seven mutants (`--check` compares instead of writing). Each negative control asserts the run, the step and the report entry only the command has:

| Negative control | Mutant of the model | First divergence |
|---|---|---|
| `interface_accepts_in_crate` | An interface spec admits an in-crate replay | `inCrateInterfaceTest[2]`: `INTERFACE_REPLAY_IN_CRATE crates/lib-a/specs/a.qnt` |
| `interface_accepts_non_library` | Every replay is public | `examplesInterfaceTest[2]`: `INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/b.qnt` |
| `undeclared_accepted` | A spec without a header passes | `undeclaredTest[1]`: `KIND_UNDECLARED crates/lib-b/specs/c.qnt` |
| `understated_accepted` | A `boundary` or `impl` spec admits a replay that proves `interface` | `understatedTest[1]`: `KIND_UNDERSTATED crates/lib-a/specs/a.qnt` |
| `pair_accepted` | A pair whose contract observes every variable of the `impl` spec passes | `pairTest[5]`: `PAIR_UNDISTINGUISHED crates/lib-b/specs/c_contract.qnt` |
| `contract_invariant_accepted` | A contract invariant that reads a variable of the `impl` spec passes | `pairTest[9]`: `CONTRACT_INVARIANT_READS_IMPL crates/lib-b/specs/c_contract.qnt` |
| `contract_invariant_empty_accepted` | A contract invariant that reads nothing passes | `pairTest[13]`: `CONTRACT_INVARIANT_EMPTY crates/lib-b/specs/c_contract.qnt` |

Bounds: three spec paths, four packages (two library crates, the examples, a tool), both hosts and all three kinds. A replay names `lib-a` plus at most one other package, which keeps Apalache within budget: a set of packages per replay took over 110 s at 4 steps. The contract pair adds a fourth path and the `merged` set, and Apalache went from 22 s to 180 s at 6 steps. `step` leaves `separate` out (it only undoes a `merge`, so the bounded reachable states stay the same), and `quint-verify/spec_kind.json` sets 5 steps (6 in a full run): every finding is reached within 5, the deepest being `PAIR_UNDISTINGUISHED` on compared fields (two specs, two replays, one `merge`). Measured locally on a shared machine: Apalache takes 29 to 30 s at 5 steps (90 s timeout) and 50 to 60 s at 6 steps (180 s full timeout), the mutants that drop `PAIR_UNDISTINGUISHED`, `CONTRACT_INVARIANT_READS_IMPL` or `CONTRACT_INVARIANT_EMPTY` fail at 5 steps, and `quint run` with 20,000 samples of 8 steps finds no violation.

### 5.1 Test-support crates

`tools/xtask/specs/spec_kind_support.qnt` is a separate module with its own `quint-verify/` registration, so that `spec_kind.qnt` keeps its Apalache budget. It holds the `interface` spec `a.qnt`, replayed from an external test crate through `lib-b`, and the package `demo-support`. `facts` holds what is true of `demo-support`: `declared`, `published`, `normal` (a normal dependency of `lib-b`; a dev-dependency otherwise), `product` (it depends on `lib-a`) and `used` (the replay uses it). `turnOn` and `turnOff` change one fact. The invariants `misdeclaredReported` and `supportNotCounted` are written from the facts, not from the model's `holds` and `counts`.

`tools/xtask/tests/spec_kind_support_mbt.rs` writes each state as a repository (`tools/demo-support` in the root workspace) and compares the real report with the model's at every step. `tools/xtask/examples/spec_kind_support_trace.rs` generates the traces:

| Negative control | Mutant of the model | First divergence |
|---|---|---|
| `normal_dependency_accepted` | A declared crate that is a normal dependency holds | `supportTest[3]`: `INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/a.qnt` and `TEST_SUPPORT_MISDECLARED tools/demo-support/Cargo.toml` |
| `published_accepted` | A declared crate that is published holds | `supportTest[5]`: the same two entries |
| `product_dependency_accepted` | A declared crate that depends on a library crate holds | `supportTest[7]`: the same two entries |
| `undeclared_support_accepted` | A crate used without the declaration does not count | `supportTest[1]`: `INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/a.qnt` |

Bounds: one spec, one support crate and five facts, so every combination is reached within 5 steps. `quint-verify/spec_kind_support.json` sets 8 steps (10 in a full run). Measured locally on a shared machine: Apalache takes 5 s at 8 steps and 10 s at 10 steps, each of the three mutants fails at 8 steps, and `quint run` with 20,000 samples of 10 steps finds no violation.

### 5.2 Pair declarations

`tools/xtask/specs/spec_kind_pair.qnt` is a separate module with its own `quint-verify/` registration. It holds the `impl` spec `x.qnt`; `facts` says whether `x_contract.qnt` exists (`contract`, and `contractImpl` for an `impl` kind), which `// spec-pair:` lines the two have (`xDeclares`, `contractDeclares`, `contractElsewhere` for the missing `w.qnt`), and whether the unmatched `z_contract.qnt` exists (`orphan`). The invariants are written from the facts.

`tools/xtask/tests/spec_kind_pair_mbt.rs` writes each state as a repository and compares the real report with the model's at every step; `tools/xtask/examples/spec_kind_pair_trace.rs` generates the traces:

| Negative control | Mutant of the model | First divergence |
|---|---|---|
| `undeclared_split_accepted` | A split by name with no declaration passes | `pairDeclarationTest[1]`: `PAIR_UNDECLARED crates/lib-a/specs/x_contract.qnt` |
| `one_sided_accepted` | A contract that names a mechanism that does not name it back passes | `pairDeclarationTest[2]`: `PAIR_ONE_SIDED crates/lib-a/specs/x_contract.qnt` |
| `dangling_accepted` | A contract that names a missing file passes | `pairDeclarationTest[6]`: `PAIR_DANGLING crates/lib-a/specs/x_contract.qnt` |
| `kinds_accepted` | A mutual declaration of two `impl` specs passes | `pairDeclarationTest[4]`: `PAIR_KINDS` on both files |
| `unmatched_accepted` | A `<stem>_contract.qnt` with no `<stem>.qnt` passes | `pairDeclarationTest[10]`: `PAIR_UNMATCHED crates/lib-a/specs/z_contract.qnt` |

Bounds: one mechanism, two contracts and six facts, so every combination is reached within 6 steps. `quint-verify/spec_kind_pair.json` sets 8 steps (10 in a full run). Measured locally on a shared machine: Apalache takes 7 s at 8 steps and 6 s at 10 steps, each of the three mutants fails at 8 steps, and `quint run` with 20,000 samples of 10 steps finds no violation.
