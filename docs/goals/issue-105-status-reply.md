# Goal G0issue105: classic StatusReplySpec

English | [日本語](issue-105-status-reply.ja.md)

[GitHub #105](https://github.com/fraktor-io/fraktor-rs/issues/105) targets the 9 cases of Pekko v1.7.1's [Scala classic StatusReplySpec](https://raw.githubusercontent.com/apache/pekko/v1.7.1/actor-tests/src/test/scala/org/apache/pekko/pattern/StatusReplySpec.scala). The ledger node is `actor-tests/src/test/scala/org/apache/pekko/pattern/StatusReplySpec.scala`. On the Rust side, `crates/fraktor-actor/tests/status_reply_spec.rs` has 9 cases with 0 exclusions. Base commit: `cbfb4a118fa81ea0eb2dac4ec7fa5c07f35679a7`.

## Target Nodes

| id | Rust integration test | Upstream case count |
| --- | --- | --- |
| `actor-tests/src/test/scala/org/apache/pekko/pattern/StatusReplySpec.scala` | `crates/fraktor-actor/tests/status_reply_spec.rs` | 9 |

## Upstream Case Mapping

| Scala upstream | Rust | Observed result |
| --- | --- | --- |
| `pattern match success` | `success_payload_downcasts_to_the_stored_string_type_and_rejects_int` | Type-erased success value: `i32` downcast fails, `&'static str` downcast succeeds and matches `"woho!"` |
| `pattern match success (Ack)` | `ack_success_payload_downcasts_to_the_ack_unit_struct` | Success payload of `StatusReply::ack()` downcasts to public `StatusReplyAck` and equals the unit value |
| `not throw exception if null` | `null_reply_is_neither_success_nor_error` | `StatusReply::match_reply(None)` matches neither success nor error |
| `pattern match error with text` | `text_error_reply_carries_a_concrete_error_message` | Failure state, concrete `ErrorMessage` with text `"boho!"` |
| `pattern match error with exception` | `typed_error_reply_carries_the_original_exception` | Failure state, original `TestException` with text `"boho!"` |
| `flatten a Future[StatusReply]` | `flatten_status_future_unwraps_value_ack_and_both_error_kinds` | Checks all 4 upstream branches (success value, Ack, text error, typed error) in 1 test; pre-reply failures return the same error |
| `askWithStatus unwrap success` | `ask_with_status_unwraps_success_value` | Real delivery, reply to the saved sender, and unwrapped success value |
| `askWithStatus unwrap Error with message` | `ask_with_status_unwraps_text_error` | Same delivery and reply path, `ErrorMessage` and text inside `StatusAskError::Reply` |
| `askWithStatus unwrap Error with exception` | `ask_with_status_unwraps_original_exception` | Same delivery and reply path, original `TestException` and text inside `StatusAskError::Reply` |

Scala's `null` maps to `None` of `Option<&StatusReply>` in Rust. `StatusReply::match_reply` is tested with empty input, success, text error, and typed error, checking extracted types and values. The flatten test directly polls a ready `Future` via `poll_ready`. When the `Future` fails before a reply arrives, it verifies that the input and output `Arc` point to the same error. The 3 `ask` cases register a `TestProbe` in a real `FraktorSpec` `ActorSystem`, receive the 3-second deadline-bounded ask request via `expect_msg`, reply to the saved sender, and retrieve the result with `try_await_result`.

## Evidence Before Production Changes

Without modifying production code at base `cbfb4a118fa81ea0eb2dac4ec7fa5c07f35679a7`, the 9 tests were added, formatted per additional instruction 2, and re-run. `git diff HEAD -- crates/fraktor-actor/src` was empty.

### Command and Result

| Item | Value |
| --- | --- |
| Command | `cargo test -p fraktor-actor --test status_reply_spec` |
| Base SHA | `cbfb4a118fa81ea0eb2dac4ec7fa5c07f35679a7` |
| Exit code | 101 (compile-red) |
| Declared cases | 9 |
| Executed cases | 0 (not executed due to compile failure) |
| Red rationale | 7 diagnostics from missing production APIs; no test typos, fixture defects, or environment failures |

All 7 diagnostics were caused by production APIs planned for the next stage not yet existing in `adaptor`:

- E0432 `unresolved import fraktor_actor::adaptor::StatusReplyAck` (`status_reply_spec.rs:18`)
- E0599 `ack` not found (`status_reply_spec.rs:51`, `status_reply_spec.rs:97`)
- E0599 `flatten_status_future` not found (`status_reply_spec.rs:92`, `status_reply_spec.rs:97`, `status_reply_spec.rs:101`, `status_reply_spec.rs:106`)

### Raw Output (stdout/stderr)

The formatted new log was saved under the run directory at `runs/20261122-173751-github-105-orca-73-1-no-ha-rus-rdr2n3/reports/.../status_reply_spec.formatted.out` (historical record prior to old workflow decommission, untracked in git; pre-decommission commit `20d5607d3744`). stdout and stderr were written to the same file and embedded verbatim below: 7418 bytes, 144 lines, SHA-256 `cfcc30fe162e11bef457fc8993dd8d2750df05c2c57824dca2cf2e9c9001ccb8`. Extracting the fenced block confirmed byte-for-byte identity with the saved log. Exit code 101 was recorded separately in `status_reply_spec.formatted.exit-code` in the same directory.

```text
   Compiling fraktor-actor v0.0.0 (<worktree>/crates/fraktor-actor)
error[E0432]: unresolved import `fraktor_actor::adaptor::StatusReplyAck`
  --> crates/fraktor-actor/tests/status_reply_spec.rs:18:5
   |
18 | use fraktor_actor::adaptor::StatusReplyAck;
   |     ^^^^^^^^^^^^^^^^^^^^^^^^--------------
   |                             |
   |                             no `StatusReplyAck` in `adaptor`
   |
help: a similar name exists in the module
   |
18 - use fraktor_actor::adaptor::StatusReplyAck;
18 + use fraktor_actor::adaptor::StatusReply;
   |

error[E0599]: no associated function or constant named `ack` found for struct `StatusReply` in the current scope
  --> crates/fraktor-actor/tests/status_reply_spec.rs:51:28
   |
51 |   let reply = StatusReply::ack();
   |                            ^^^ associated function or constant not found in `StatusReply`
   |
note: if you're trying to build a new `StatusReply` consider using one of the following associated functions:
      StatusReply::success
      StatusReply::error_message
      StatusReply::error
  --> crates/fraktor-actor/src/adaptor/status_reply.rs:21:3
   |
21 |   pub fn success(value: impl Any + Send + Sync) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
26 |   pub fn error_message(message: impl Into<String>) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
31 |   pub fn error(error: impl Error + Send + Sync + 'static) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

error[E0599]: no associated function or constant named `flatten_status_future` found for struct `StatusReply` in the current scope
  --> crates/fraktor-actor/tests/status_reply_spec.rs:92:39
   |
92 |   let value = poll_ready(StatusReply::flatten_status_future(core::future::ready(StatusReply::success("woho"))))
   |                                       ^^^^^^^^^^^^^^^^^^^^^ associated function or constant not found in `StatusReply`
   |
note: if you're trying to build a new `StatusReply` consider using one of the following associated functions:
      StatusReply::success
      StatusReply::error_message
      StatusReply::error
  --> crates/fraktor-actor/src/adaptor/status_reply.rs:21:3
   |
21 |   pub fn success(value: impl Any + Send + Sync) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
26 |   pub fn error_message(message: impl Into<String>) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
31 |   pub fn error(error: impl Error + Send + Sync + 'static) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

error[E0599]: no associated function or constant named `flatten_status_future` found for struct `StatusReply` in the current scope
  --> crates/fraktor-actor/tests/status_reply_spec.rs:97:29
   |
97 |     poll_ready(StatusReply::flatten_status_future(core::future::ready(StatusReply::ack()))).expect("flattened ack");
   |                             ^^^^^^^^^^^^^^^^^^^^^ associated function or constant not found in `StatusReply`
   |
note: if you're trying to build a new `StatusReply` consider using one of the following associated functions:
      StatusReply::success
      StatusReply::error_message
      StatusReply::error
  --> crates/fraktor-actor/src/adaptor/status_reply.rs:21:3
   |
21 |   pub fn success(value: impl Any + Send + Sync) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
26 |   pub fn error_message(message: impl Into<String>) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
31 |   pub fn error(error: impl Error + Send + Sync + 'static) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

error[E0599]: no associated function or constant named `ack` found for struct `StatusReply` in the current scope
  --> crates/fraktor-actor/tests/status_reply_spec.rs:97:84
   |
97 |     poll_ready(StatusReply::flatten_status_future(core::future::ready(StatusReply::ack()))).expect("flattened ack");
   |                                                                                    ^^^ associated function or constant not found in `StatusReply`
   |
note: if you're trying to build a new `StatusReply` consider using one of the following associated functions:
      StatusReply::success
      StatusReply::error_message
      StatusReply::error
  --> crates/fraktor-actor/src/adaptor/status_reply.rs:21:3
   |
21 |   pub fn success(value: impl Any + Send + Sync) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
26 |   pub fn error_message(message: impl Into<String>) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
31 |   pub fn error(error: impl Error + Send + Sync + 'static) -> Self {
   |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

error[E0599]: no associated function or constant named `flatten_status_future` found for struct `StatusReply` in the current scope
   --> crates/fraktor-actor/tests/status_reply_spec.rs:101:29
    |
101 |     poll_ready(StatusReply::flatten_status_future(core::future::ready(StatusReply::error_message("boo"))))
    |                             ^^^^^^^^^^^^^^^^^^^^^ associated function or constant not found in `StatusReply`
    |
note: if you're trying to build a new `StatusReply` consider using one of the following associated functions:
      StatusReply::success
      StatusReply::error_message
      StatusReply::error
   --> crates/fraktor-actor/src/adaptor/status_reply.rs:21:3
    |
 21 |   pub fn success(value: impl Any + Send + Sync) -> Self {
    |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
 26 |   pub fn error_message(message: impl Into<String>) -> Self {
    |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
 31 |   pub fn error(error: impl Error + Send + Sync + 'static) -> Self {
    |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

error[E0599]: no associated function or constant named `flatten_status_future` found for struct `StatusReply` in the current scope
   --> crates/fraktor-actor/tests/status_reply_spec.rs:106:29
    |
106 |     poll_ready(StatusReply::flatten_status_future(core::future::ready(StatusReply::error(TestException("boo")))))
    |                             ^^^^^^^^^^^^^^^^^^^^^ associated function or constant not found in `StatusReply`
    |
note: if you're trying to build a new `StatusReply` consider using one of the following associated functions:
      StatusReply::success
      StatusReply::error_message
      StatusReply::error
   --> crates/fraktor-actor/src/adaptor/status_reply.rs:21:3
    |
 21 |   pub fn success(value: impl Any + Send + Sync) -> Self {
    |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
 26 |   pub fn error_message(message: impl Into<String>) -> Self {
    |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
...
 31 |   pub fn error(error: impl Error + Send + Sync + 'static) -> Self {
    |   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Some errors have detailed explanations: E0432, E0599.
For more information about an error, try `rustc --explain E0432`.
error: could not compile `fraktor-actor` (test "status_reply_spec") due to 7 previous errors
```

## Explanation of Expected Red

In stage 1, tests were written against the production APIs planned for the subsequent stage (`StatusReply::ack()`, public `StatusReplyAck`, `StatusReply::flatten_status_future`). Because none of these existed at the base commit, no local definitions were added in the test; the compile failure from missing production APIs was recorded as the expected outcome. The 7 missing items were 1 unresolved import for `StatusReplyAck` and 6 unimplemented method calls to `ack` and `flatten_status_future`. 0 tests ran, so runtime pass/fail of the 9 cases was unverified at that time. Stage 1 covered only test addition and red evidence; production implementation happened in the subsequent stage below.

Prior to capturing the unformatted revision that switched `flatten_status_future` from ask-specific `.try_await_result` to direct polling of a standard `Future`, raw output of the initial revision was also preserved. That initial revision had the same untouched production code and base commit, exiting 101 with the same 7 diagnostics (1 `StatusReplyAck` E0432, 2 `ack` E0599, 4 `flatten_status_future` E0599), differing only in pre-edit line numbers (`status_reply_spec.rs:20`, `:53`, `:94`, `:99`, `:99`, `:104`, `:109`). The unformatted revised version was re-captured against the same untouched production code, yielding the same 7 diagnostics at post-edit line numbers (`:18`, `:51`, `:92`, `:96`, `:96`, `:100`, `:105`).

In the post-formatting re-capture of stage 1, diagnostic positions became `:18`, `:51`, `:92`, `:97`, `:97`, `:101`, and `:106`. The 7 missing-API diagnostics, exit code 101, 9 declared cases, and 0 executed cases remained unchanged. The raw output above shows that final pre-implementation run. Both `rustfmt --check crates/fraktor-actor/tests/status_reply_spec.rs` and `cargo fmt --check` exited 0 with no formatting diffs (emitting only stable warnings about existing nightly-only config options). Previous logs `status_reply_spec.v1.out`, `status_reply_spec.rev2.out`, and `status_reply_spec.verify.out` were retained without overwriting in the same archive directory.

## Scope Left Unverified in Stage 1

- Runtime pass/fail of the 9 assertions was unverified in stage 1 (0 executed) due to missing production APIs. Confirming all 9 cases pass after API implementation was deferred to the next stage.
- Ledger updates, changes to existing #103 tests/docs, PR creation, external publication, and modifying the canonical `main` checkout were out of scope for stage 1 and not performed there.

The runtime pass/fail results left unverified in stage 1 and the ledger update performed in the next stage are recorded below. Existing #103 tests/docs, PRs, external publication, and the canonical `main` checkout were not modified.

## Implementation and Verification (After Production Changes)

A minimal implementation was added, and all 9 target tests plus the 6 existing tests passed. Afterward, full `actor` and `testkit` test suites and quality checks were run, followed by the ledger update, `needs` closure and 7-goal `rollup` verification, and recording results in this goal document.

### Minimal Implementation

- `crates/fraktor-actor/src/adaptor/status_reply_ack.rs` (new): defines public unit struct `StatusReplyAck` (`Clone, Copy, Debug, PartialEq, Eq`).
- `crates/fraktor-actor/src/adaptor.rs`: declares private module `status_reply_ack` and re-exports via `pub use`.
- `crates/fraktor-actor/src/adaptor/status_reply.rs`:
  - Added `StatusReply::ack()` as `Self::success(StatusReplyAck)`.
  - `StatusReply::match_reply` returns a reference to the value or concrete error when a reply is present, and `None` for empty input.
  - `StatusReply::flatten_status_future` accepts a `Future` outputting `Result<StatusReply, Arc<dyn Error + Send + Sync>>`, unwrapping the inner result when a reply arrives and returning the original error if the `Future` itself fails.
- Existing `success`/`error_message`/`error`, `get_value`/`get_error`, `ask_with_status`, `StatusAskFuture`, deadline-bounded ask, and `result(&self)` were not modified.

### Measured Results

| Command | Passed | Failed | Ignored | Result |
| --- | --- | --- | --- | --- |
| `cargo test -p fraktor-actor --test status_reply_spec --test status_reply_test` | 15 (spec 9, test 6) | 0 | 0 | Exit 0 |
| `cargo test -p fraktor-actor` | 267 | 0 | 0 | Exit 0 |
| `cargo test -p fraktor-testkit` | 61 | 0 | 0 | Exit 0 |
| `cargo fmt --check` | — | — | — | Exit 0 (nightly-only config warnings only) |
| `cargo clippy --workspace --all-targets -- -D warnings` | — | — | — | Exit 0 |

Full-suite test counts sum passed, failed, and ignored across every `test result` line for each command (including doc-tests: 30 lines for `actor`, 7 lines for `testkit`), rather than substituting the 15 target tests.

After translating `Ack`'s rustdoc to English, `cargo run --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- --format json crates/fraktor-actor` exited 0 with `clean: true`, 109 files, 0 violations, and 0 parse failures (including the `rustdoc` rule).

Ledger commands:

- `check_needs.py --goal G0issue105`: 1 node, `needs` closure OK, exit 0.

`uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal <goal>` was executed individually for the following 7 goals. Green counts are taken from each goal's status breakdown line rather than the global total.

| Goal | Nodes | Green | Verdict | Exit code |
| --- | --- | --- | --- | --- |
| `G0issue105` | 1 | 1 | Complete: all nodes green or `do_not_port` | 0 |
| `G0a` | 2 | 2 | Complete: all nodes green or `do_not_port` | 0 |
| `G0b` | 4 | 4 | Complete: all nodes green or `do_not_port` | 0 |
| `G0c` | 2 | 2 | Complete: all nodes green or `do_not_port` | 0 |
| `G0d` | 2 | 2 | Complete: all nodes green or `do_not_port` | 0 |
| `G0e` | 2 | 2 | Complete: all nodes green or `do_not_port` | 0 |
| `G0f` | 2 | 2 | Complete: all nodes green or `do_not_port` | 0 |

### Ledger Update

At issuance, the target Scala node was recorded under TAKT goal `68f64af2-9718-4e70-b4ce-dd80fe805e50`. Tagging the goal in the ledger at issuance is used by `fraktor-porting-ng` to select porting targets. Here, `simple` was used to split pre-implementation red evidence into an independent task, and the tag and actual measurements were recorded in the ledger after verifying the port and regressions in stage 2.

Only the single Scala `StatusReplySpec.scala` node in `ledger/nodes.yaml` was updated to `status: green`, `cases: total/ported/passing = 9 each, excluded: []`, `rust.crate: fraktor-actor`, `rust.test_file: crates/fraktor-actor/tests/status_reply_spec.rs`, and `goal: G0issue105`. Java nodes, existing goals, and capabilities were not modified. Exclusions: 0.

### Status of Pre-Change Raw Output

The raw output in the evidence section records running the stage 1 tests before production changes. After PR review, empty input via the production matching API and pre-reply failure in flattening were also verified within the same 9 cases.
