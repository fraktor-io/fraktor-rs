# Migration to Pekko v2.0.0 (Batch 1): 9 Ported Nodes

English | [日本語](batch-1.ja.md)

This document records the verification of already-ported (`green`) nodes against Apache Pekko v2.0.0 and the porting of cases changed or added in v2.0.0. The baseline switch itself is handled in PR #166. This record backs the ledger updates built on top of it.

## Verification method

- Upstream commits: `v1.7.1` is `9a54d1294c3ac7821bbed3c940769c3d5027d1ff`, and `v2.0.0` is `9fbd2283b1cf701c90a1223bf621942c191db61f`. Both were verified against a full-history clone of `apache/pekko`.
- Ancestry: `git merge-base --is-ancestor v1.7.1 v2.0.0` is false; `v1.7.1` is not an ancestor of `v2.0.0`. Their merge base is `0ca804c7afe9b785ab9e4b5d043e62672d2355e0` (2025-07-27, #1963). Both branches were compared from that base: `0ca804c7af..v1.7.1` (175 commits) and `0ca804c7af..v2.0.0` (1,154 commits).
- For each node, both the test file and its corresponding implementation files were inspected using `git log --follow -M <range> -- <path>` and `git diff -M v1.7.1 v2.0.0 -- <path>`. Identical fixes present on both branches were confirmed via `git patch-id`.
- Added and modified cases were ported commit by commit. Each v2.0.0 test was added and run first, recording whether it failed red or passed immediately. Production code was then updated to turn red tests green. For tests that passed immediately, a negative control (temporarily breaking production code and reverting) confirmed the test enforces the contract. Negative-control mutations are not included in the final diff.

## Summary

| Node (`actor-tests/src/test/...`) | Cases (`v1.7.1` to `v2.0.0`) | Upstream commits | Result |
|:---|:---:|:---|:---|
| `java/.../actor/AbstractFSMActorTest.java` | 1 to 1 | `ec27d6dd8c` #2724, `96b716b6fb` #3191, `4ae53394ac` #3295 | No behavioral diff (JUnit 5 migration and Java syntax) |
| `java/.../actor/AbstractFSMWithStashActorTest.java` | 1 to 1 | `90b02d6068` #3475 (`1.x` side: `32f6cb2c01` #3477; `AbstractFSM.scala` change shares the same `patch-id`) | No behavioral diff |
| `scala/.../util/VersionSpec.scala` | 8 to 8 (+1 assertion line) | `640e790be5` #3154 | Already green |
| `scala/.../event/EventStreamSpec.scala` | 17 to 18 | `25f8b12436` #3658 | Already green |
| `scala/.../event/MarkerLoggingSpec.scala` | 2 to 4 | `c0e9406bfd` #3263 | Red, then fixed production code to green |
| `scala/.../util/ByteIteratorSpec.scala` | 1 to 2 | `f481c59dd9` #2952 | Red, then fixed production code to green |
| `scala/.../actor/ActorPathSpec.scala` | 15 to 18 | `e336453c66` #3542 | Red (missing public function), added 1 function to green |
| `scala/.../pattern/StatusReplySpec.scala` | 9 to 20 | `6287b9de07` #3271, `f1a36ba76b` #2796, `037b88ad29` #2812 | `toString` already green; 10 constructor cases red, then fixed production code to green |
| `scala-2.13+/.../util/ByteStringBuilderScala213PlusSpec.scala` | 3 to 5 | `f2b677dfa0` #1986 (moved to `scala/`), `fef71efd85` #3539 | Relocated; 2 new cases already green |

The source header of each Rust test file was updated to the v2.0.0 SHA, retaining the original v1.7.1 SHA and annotating the upstream v2.0.0 commits.

## Per-node records

### AbstractFSMActorTest and AbstractFSMWithStashActorTest (G0issue162)

- Tests: v2.0.0 changes consist only of JUnit 5 migration (`@RegisterExtension`, `PekkoJUnitJupiterActorSystemResource`), replacing `String.format` with `formatted`, and `@SuppressWarnings`. Cases and observations are unchanged. The stash test was added by parallel commits on each branch (`32f6cb2c01` #3477 on `1.x`, `90b02d6068` #3475 on `2.0`). Within the compared files (`AbstractFSM.scala` and this test file), `git patch-id --stable` matches on `AbstractFSM.scala` (`5e5df93d037d` on both). Outside the compared scope, 5 other files including `PersistentActor.scala` also match. The full commits (`4769252bc6cf` vs `94748091843a`) and test file diffs (`ed281470c285` vs `694536f1f2de`) differ only in JUnit 4 (`JUnitSuite`, `@ClassRule`) versus JUnit 5 (`@RegisterExtension`) scaffolding and `@SuppressWarnings`; the single test case and its observations are identical. #3477 omits the Java compilation check file `actor-tests/.../JavaSubclassCompilationCheck.java` present in #3475.
- Implementation: changes to `AbstractFSM.scala` replace Java functional interface names (removing `FI` in `8e21fd0269`, updating `japi.Pair` in `7209bc8fd7`) and remove deprecated `setTimer` (`2323878ae1`). `Stash.scala` has only a `prepend` type change and a typo fix. `DeathWatch.scala` adds only `@unused`. None affects the observations of the 2 ported cases.
- Requirements carried forward to subsequent FSM suites (outside these 2 cases):
  - `63d22b60fe` #3096: FSM watches listeners registered via `SubscribeTransitionCallBack` and `Listen` using `watchWith` and automatically unregisters them on termination. If already watching the target, it logs a warning and does not auto-unregister. This becomes observable when porting `FSMTransitionSpec`.
  - `2323878ae1`: deprecated `setTimer` was removed. Recount v2.0.0 cases before porting `FSMTimingSpec`.
- Result: `cargo test -p fraktor-actor --test abstract_fsm_actor_test --test abstract_fsm_with_stash_actor_test` passes 1 case each.

### VersionSpec (G0issue139)

- `640e790be5` #3154 fixed release vs pre-release comparison in `Version.compareTo` (changing `if` to `else if`) and added one assertion line `Version("1.2.0") should be > Version("1.2.0-M1")` to `compare extra`. The case count remains 8.
- Rust `Version` already ordered versions without qualifiers above pre-releases from the initial port, so all 8 cases passed immediately.
- Negative control: reverting release vs pre-release comparison to v1.7.1 string comparison fails `compare_extra` on the added line (`version_spec.rs:83`).

### EventStreamSpec (G0f)

- `25f8b12436` #3658 added the case "remove one unrelated subscription or all subscriptions for the same actor". Upstream implementation changes were doc comments only.
- Constructed with `new EventStream(system, false)` (no debug, no unsubscriber) matching upstream. Removes only the `M` subscription from `{M, String}`, then removes all remaining subscriptions via `unsubscribe_all`.
- Passed immediately (18 passed). Negative control: mutating `unsubscribe(subscriber, class)` to remove all subscriptions fails the new case (along with several existing cases).

### MarkerLoggingSpec (G0issue108)

- `c0e9406bfd` #3263 updated `MarkerLoggingAdapter.format1` to unpack array arguments element by element (`: _*`), adding 2 cases: `info(LogMarker.Security, "{} {} {}", Array("a", "b", "c"))` produces `a b c`, and `Array(1, 2, 3)` produces `1 2 3`.
- Red: `cargo test -p fraktor-actor --test marker_logging_spec` exited 101 with 2 E0599 errors (`LogMarkerAdapter::info_with_args` missing). Test commit: `0db2c2c`.
- Green: `a7380bb` passes all 4 cases.
- Negative control: formatting the entire slice as a single argument (`ArraySeq(a, b, c)`) into the first `{}` produces `ArraySeq(a, b, c) {} {}` and fails both new cases.
- `TestEvent.Mute(EventFilter.info())` was omitted for the same reason as the existing "add markers to logging" case: the port's `EventFilter` has no `Info` variant, and `Mute` only suppresses console output without affecting subscriber delivery. Extending this treatment to the 2 new cases is not a case exclusion.
- Added public API: `LogMarkerAdapter::info_with_args<A: fmt::Display>(&self, marker: LogMarker, template: &str, args: &[A])`.
  - Scope: adds one method to `kernel::actor::Logging::LogMarkerAdapter`. Reuses `log_publisher::format_template` as `pub(crate)` without exporting it outside the crate.
  - Impact on existing callers: none. `info(marker, message)` and `error` signatures and behavior are unchanged.
  - Why existing APIs cannot express this: `LogMarkerAdapter::info` accepts only preformatted strings. `LogPublisher::log` formats runtime templates but cannot attach markers. Rust's `format!` requires compile-time format literals and does not implement Pekko's `{}` rules (leaving unfilled `{}` placeholders intact and appending ` WARNING arguments left: <n>` for excess arguments).
  - Intentional difference: Pekko accepts a single array argument. Because Rust lacks variadic arguments and runtime-typed `Any` arrays, the port accepts a slice directly; non-primitive and primitive arrays correspond to `&[&str]` and `&[i32]`.

### ByteIteratorSpec (G0issue130)

- `f481c59dd9` #2952 added a fast path to `MultiByteArrayIterator`'s `getShort`, `getInt`, and `getLong` when the read fits in one chunk, and added a case verifying agreement with `ByteArrayIterator` across all split points, offsets, and byte orders. Other commits on the same file (`246fae4fb8` #3300 switching `otherIndexOf` to a method handle, `9dfca01566` #3348, and `870d4499cc` #2235 import ordering) do not change the first case's assertions.
- Red: exited 101 with E0432 (`ByteOrder` missing) and E0599 (`get_short`, `get_int`, `get_long` missing). Test commit: `a4e0da4`.
- Green: `7b97929` passes both spec cases and adds 3 unit tests.
- Added public API: `kernel::byte_iterator::ByteOrder` (`BigEndian`, `LittleEndian`) and `ByteIterator::get_short`, `get_int`, `get_long` returning `Option<i16>`, `Option<i32>`, and `Option<i64>`.
- Intentional difference: Pekko throws `NoSuchElementException` when remaining bytes are insufficient. The port returns `None` without consuming bytes (Pekko's `ByteArrayIterator` likewise consumes nothing before throwing). Pekko's `drop(n)` is represented by a test helper that discards `n` bytes.
- Negative controls:
  - Removing cross-chunk reading (fast path only) fails the new spec case at `split=1, off=0`.
  - Swapping byte order is not caught by the spec (because the reference reads through the same function) but fails unit tests `numbers_are_read_in_the_given_byte_order_across_arrays` and `a_read_consumes_the_number_and_the_next_read_continues_after_it`.

### ActorPathSpec (G0a)

- `e336453c66` #3542 replaced `String.charAt` path-element validation with a lookup table for performance and added 3 cases: "accept valid path elements", "reject invalid path elements and report the position", and "classify every char like the reference predicate".
- Red: exited 101 with E0599 (`ActorPath::is_valid_path_element` missing). Test commit: `8bed429`.
- Green: `aee26c0` passes all 18 cases. Existing `validate_path_element` already satisfied upstream acceptance, rejection, and position reporting; only the non-throwing boolean predicate (`isValidPathElement`) was missing.
- Intentional differences:
  - Upstream tests all 65,536 UTF-16 code units. Because Rust `str` cannot hold lone surrogates, the port tests the 63,488 scalar values excluding U+D800 through U+DFFF (2,048 values). A surrogate pair is covered in the rejection case via `actor-\u{1f600}`.
  - Positions are counted in UTF-16 code units in Java and in `char`s in the port. Because every character preceding the first invalid character is ASCII (the first non-ASCII character is rejected immediately), the reported positions match.
- Negative controls: accepting non-ASCII alphanumeric characters or allowing a leading `$` both fail the rejection case and the exhaustive character classification case.

### StatusReplySpec (G0issue105)

Design decision received from the initiator on 2026-11-25 (Option A: add two `Result`-accepting constructors, keep existing signatures and behavior, do not catch panics).

- `6287b9de07` #3271 ("include exception type in toString for non text-error"): Pekko's `toString` renders non-text errors as `Error(<exception>)`, delegating type-name inclusion to the exception's `toString`. Standard `Throwable.toString` begins with the class name (as does `TestException` in the upstream test), though exceptions that override `toString` may omit the type name; Pekko does not guarantee adding it. Because Rust errors have no convention of including their type name, the port records the type name on `StatusReply` to satisfy the upstream test's observation (`TestException` type name present). `StatusReply` in the port has no `Display` (the success payload is a type-erased `Message` without text), so `Debug` serves as its representation. Initially, derived `Debug` printed only the error's own `Debug`; because the test error happened to derive `Debug` (emitting its type name), the test passed immediately without verifying that `StatusReply` itself attaches the type name (flagged in PR #167 review). The fix rewrote the test using an error whose `Debug` and `Display` emit only the message, producing red `StatusReply { result: Err(boho!) }` without a type name. `StatusReply::error` then recorded `core::any::type_name::<E>()` with a manual `Debug` formatting `Success(<value>)`, `Error(<text>)`, and `Error(<type>: <error Debug>)`. Re-review caught that the first fix (`fc33b60`) printed the error's `Display`, leaking sensitive fields that `Debug` redacted. Unit tests were added first for both `error` and `from_result_keep_error` asserting that the type name and redacted `Debug` output appear while the `Display` value does not (failing before the fix with `Error(...::Redacted: example-sensitive-value)`), and typed errors were then formatted via their `Debug` implementation. Text errors (`ErrorMessage`) continue to format as `Error(<text>)`. Type names are not guaranteed as stable strings. Changing `error`'s parameter from `impl Error` to generic `E` accepts the same caller values. Text-error formatting `Error(boho!)` is verified in the same test.
- `f1a36ba76b` #2796 (`fromTry`, `fromTryKeepException`, 5 cases) and `037b88ad29` #2812 (`fromCallable`, `fromCallableKeepException`, 5 cases):
  - Red: exited 101 with 10 E0599 errors (6 for `from_result`, 4 for `from_result_keep_error`). Test commit: `9e4a7d2`.
  - Green: `bab92f1` passes all 20 cases.
  - Added public API: `StatusReply::from_result<T, E: Error>(Result<T, E>)` (Pekko's `fromTry`, preserving only text in `ErrorMessage`) and `StatusReply::from_result_keep_error<T, E: Error + Send + Sync + 'static>(Result<T, E>)` (`fromTryKeepException`, preserving the error). Existing signatures and behavior are unchanged.
  - The 5 `Callable` cases: Java's `Callable` signals failure via exceptions, corresponding to a `Result`-returning closure in Rust. Each case invokes a closure and passes its result to the two constructors above. No separate `from_callable` was added. Pekko catches only `NonFatal`, and the port does not catch panics because Rust panics are not recoverable failures.
  - Intentional difference: Pekko substitutes the class name (`java.lang.RuntimeException`) when an exception message is `null`, while keeping empty strings intact. Rust errors always implement `Display` and have no `null` message, so the port treats an empty `Display` output as `null` and substitutes `core::any::type_name::<E>()`. Type names are compiler output without stability guarantees, so tests compare against `type_name` rather than hardcoded strings.
  - Negative controls (against `bab92f1`): omitting empty-to-type-name substitution fails the 2 null cases (`create_from_try_failure_with_null_message`, `create_from_callable_failure_with_null_message`); making `from_result` keep the raw error fails 4 cases (2 checking downcast to `ErrorMessage`: `create_from_try_failure_with_message` and `create_from_callable_failure_with_message`, plus the 2 null cases checking type-name substitution); making `from_result_keep_error` keep only text fails 2 cases (`create_from_try_failure_keeping_exception`, `create_from_callable_keep_exception_failure_keeping_exception`). These controls are separate from the formatting fix (`fc33b60`).

### ByteStringBuilderScala213PlusSpec (G0issue133)

- `f2b677dfa0` #1986 dropped Scala 2.12 support and moved the file from `actor-tests/src/test/scala-2.13+/` to `actor-tests/src/test/scala/` (`git diff -M` similarity 64%). `fef71efd85` #3539 updated `ByteStringBuilder.addAll` to clone the backing array when given `ArraySeq.ofByte`, adding 2 cases (one immutable, one mutable `ArraySeq`) verifying that mutating the source array does not alter the built result.
- Rust's `add_all` copies bytes, so all 5 cases passed immediately (`02d9f34`). `ArraySeq.unsafeWrapArray` (immutable view) is represented by `array.iter().copied()`, and `mutable.ArraySeq.make` by `array.iter_mut().map(|b| *b)`.
- Negative control: not created. Safe Rust prevents the builder from aliasing the caller's array; the borrow ends before the array is mutated. The test verifies both that the array changed (`zbc`) and that the result remained `abc`.
- Because ledger node IDs are upstream paths, the ID was relocated to the real v2.0.0 path (initiator decision, 2026-11-25):
  - Old ID: `actor-tests/src/test/scala-2.13+/org/apache/pekko/util/ByteStringBuilderScala213PlusSpec.scala`
  - New ID: `actor-tests/src/test/scala/org/apache/pekko/util/ByteStringBuilderScala213PlusSpec.scala`
  - Evidence: `f2b677dfa0` #1986 (relocation) and `fef71efd85` #3539 (2 added cases). Case count changed from 3 to 5.
  - The only active reference to the old ID was the target-node table in `docs/goals/issue-133-byte-builder.md` (checked against the ledger by `goal_complete_gate_test.py`). That table was updated to the new path with a note recording the old ID. Neither `needs` nor `depends_on_impl` referenced the old ID.
  - The old path in the frozen snapshot `docs/baseline/pekko-v1.7.1/ledger.yaml` was left unchanged.

## Summary of added public APIs

| Public API | Node | Impact on existing callers |
|:---|:---|:---|
| `LogMarkerAdapter::info_with_args` | `MarkerLoggingSpec` | None (additive only) |
| `byte_iterator::ByteOrder`, `ByteIterator::get_short`, `get_int`, `get_long` | `ByteIteratorSpec` | None (additive only) |
| `ActorPath::is_valid_path_element` | `ActorPathSpec` | None (additive only) |
| `StatusReply::from_result`, `from_result_keep_error` | `StatusReplySpec` | None (additive only) |

Kernel additions use only `alloc` and `core`, preserving `no_std`.

## Verification (PR #167 HEAD, including 2 ledger commits and review fixes)

All mandatory CI checks ran locally and exited 0.

| Command | Result |
|:---|:---|
| 8 Python test suites (`goal_complete_gate_test.py`, `verify_red_test.py`, 3 `verify_green_test*.py` files, `pekko_baseline_test.py`, `prepare_pekko_source_test.py`, `knowledge_budget_test.py`) | Pass |
| `pekko_baseline.py check-ledger` (including `--pekko pekko --list-unverified`) and `check-refs` | No violations; `green`: 9 at `v2.0.0`, 41 at `v1.7.1` |
| `cargo test --workspace` | 0 failed |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 warnings |
| `cargo fmt --check` | No diff |
| `cargo check -p fraktor-actor --lib --no-default-features` | Pass |
| `syn-check` (per `crates/*`, release, locked, matching CI) | 0 violations, 0 parse failures |
| `npm run check:aislop` | Matches accepted baseline |
| `git diff --check origin/main...HEAD` | Clean |

### PR #167 review responses

- Devin comment (`StatusReply` test did not verify the type-name contract): rewrote the test in `f339979` to confirm red, then fixed formatting in `fc33b60` (see `StatusReplySpec` above). Formatting and type-preservation regressions are covered by 4 unit tests in `adaptor/status_reply_test.rs` (the 4th added on re-review to verify redacted `Debug` output): success formatting and value downcast, `error` / `from_result_keep_error` type-name formatting and original-error downcast, and `error_message` / `from_result` `Error(<text>)` formatting and `ErrorMessage` downcast. Removing the type name from formatting fails 2 unit tests (the type-name/downcast test and the redaction test) and 1 spec test (counts at `dd536e3`; an earlier note of "1 unit test" predated the redaction test). All 20 existing spec downcast and ask cases continue to pass.
- Independent review (`e7c7973`): corrected 3 verification notes (FSM `patch-id` scope, `StatusReply` negative-control breakdown, and post-rebase SHAs plus the 2 ledger commits).
- Independent re-review (`cef99ae`): fixed the regression where `Debug` emitted the error's `Display` (see `StatusReplySpec` above), and clarified both the `patch-id` comparison scope and the distinction between upstream relying on JVM `toString` versus the port attaching the type name.

## Ledger updates (after PR #166)

Updates to `ledger/nodes.yaml` were kept in 2 separate commits from production and test changes: `834302d` updated `verified_against: v2.0.0` and case counts for 8 nodes, and `e7c7973` relocated `ByteStringBuilderScala213PlusSpec`'s ID and set its count to 5. Both follow PR #166's schema (top-level `verified_against`) on top of `main` at `62673f7` (merge of #166).

After applying both commits, `uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger --ledger ledger/nodes.yaml --pekko pekko --list-unverified` exited 0: `green` stood at 9 (`v2.0.0`) and 41 (`v1.7.1`), and `do_not_port` stood at 173 (`v1.7.1`).

| Node | `cases` (total/ported/passing) | `verified_against` |
|:---|:---|:---|
| `AbstractFSMActorTest` | 1/1/1 (unchanged) | `v2.0.0` |
| `AbstractFSMWithStashActorTest` | 1/1/1 (unchanged) | `v2.0.0` |
| `VersionSpec` | 8/8/8 (unchanged) | `v2.0.0` |
| `EventStreamSpec` | 18/18/18 | `v2.0.0` |
| `MarkerLoggingSpec` | 4/4/4 | `v2.0.0` |
| `ByteIteratorSpec` | 2/2/2 | `v2.0.0` |
| `ActorPathSpec` | 18/18/18 | `v2.0.0` |
| `StatusReplySpec` | 20/20/20 | `v2.0.0` |
| `ByteStringBuilderScala213PlusSpec` (ID relocated) | 5/5/5 | `v2.0.0` |
