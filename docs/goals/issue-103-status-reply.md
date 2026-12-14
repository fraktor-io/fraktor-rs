# Goal G0issue103: classic StatusReplyTest

English | [日本語](issue-103-status-reply.ja.md)

[GitHub #103](https://github.com/fraktor-io/fraktor-rs/issues/103) targets the 6 cases of Pekko v1.7.1's [Java classic StatusReplyTest](https://github.com/apache/pekko/blob/v1.7.1/actor-tests/src/test/java/org/apache/pekko/pattern/StatusReplyTest.java). The ledger node is `actor-tests/src/test/java/org/apache/pekko/pattern/StatusReplyTest.java`. On the Rust side, `crates/fraktor-actor/tests/status_reply_test.rs` has 6 cases with 0 exclusions.

## Target Nodes

| id | Rust integration test | Upstream case count |
| --- | --- | --- |
| `actor-tests/src/test/java/org/apache/pekko/pattern/StatusReplyTest.java` | `crates/fraktor-actor/tests/status_reply_test.rs` | 6 |

## Upstream Case Mapping

| Java upstream | Rust | Observed result |
| --- | --- | --- |
| `successReplyThrowsExceptionWhenGetErrorIsCalled` | `success_reply_returns_value_and_rejects_error_access` | Success state, value, and no value on the error side |
| `failedReplyThrowsExceptionWhenGetValueIsCalled` | `text_error_reply_returns_error_message_on_value_access` | Failure state, error text, and concrete `ErrorMessage` with its text returned when reading the value |
| `failedReplyThrowsOriginalExceptionWhenGetValueIsCalled` | `typed_error_reply_returns_original_error_on_value_access` | Failure state, error text, and original `TestException` with its text returned when reading the value |
| `askWithStatusSuccessReturnsValue` | `ask_with_status_success_returns_value` | Real delivery, reply to the saved sender, and unwrapped success value |
| `askWithStatusErrorReturnsErrorMessageExceptionForText` | `ask_with_status_returns_text_error_message` | Same delivery and reply path, concrete `ErrorMessage` and its text |
| `askWithStatusErrorReturnsOriginalException` | `ask_with_status_returns_original_error` | Same delivery and reply path, original `TestException` and its text |

Java's invalid error-side access maps to Rust's `Option::None`, and the exception on value access maps to `Result::Err`. Classic success values are handled as existing type-erased `Message` values. The 3 `ask` cases register a `TestProbe` in a real `FraktorSpec` system and verify the `request` sent by a 3-second deadline-bounded ask via `expect_msg`. The probe replies to the saved sender, passing dead letters as the reply's sender to match upstream's `noSender`.

## Evidence Before Production Changes

Using production code at base `a02fc0c98e3627927881ffa5140c144babd27d97` with the 6 tests added, `cargo test -p fraktor-actor --test status_reply_test` exited with code 101. It produced compile-red due to 3 unresolved imports for public entry points (`ErrorMessage`, `StatusAskError`, `StatusReply`) and 1 unimplemented method (`ActorRef::ask_with_status`). 0 tests executed.

Stage 1 `issue-103/01-source-red` of TAKT goal `bf2902f1-b46e-57c5-a901-732b76667792` was stopped because it repeatedly prototyped production code outside the allowed scope. Starting from the base without implementation diffs, the existing Orca assignee on GPT-6.2 Sol re-captured the 6 tests and compile-red evidence above. The stopped TAKT task was not re-queued.

## Implementation and Regression Verification

After finalizing the red evidence, the same assignee carried out the implementation and ledger update in a separate step. `ActorRef::ask_with_status` delegates delivery and deadline handling to the existing `ask_with_timeout`. It unwraps the success value from the awaited `StatusReply`, or returns `StatusAskError::Reply` preserving the original error on failure. Existing `ask` return values and deadline handling were not changed.

| Command | Measured result |
| --- | --- |
| `cargo test -p fraktor-actor --test status_reply_test` | 6 passed, 0 failed, 0 ignored |
| `cargo test -p fraktor-actor` | 258 passed, 0 failed, 0 ignored (includes the 6 cases above and #101's deadline-bounded ask) |
| `cargo test -p fraktor-testkit` | 61 passed, 0 failed, 0 ignored |
| `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0issue103` | 1 node, `needs` closure OK |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal <goal>` | `G0issue103` has 1 node green; G0a–G0f have 2, 4, 2, 2, 2, 2 nodes respectively, all green |

The `actor` total includes the 6 target cases. The ledger was updated only for the target node, recording 6 measured cases against 6 upstream cases with 0 exclusions.
