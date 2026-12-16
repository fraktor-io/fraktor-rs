# Porting Java API Spec Nodes

English | [日本語](./item-2225-java-api-specs.ja.md)

Pinned upstream revision: Apache Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`).

This note records the audit of the 5 Java API (`javadsl` / Java-facing entry points) nodes listed in `docs/baseline/v2.0.0-spec-port-gaps.md` at the revision examined (`56db2e932`, generated in #1409; 37 nodes with implementation backing). Only 1 case from `ActorSelectionTest.java` in `actor-tests` is ported under this note; the other 4 nodes were handled in separate PRs as summarized below.

| Module | Upstream (v2.0.0) | Upstream cases | Disposition |
|---|---|---:|---|
| `actor-tests` | `actor/ActorSelectionTest.java` | 1 | Ported under this note (`crates/fraktor-actor/tests/actor_selection_test.rs`). |
| `actor-tests` | `actor/ActorSystemTest.java` | 3 | Already ported in #1435 (`crates/fraktor-actor/tests/actor_system_test.rs`). |
| `actor-tests` | `actor/ActorCreationTest.java` | 7 | All 7 cases excluded with approval in #1451 (owner decision: exclude all 7). Covered instead by `crates/fraktor-actor/tests/actor_creation_test.rs` and `compile_fail` rustdoc examples on `Props::new`. |
| `actor-typed-tests` | `actor/typed/javadsl/StashBufferTest.java` | - | Folded into Scala `StashBufferSpec` with owner approval (#1274, #1295) and recorded in the ledger in #1379. |
| `actor-testkit-typed` | `actor/testkit/typed/javadsl/BehaviorTestKitTest.java` | - | Folded into `BehaviorTestKitSpec` similarly and recorded in #1379. |

Difference from the current `main` list (44 nodes, 7 Java nodes): `ActorSystemTest.java` and `ActorCreationTest.java` are already handled as above (they remain in the list only because it has not been regenerated yet). Four nodes added later (`actor/typed/javadsl/AdapterTest.java` and `actor/typed/ActorSystemTest.java` in `actor-typed-tests`, and `actor/testkit/typed/javadsl/TestProbeTest.java` and `actor/testkit/typed/javadsl/ActorTestKitTest.java` in `actor-testkit-typed`) were not audited in this note and remain `unported`.

## `actor-tests/src/test/java/org/apache/pekko/actor/ActorSelectionTest.java` (1 case)

| Case name | Upstream lines | Portable? | Disposition |
|---|---:|---|---|
| `testResolveOne` | 34-44 | Yes | Ported (`actor_selection_test.rs::test_resolve_one`). Passes the string path `"user/ref1"` to `ActorSystem::actor_selection_from_string` (added in #1305) and keeps the exact upstream `resolveOne` timeout of 10 ms and 3-second wait. |
