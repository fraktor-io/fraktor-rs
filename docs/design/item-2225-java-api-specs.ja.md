# Java API Spec ノードの移植

[English](./item-2225-java-api-specs.md) | 日本語

固定の版：Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。

`docs/baseline/v2.0.0-spec-port-gaps.md` の一覧のうち、調べた時点の版（56db2e932、#1409 で生成。実装の根拠がある 37 ノード）に載っていた Java API（`javadsl`・Java から使う口）の 5 ノードを調べた記録である。この記録で移すのは `actor-tests` の `ActorSelectionTest.java` の 1 件だけで、ほかの 4 ノードは次のとおり別の PR で扱われた。

| モジュール | 原典（v2.0.0） | 原典件数 | 扱い |
|---|---|---:|---|
| `actor-tests` | `actor/ActorSelectionTest.java` | 1 | この記録で移植（`crates/fraktor-actor/tests/actor_selection_test.rs`） |
| `actor-tests` | `actor/ActorSystemTest.java` | 3 | #1435 で移植済み（`crates/fraktor-actor/tests/actor_system_test.rs`） |
| `actor-tests` | `actor/ActorCreationTest.java` | 7 | #1451 で 7 件とも承認つきの除外（オーナーの答え「7件とも外す」）。代わりの試験は `crates/fraktor-actor/tests/actor_creation_test.rs` と `Props::new` の rustdoc の `compile_fail` の例 |
| `actor-typed-tests` | `actor/typed/javadsl/StashBufferTest.java` | — | オーナー承認（#1274・#1295）で Scala の `StashBufferSpec` へ畳み、#1379 で台帳に記録済み |
| `actor-testkit-typed` | `actor/testkit/typed/javadsl/BehaviorTestKitTest.java` | — | 同じく `BehaviorTestKitSpec` へ畳み、#1379 で記録済み |

今の main の一覧（44 ノード、Java は 7 ノード）との差：`ActorSystemTest.java`・`ActorCreationTest.java` は上のとおり扱い済み（一覧は生成し直す前なので残っている）。そのあと一覧に加わった 4 ノード（`actor-typed-tests` の `actor/typed/javadsl/AdapterTest.java`・`actor/typed/ActorSystemTest.java`、`actor-testkit-typed` の `actor/testkit/typed/javadsl/TestProbeTest.java`・`actor/testkit/typed/javadsl/ActorTestKitTest.java`）はこの記録では調べておらず、未移植（`unported`）のまま残る。

## `actor-tests/src/test/java/org/apache/pekko/actor/ActorSelectionTest.java`（1 件）

| ケース名 | 原典の行 | 移せるか | 扱い |
|---|---:|---|---|
| `testResolveOne` | 34–44 | 可 | 移植済み（`actor_selection_test.rs::test_resolve_one`）。原典と同じく文字列のパス `"user/ref1"` を `ActorSystem::actor_selection_from_string`（#1305 で入った）に渡し、`resolveOne` の期限 10ms と待ちの 3 秒も原典の値をそのまま使う |
