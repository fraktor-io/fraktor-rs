# stream 除外伺い前の判断材料（#1945 / Refs #1842）

[English](README.md) | 日本語

- 作成日: 2026-12-07
- 原典: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- TCK 原典: `reactive-streams/reactive-streams-jvm` tag `v1.0.4`（commit `944163a4b2477a2bebaaada86b0ba910b6302f2f`）
- 方針: **どの束・ケースについても除外するかどうかは本書で決めない（決めるのはオーナー）。** オーナーの方針「外しても Pekko 互換になるようにしてね」に沿い、判断に必要なケース・規則単位の事実と代替手段の案だけを整理する。

## 束の一覧

| 束 | 対象 | ファイル数 | ケース／検査数 | 詳細文書 |
|---|---|---:|---:|---|
| 束 1 | Java の DSL の試験（`stream-tests/src/test/java`・`stream-typed/src/test/java`） | 34 | 静的 `@Test` 314（`scaladsl` 対応 287・Rust 型試験候補 27）＋コンパイル専用 5＋抽象基底 1 | [bundle1-javadsl-mapping.ja.md](bundle1-javadsl-mapping.ja.md) |
| 束 2 | Reactive Streams TCK（`stream-tests-tck`） | 24 | 継承 `@Test` 延べ 973（接頭辞による対象 715［必須系 563・任意 152］・`untested` 258） | [bundle2-tck-rules.ja.md](bundle2-tck-rules.ja.md) |
| 束 3 | JVM 固有 8 ファイル | 8 | 49 | [bundles3-5-jvm-specific.ja.md](bundles3-5-jvm-specific.ja.md#束-3jvm-固有-8-ファイル49-ケース) |
| 束 4 | `InstrumentationPointsSpec` | 1 | 1 | [bundles3-5-jvm-specific.ja.md](bundles3-5-jvm-specific.ja.md#束-4instrumentationpointsspec1-ケース) |
| 束 5 | `TlsEngineSelectionSpec`（TLS 残り 83 ケースは段 10 試行後とし対象外） | 1 | 2 | [bundles3-5-jvm-specific.ja.md](bundles3-5-jvm-specific.ja.md#束-5tlsengineselectionspec2-ケース) |
