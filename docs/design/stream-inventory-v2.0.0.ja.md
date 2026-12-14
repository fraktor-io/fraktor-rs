# Apache Pekko v2.0.0 `pekko-stream` 移植準備 棚卸し（#1842）

[English](stream-inventory-v2.0.0.md) | 日本語

- 作成日: 2026-12-07
- 原典: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- 台本: `ledger/tools/stream_inventory.py`（`stream_inventory_specs.py` / `stream_inventory_ledger.py` / `stream_inventory_deps.py` / `stream_inventory_git.py`、`#1915` で main へ取り込み済み）
- 台帳: `ledger/nodes.yaml`（`#1915` で stream 305 ノード［`unported` 300・`do_not_port` 5］へ同期済み、`#2002` で `#1924` 後の 13 ノード件数を再同期）
- 計画: [stream-port-plan.ja.md](stream-port-plan.ja.md)
- 方針: **除外するかどうかはこの文書で決めない（オーナー承認経由でオーナーに伺っている）。** 本書は判断材料としての事実層（原典の Spec・ケース数、actor 依存と fraktor-rs での状態、JVM・Scala 固有候補の 3 列整理）を記録する。

---

## 1. Spec のノードとケースの一覧（原典 Pekko v2.0.0 / `9fbd2283b1`）

### 1.1 モジュール別集計

数え方: `ledger/tools/stream_inventory.py specs --ref v2.0.0` で Pekko `v2.0.0`（`9fbd2283b1cf701c90a1223bf621942c191db61f`）の 6 モジュール（`stream`・`stream-testkit`・`stream-tests`・`stream-tests-tck`・`stream-typed`・`stream-typed-tests`）の `src/test` 配下にある `.scala` / `.java` 325 ファイルから、`(Spec|Test|Tests|Suite)\.(scala|java)$` に一致する **300 ファイル** を Spec/Test ノードとして抽出した（残る 25 ファイルは補助・fixture・docs サンプル、ほかに非コード resource が 9 ファイル）。ケース数は静的抽出数（Scala の `"..." in` / `s"..." in` / `it should/must` / `test("...")` / `@Test def`、Java の `@Test` / `@ParameterizedTest` / `@RepeatedTest`）。ループ展開や親クラス継承で動的に増えるケースは静的抽出に含まない。

| モジュール | `src/main` | Spec/Test 計 | Scala | Java | 静的ケース計 | Scala ケース | Java `@Test` | `ledger_scala_cases` ok / fail | TCK | 静的0件 | 補助コード | resource |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `stream` | 255 | 0 | 0 | 0 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | 0 | 0 |
| `stream-testkit` | 13 | 4 | 4 | 0 | 25 | 25 | 0 | 1 / 3 | 0 | 2 | 7 | 1 |
| `stream-tests` | 0 | 264 | 233 | 31 | 2973 | 2662 | 311 | 147 / 86 | 0 | 7 | 8 | 7 |
| `stream-tests-tck` | 0 | 24 | 24 | 0 | 0 | 0 | 0 | 0 / 24 | 24 | 24 | 5 | 0 |
| `stream-typed` | 12 | 7 | 4 | 3 | 24 | 21 | 3 | 0 / 4 | 0 | 2 | 5 | 1 |
| `stream-typed-tests` | 0 | 1 | 1 | 0 | 22 | 22 | 0 | 0 / 1 | 0 | 0 | 0 | 0 |
| **合計** | **280** | **300** | **266** | **34** | **3044** | **2730** | **314** | **148 / 118** | **24** | **35** | **25** | **9** |

### 1.2 既存台本（`ledger_scala_cases.py`）の不足点と数え未確認（#1846・#1924）

- `#1924` 取り込み後の `ledger/tools/ledger_scala_cases.py` は Scala 266 ファイル中 `accounted=True` が **148 件**、`accounted=False` が **118 件**（`#1924` で読めない Spec を 0 件として通さない直しが入ったことで、TCK 24 件・`ScriptedTest`/`StreamSpec`・`GraphInterpreterPortsSpec` 等の 0 件偽陽性が `accounted=False` になり、同時に 60 ファイルが新たに読めるようになった。残るパーサ拡張は `#1846` で対応）。
  1. `"..." should {` / `when {` / `can {` ブロック非対応
  2. `in assertAllStagesStopped {`・`in new Setup {`・`in pending` 等の変種非対応
  3. 文字列補間 `s"..."` とループ／ヘルパ生成ケース非対応
  4. Java JUnit 5/4 非対応（34 ファイル・314 `@Test`）
  5. Reactive Streams TCK 継承テスト非対応（`stream-tests-tck` 24 ファイル、`org.reactivestreams:reactive-streams-tck:1.0.4`）
- `#1915` 取り込み後の `main` 上では `draft-ledger --dry-run` の数え未確認が **212 ファイル** だったが、`#1924` 後に再実行すると **152 ファイル**（Scala `accounted=False` 118［TCK 24 を含む］＋Java 34）へ減少した。新たに読めた 60 ファイルのうち `test_cases_approx` が原典 v2.0.0 と異なっていた 13 ノードを `#2002` で同期した。

### 1.3 静的抽出ケース 0 件ファイルの内訳（全 35 ファイル）

- Reactive Streams TCK 継承クラス（24 ファイル）: `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/*Test.scala`
- 抽象基底クラス／fixture（3 ファイル）: `stream-testkit/.../ScriptedTest.scala`、`stream-testkit/.../StreamSpec.scala`、`stream-tests/.../StreamTest.java`
- Java コンパイル検証専用（`@Test` なし、5 ファイル）: `FlowLogWithMarkerTest.java`、`SourceRunWithTest.java`、`SourceUnfoldTest.java`、`ActorFlowCompileTest.java`、`ActorSourceSinkCompileTest.java`
- 親 Spec 継承（3 ファイル）: `DeflateAutoFlushSpec.scala`、`GzipAutoFlushSpec.scala`、`ZstdAutoFlushSpec.scala`

---

## 2. 台帳の同期結果（#1915・#2002）

- `ledger/nodes.yaml` の stream ノード計 **305 件**（`unported` 300・v2.0.0 削除済み `do_not_port` 5）。非 stream ノード（1,012 件）は変更なし。`#2002` で `#1924` 後に新たに読めるようになった 13 ノードの `test_cases_approx` を Pekko v2.0.0 実物と照合のうえ同期した（数え未確認 212 → 152）。
- `ledger/nodes.yaml` には `quint` 列を持たせず、Quint の結びは領域ごとの `specs/requirements/<domain>/links.yaml` に置く方針（`#1416`）。

---

## 3. `stream/src/main`（および `stream-typed/src/main`）の actor 依存一覧

数え方: `uv run --with pyyaml python3 ledger/tools/stream_inventory.py deps --ref v2.0.0` で Pekko `v2.0.0`（`9fbd2283b1`）の `stream/src/main`＋`stream-typed/src/main` の `.scala`/`.java` 全 **223 ファイル** を走査し、import と主要シンボルの呼び出しを 11 機能群へ分類した。

### 3.1 機能群ごとの依存・fraktor-rs 状態・未移植 actor 機能数

| # | 依存する actor 機能群 | 原典ヒット（ファイル / 行） | 代表的な原典 `file:line`（Pekko v2.0.0） | fraktor-rs 実装状況 | 該当 `ledger/nodes.yaml` 状態（green / red / unported / 他） | 依存する actor の未移植機能数 | `docs/pekko-differences.md` open 一時的ずれ | 関連 issue |
|---:|---|---:|---|---|---|---:|---|---|
| 1 | Materializer と `ActorSystem` / `ExtendedActorSystem` / `ClassicActorSystemProvider` / `ExtensionId` | 24 / 135 | `stream/.../SystemMaterializer.scala:27,41,65`<br>`stream/.../Materializer.scala:22`<br>`stream/.../ActorMaterializer.scala:25`<br>`stream/.../impl/ActorMaterializerImpl.scala:176` | `ExtensionId`・`ActorSystem` 実装済み。**`ClassicActorSystemProvider` 未実装** | 3（1 / 0 / 2 / 0）<br>`ExtensionSpec` green、`ActorSystemSpec`・`LocalActorRefProviderSpec` unported | **1**（`ClassicActorSystemProvider`） | なし | `#1881` |
| 2 | Dispatchers（`Dispatchers` lookup、`default-blocking-io-dispatcher`、`internal-dispatcher`、`AbstractNodeQueue`） | 6 / 7 | `stream/.../SystemMaterializer.scala:30`<br>`stream/.../impl/PhasedFusingActorMaterializer.scala:36`<br>`stream/.../impl/BoundedSourceQueue.scala:22`<br>`stream/.../scaladsl/Hub.scala:33` | 既定 dispatcher・lookup あり。**`internal-dispatcher`・`default-blocking-io-dispatcher`・親継承 `..` 未実装** | 28（5 / 2 / 20 / dnp 1）<br>`DispatchersSpec` red、`DispatcherShutdownSpec` 等 unported | **2**（組み込み blocking-io / internal dispatcher、親継承 `..`） | `#256`、`#1566`、`#1224`、`#259` | `#256`, `#1224`, `#1268`, `#1566`, `#259`, `#1831` |
| 3 | Scheduler（`scheduleOnce` / `scheduleWithFixedDelay` / `Cancellable`） | 23 / 91 | `stream/.../Materializer.scala:23`<br>`stream/.../impl/ActorMaterializerImpl.scala:139`<br>`stream/.../impl/FanoutPublisherBridgeStage.scala:94`<br>`stream/.../impl/RetryFlowCoordinator.scala:151` | `Scheduler` / `Cancellable` / `schedule_once` 実装済み。タイマの dispatcher 経路整備が継続中 | 1（0 / 1 / 0 / 0）<br>`SchedulerSpec` red | **0**（核機能は実装済み。dispatcher 統合 `#1226` あり） | `#1187` | `#1226`, `#1187` |
| 4 | 監督とアクター生成（`systemActorOf` / `actorOf` / `Props` / `SupervisorStrategy` / `watch` / `Terminated`） | 21 / 87 | `stream/.../SystemMaterializer.scala:65`（`systemActorOf`）<br>`stream/.../impl/ActorMaterializerImpl.scala:62`<br>`stream/.../impl/ActorRefSinkStage.scala:52`（`.watch`） | `system_actor_of`・`Props`・`SupervisorStrategy`・`DeathWatch` 実装済み | 10（5 / 2 / 3 / 0）<br>`DeathWatchSpec`・`ActorLifeCycleSpec` 等 green、`SupervisorSpec` red、`Backoff*` unported | **1**（`BackoffSupervisor` / `RetrySupport::calculate_delay` `#1748`） | なし | `#1748`, `#1269` |
| 5 | `ActorRef` を使う stage（`Source.actorRef` / `Sink.actorRef` / `Status.Success` / `Status.Failure` / `PoisonPill` / `watch`） | 21 / 57 | `stream/.../impl/ActorRefBackpressureSinkStage.scala:29`<br>`stream/.../impl/ActorRefSinkStage.scala:52`<br>`stream-typed/.../scaladsl/ActorSource.scala:59` | `ActorRef`・`Status`・`PoisonPill`・`watch` 実装済み | 1（0 / 1 / 0 / 0）<br>`ActorRefSpec` red | **0**（classic 側核機能は実装済み） | なし | `#1269`, `#1404` |
| 6 | `ask` と `pipe`（`pekko.pattern.ask` / `extended.ask` / `pipeTo` / `StatusReply` / `AskTimeoutException` / `RetrySupport`） | 16 / 44 | `stream/.../SystemMaterializer.scala:31`<br>`stream/.../impl/ActorMaterializerImpl.scala:28`<br>`stream/.../impl/RetryFlowCoordinator.scala:20`<br>`stream-typed/.../scaladsl/ActorFlow.scala:23,44` | `ask`・`pipe_to`・`StatusReply`・`RetrySupport` 実装済み。**`extended.ask`（`replyTo` クロージャ型）未実装** | 4（0 / 3 / 1 / 0）<br>`AskSpec`・`PatternSpec`・`GracefulStopSpec` red、`PatternsTest` unported | **1**（`pattern.extended.ask` / `ExplicitAsk`） | `#1478`、`#1452`、`#1648` | `#1776`, `#1271`, `#1304`, `#1452`, `#1478`, `#1648` |
| 7 | `EventStream` と `Logging`（`LoggingAdapter` / `Logging` / `BusLogging` / `DeadLetter` / `LogMarker`） | 27 / 84 | `stream/.../Materializer.scala:29`<br>`stream/.../MaterializerLoggingProvider.scala:18`<br>`stream/.../Attributes.scala:34`<br>`stream/.../MapAsyncPartitioned.scala:28` | `EventStream`・`LoggingAdapter`・`MarkerLogging` 実装済み（6 Spec green） | 12（6 / 2 / 3 / dnp 1）<br>`EventStreamSpec` 等 green、`LoggerSpec`・`Slf4jLoggerSpec` red | **0**（核機能は実装済み。細部は `#1219`・`#1354`・`#1616`・`#1810`） | `#1219`、`#1354`、`#1616` | `#1219`, `#1270`, `#1354`, `#1616`, `#1810` |
| 8 | `CoordinatedShutdown` | 0 / 0 | 直接参照 0 件（`SystemMaterializer` は `systemActorOf` で `/system` 配下にぶら下がり終了時に自動停止） | `CoordinatedShutdown` 実装済み | 1（0 / 1 / 0 / 0）<br>`CoordinatedShutdownSpec` red | **0**（直接依存なし） | なし | `#1229`, `#1391`, `#1439`, `#1572` |
| 9 | `Serialization`（`SerializerWithStringManifest` / `BaseSerializer` / `SerializationExtension` / `StreamRefSerializer`） | 1 / 4 | `stream/.../serialization/StreamRefSerializer.scala:23,29`<br>`stream/src/main/resources/reference.conf:210,220` | **actor 側 `Serializer` 選択・`SerializationExtension` 未移植** | 12（0 / 0 / 12 / 0）<br>`actor-tests/.../serialization/*` 8 件＋`serialization-jackson` 4 件すべて unported | **1**（`SerializationExtension` / `SerializerWithStringManifest`） | なし | `#1185`, `#1387`, `#1400` |
| 10 | `IO` / `TCP` / `ByteString`（`pekko.io.Tcp` / `IO(Tcp)` / `Inet` / `ByteString`） | 47 / 456 | `stream/.../scaladsl/Tcp.scala`<br>`stream/.../impl/io/ConnectionSourceStage.scala`<br>`stream/.../SslTlsOptions.scala:22` | `ByteString` はほぼ移植済み（4 Spec green、`ByteStringSpec` のみ直列化残差で red）。**`IO(Tcp)` 未移植** | 28（11 / 1 / 14 / nb 1, dnp 1）<br>`TcpConnectionSpec`・`TcpIntegrationSpec`・`TcpListenerSpec`・`CapacityLimitSpec` unported | **1**（`IO(Tcp)`） | なし | `#1390`, `#1400` |
| 11 | Typed の adapter（`stream-typed`: `ActorSource` / `ActorSink` / `ActorFlow` / `PubSub` / `toClassic`） | 8 / 27 | `stream-typed/.../scaladsl/ActorFlow.scala:22,38-44`<br>`stream-typed/.../scaladsl/ActorSource.scala:17,59`<br>`stream-typed/.../scaladsl/ActorSink.scala:18,43` | 内部に `crates/fraktor-actor-typed/src/adapter/classic_ref.rs` はあるが、**公開 `to_classic` / `to_typed` と `AdapterSpec` 未移植** | 13（0 / 2 / 11 / 0）<br>`AdapterSpec`・`PropsAdapterSpec`・`GuardianStartupSpec` 等 unported | **1**（typed ⇔ classic 公開アダプタ API） | `#1311`、`#1335` | `#1882`, `#1177`, `#1334`, `#1389`, `#1394`, `#1397` |

**未移植 actor 機能の合計:** 8 項目（すべて issue 追跡済み：`#1881`, `#256`, `#1748`, `#1776`, `#1185`, `#1390`, `#1882`、およびタイマ dispatcher 統合 `#1226`）。段への割り当ては [stream-port-plan.ja.md §5.2–5.3](stream-port-plan.ja.md#53-actor-の側の-issue) を参照。

---

## 4. JVM・Scala 固有の候補の一覧（伺いの材料・除外の是非は決めない）

除外にするかどうかはオーナー承認経由でオーナーに伺う。本書では事実整理（守る目的・Rust で達成している／できる根拠と `file:line`・穴が残るなら代わりの試験）のみを記す。

| 対象ファイル／ケース（件数） | 守る目的 | Rust で達成している（できる）根拠と `file:line` | 穴が残るなら代わりの試験 |
|---|---|---|---|
| **javadsl Java テスト群**（34 ファイル: `stream-tests` 31・`stream-typed` 3、静的 `@Test` 314 件＋コンパイル専用 5 件＋抽象基底 `StreamTest.java` 1 件） | `scaladsl` と同等のオペレータ意味論が Java API（`CompletionStage`・`Pair`・`japi.function`・`Optional`）からも型安全に呼べることを守る | Rust は単一言語 API（`Future`・タプル・`Fn`・`Option`）であり、`scaladsl` 側 Spec（233 ファイル）を移植すれば観測可能な振る舞いを網羅できる（前例: `docs/goals/issue-145-partial-function-builders.md`、`docs/decisions/ledger-schema-draft.md:116-150`） | `scaladsl` に同一検証が無い edge case だけ 1 件ずつ突き合わせて Rust 統合テストへ取り込む |
| **Java コンパイル検証専用テスト**（5 ファイル・0 `@Test`: `FlowLogWithMarkerTest.java`, `SourceRunWithTest.java`, `SourceUnfoldTest.java`, `ActorFlowCompileTest.java`, `ActorSourceSinkCompileTest.java`） | Java のジェネリクス変性とオーバーロード解決がキャストなしで通ることを守る | Rust のジェネリクス・トレイト境界は型検査器がコンパイル時に検証する（`crates/fraktor-actor-typed/src/` と同様） | Rust 公開 API 確定後、`trybuild` または `tests/` のコンパイル通過テストで主要トレイト境界の組み合わせを検証する |
| **`JavaFlowSupportCompileTest.java`**（1 件）および **`IterablePublisherViaJavaFlowPublisherTest.scala`**（TCK） | JDK 9+ `java.util.concurrent.Flow` と Reactive Streams の相互変換が成立することを守る | Rust には `java.util.concurrent.Flow` が無い。非同期ストリーム相互運用は `futures_core::Stream` / `futures_sink::Sink`（または `crates/fraktor-actor-adaptor-tokio/` 相当の拡張）が担う | `futures::Stream` / `Sink` との相互変換テスト（backpressure・cancel・error 伝搬）をアダプタ crate に置く |
| **`DslConsistencySpec.scala`**（2 件: transforming / materializing operators） | Scala/Java 両 DSL の演算子メソッド網羅一致をリフレクションで守る | Rust は単一 DSL のため二言語間乖離は構造的に生じない（`docs/design/stream-port-plan.md` 段 4〜9 で公開 API を単一型へ実装） | 公開演算子の網羅は段 4〜9 の各演算子 Spec で確認し、`scripts/pub_api_diff.py` は追加された公開項目の一覧確認補助として使う |
| **`DslFactoriesConsistencySpec.scala`**（1 件: `allows creating the same ${name}s as Scala DSL`） | Scala/Java 両 DSL のファクトリメソッド網羅一致をリフレクションで守る | Rust は単一 DSL であり `Source`/`Flow`/`Sink` のファクトリは 1 系統（`docs/design/stream-port-plan.md` 段 4 で作成） | 段 4 で期待するファクトリ名・型の一覧を明示的に照合する網羅テストを置く（`scripts/pub_api_diff.py` は追加項目の確認補助としてのみ使う） |
| **`ForComprehensionsCompileSpec.scala`**（7 件: `Source` 4 件・`Flow` 3 件） | Scala の `for` 内包表記（`withFilter`/`map`/`flatMap`/`foreach` 構文糖）が `Source`/`Flow` でコンパイル・実行できることを守る | Rust に Scala `for` 内包表記は無く、メソッドチェーン（`.filter`/`.map`/`.foreach` は段 4、`.flat_map_concat` は `docs/design/stream-port-plan.md:475` の段 7 で作成）で同等の合成を行う | `filter`/`map`/`RunnableGraph`/`Sink` 合成の 4 件相当を段 4、`flat_map_concat` を使う 3 件相当を段 7 の型・動作テストとして置く |
| **`SourceLocationAttributeSpec.scala`**（1 件: `not throw NPE`） | Scala ラムダ位置属性（`SourceLocation`）取得時に JVM 上で NPE を起こさないことを守る | Rust は `#[track_caller]`＋`core::panic::Location::caller()` が non-null 参照をコンパイル時に保証する（`docs/design/stream-port-plan.md` 段 3 の `Attributes` で作成） | `#[track_caller]` で取得した `Location` が `Attributes` に格納・読出できる単体テストを段 3 に置く |
| **`StreamAttributeDocSpec.scala`**（1 件: `be shown`） | ドキュメント掲載用の `Attributes` 設定サンプルがコンパイル・実行できることを守る | `Attributes` の実動作は段 3 の `AttributesSpec` 等で検証し、文書サンプルの実行確認は Rust doc-test が担う（`docs/design/stream-port-plan.md` 段 3 で作成） | `RunnableGraph::with_attributes` の rustdoc 例（doc-test）で同等のコンパイル・実行確認を行う |
| **`SinkAsJavaStreamSpec.scala`**（7 件）および **`StreamConvertersSpec.scala` の Java Stream / Collector 部分**（22 件） | 同期 pull 型 `java.util.stream.Stream`・`Collector` と非同期ストリームの双方向変換・close・並列集約・エラー伝搬を守る | Rust 標準の `Iterator` / `IntoIterator` / `FromIterator` と `std::sync::mpsc` で同じ観測可能な振る舞いを表現できる | `Source::from_iterator` / `Sink::as_iterator` / `Sink::collect` の 29 件相当を Rust テストで検証する |
| **`InputStream*` / `OutputStream*` Spec 群**（Scala 4 ファイル 47 件＋`StreamConvertersSpec` IO 3 件＋Java 4 ファイル 4 件） | ブロッキング `InputStream` / `OutputStream` との橋渡し（満杯ブロック・二重 close・空配列無視・上流エラー伝搬）を守る | `std::io::Read` / `std::io::Write` と `crates/fraktor-actor-adaptor-std/`・ブロッキング dispatcher（`#256`）で同じ意味論を達成できる（`no_std` 核から分離） | `std::io::Read` / `std::io::Write` アダプタに対する同等の 50 件を std テストで実行する |
| **Reactive Streams TCK 全 24 ファイル**（`stream-tests-tck`: Publisher 15・SubscriberBlackbox 4・SubscriberWhitebox 1・IdentityProcessor 4） | Reactive Streams 1.0.4 仕様（Rule 1.x〜4.x: demand 積算・overflow・cancel 後非配送・終了性・同期再入上限）への準拠を守る | JVM の `reactive-streams-tck:1.0.4`（TestNG）は Rust で実行できないが、GraphInterpreter の port 状態遷移と需要・キャンセル則は Quint（`crates/fraktor-actor/specs/*.qnt` と同方式）＋ Rust MBT・性質テストで検証できる | Reactive Streams 1.0.4 の規則ごとの Quint 不変条件と Rust 共通検証ハーネスを作り、24 対象の代表 stage を流す |
| **`FileSinkSpec.scala`**（10 件）・**`FileSourceSpec.scala`**（12 件） | ファイルの非同期チャンク読み書き・開始位置・オープン制御・`IOResult`・ハンドル解放を守る | `std::fs::File` / `tokio::fs`＋既存 `ByteString`（`crates/fraktor-actor-kernel/src/kernel/util/byte_string/`）で達成できる | 同等 22 ケースを std / tokio アダプタ crate で検証する |
| **`TcpSpec.scala`**（28 件）・**`TcpTest.java`**（3 件） | TCP bind・connect・half-close・idle timeout・backpressure・並列接続制限・bind 失敗を守る | `pekko.io.Tcp` は未移植（`#1390`）。Rust では `std::net` / `tokio::net` 上に stream TCP アダプタを構築できる | loopback TCP 統合テストで 28 ケース相当を検証する |
| **TLS Spec 群 8 ファイル**（`TLSUtilsSpec` 5、`TlsSpec` 8、`TlsGraphStage*` 53、`TlsTransport*` 17、`TlsEngineSelectionSpec` 2 ＝計 85 件） | TLS ハンドシェイク・truncation 検出・暗号化/復号の backpressure・cancel 順序・エンジン選択を守る | 原典は JDK `SSLEngine` と JVM `System.setProperty` に依存。純 Rust TLS（`rustls` 等）で通信・backpressure・cancel は段 10 で試行検証し、`TlsEngineSelectionSpec` 2 件は JVM システムプロパティ固有 | TLS 83 件は段 10 の試行後に判断、`TlsEngineSelectionSpec` 2 件は Cargo feature / 設定値テストで代替する |
| **圧縮 Spec 群 10 ファイル**（`CoderSpec` 18、`CompressionSpec` 3、`Deflate*` 1、`Gzip*` 9、`Zstd*` 24、`CompressionWithoutZstdSpec` 1 ＝計 56 件） | gzip / deflate / zstd のストリーミング圧縮・解凍、`autoFlush`、`maxBytesPerChunk`、zstd 未導入時の動作を守る | `flate2` / `zstd`＋`ByteString` で達成可能。`CompressionWithoutZstdSpec`（1 件）は JVM クラスパス検査であり Rust の Cargo feature（`--no-default-features`）に対応する | `zstd` feature 有効/無効の 2 構成で圧縮・解凍・autoFlush・チャンク上限テストを実行する |
| **`StreamRefsSpec.scala`**（27 件、うち `StreamRefResolver` 直列化 2 件） | リモートノード間の `SourceRef` / `SinkRef` 受け渡し・backpressure・timeout・キャンセル/失敗・Protobuf 直列化往復を守る | `remote` と `SerializationExtension`（`#1185`）が未移植のため、現時点ではインメモリ輸送モック上の状態機械と Protobuf wire 互換のみ構築可能 | インメモリ輸送モック上で 25 件＋wire 形式往復 2 件を検証する |
| **`MaterializerStateSpec.scala`**（5 件） | 稼働中ストリームの `StreamSnapshot` 診断取得を守る | Materializer の診断 API として Rust でも実装可能（ケース 3 の `TLSActor` 依存は TLS 導入後） | 稼働中・停止済み・複雑グラフの 4 件を直接検証し、TLS 分は段 10 後に追加する |
| **`InstrumentationPointsSpec.scala`**（1 件） | OpenTelemetry Java Agent が計装する `GraphInterpreter.processPush(Connection)` シグネチャ保持を守る | Rust には JVM バイトコード計装・実行時リフレクションが無い。fraktor-rs の観測基盤は `tracing`（`#1219`・`#1354`） | `GraphInterpreter` の push/pull 境界で `tracing` span / event が出ることを検証するテストに置き換える |

---

## 5. 台本の流し方と未確認点

### 5.1 台本の流し方

あらかじめ Apache Pekko のリポジトリ（タグ `v2.0.0` を含む）を手元に用意する。リポジトリ直下の `pekko/` へ自動取得する場合は `bash tools/pekko-source/prepare_pekko_source.sh` を実行する（別の場所へ取得する場合は `git clone https://github.com/apache/pekko.git <取得先>`）。`--pekko` を省略すると既定値 `~/Sources/github.com/j5ik2o/pekko` を参照するため、再現時は用意したパスを `--pekko <取得先>` で明示する。

```sh
# 0. Pekko ソースの準備（リポジトリ直下の pekko/ へ取得）
bash tools/pekko-source/prepare_pekko_source.sh

# 1. Spec ノードとケースの一覧・集計（別の場所へ置いた場合は pekko をそのパスに置換）
uv run --with pyyaml python3 ledger/tools/stream_inventory.py specs --pekko pekko --ref v2.0.0 --json /tmp/stream_specs.json

# 2. ledger/nodes.yaml の stream ブロック照合（--dry-run）
uv run --with pyyaml python3 ledger/tools/stream_inventory.py draft-ledger --pekko pekko --ref v2.0.0 --ledger ledger/nodes.yaml --dry-run

# 3. stream/src/main と stream-typed/src/main の actor 依存抽出
uv run --with pyyaml python3 ledger/tools/stream_inventory.py deps --pekko pekko --ref v2.0.0 --json /tmp/stream_deps.json
```

### 5.2 未確認点

1. **動的生成・継承ケースの実行時総数**: `for` / `.foreach` / ヘルパ関数、親 Spec 継承（3 ファイル）、および `stream-tests-tck` 24 ファイルが `reactive-streams-tck:1.0.4` から継承する TestNG ケース総数は、静的抽出（3,044 件）には含まれない。パーサ拡張は `#1846`、TCK 1.0.4 の規則別数え上げは後続の除外伺い準備 issue で行う。
2. **補助ファイル 25 件と fixture 3 件**: 命名規則 `(Spec|Test|Tests|Suite)` に合致しない 25 ファイルはノード外。既存の `ScriptedTest.scala`・`StreamSpec.scala`・`StreamTest.java`（3 件）は `kind: test` のまま台帳にあり、移植着手時に人間承認で `kind: fixture` へ倒す判断が要る。

---

## 付録: 全 300 Spec/Test ファイル一覧（Pekko v2.0.0 / `9fbd2283b1`）

| # | モジュール | ファイル（Pekko 相対パス） | 言語 | 行数 | 静的ケース | `ledger_scala_cases` | 備考（TCK / フラグ） |
|---:|---|---|---|---:|---:|---|---|
| 1 | `stream-testkit` | `stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/ScriptedTest.scala` | scala | 263 | 0 | fail (0) | has_loop |
| 2 | `stream-testkit` | `stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/StreamSpec.scala` | scala | 74 | 0 | fail (0) | abstract/trait |
| 3 | `stream-testkit` | `stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/StreamTestKitSpec.scala` | scala | 210 | 22 | ok (22) |  |
| 4 | `stream-testkit` | `stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala` | scala | 86 | 3 | fail (0) |  |
| 5 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/CancelledSinkSubscriberTest.scala` | scala | 39 | 0 | fail (0) | TCK:PekkoSubscriberBlackboxVerification |
| 6 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/ConcatTest.scala` | scala | 28 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 7 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/EmptyPublisherTest.scala` | scala | 26 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 8 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FanoutPublisherTest.scala` | scala | 35 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 9 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FilePublisherTest.scala` | scala | 59 | 0 | fail (0) | TCK:PekkoPublisherVerification; has_loop |
| 10 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FlatMapConcatDoubleSubscriberTest.scala` | scala | 40 | 0 | fail (0) | TCK:PekkoSubscriberBlackboxVerification |
| 11 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FlatMapPrefixTest.scala` | scala | 31 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 12 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FlattenTest.scala` | scala | 31 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 13 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FoldSinkSubscriberTest.scala` | scala | 27 | 0 | fail (0) | TCK:PekkoSubscriberBlackboxVerification |
| 14 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/ForeachSinkSubscriberTest.scala` | scala | 30 | 0 | fail (0) | TCK:PekkoSubscriberBlackboxVerification; has_loop |
| 15 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FusableProcessorTest.scala` | scala | 34 | 0 | fail (0) | TCK:PekkoIdentityProcessorVerification |
| 16 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FuturePublisherTest.scala` | scala | 34 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 17 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/GroupByTest.scala` | scala | 38 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 18 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/InputStreamSourceTest.scala` | scala | 44 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 19 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/IterablePublisherTest.scala` | scala | 28 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 20 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/IterablePublisherViaJavaFlowPublisherTest.scala` | scala | 37 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 21 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/MapTest.scala` | scala | 29 | 0 | fail (0) | TCK:PekkoIdentityProcessorVerification |
| 22 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/MaybeSourceTest.scala` | scala | 30 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 23 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/PrefixAndTailTest.scala` | scala | 33 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 24 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/SingleElementSourceTest.scala` | scala | 28 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 25 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/SinkholeSubscriberTest.scala` | scala | 61 | 0 | fail (0) | TCK:SubscriberWhiteboxVerification |
| 26 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/SplitWhenTest.scala` | scala | 37 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 27 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/TransformProcessorTest.scala` | scala | 48 | 0 | fail (0) | TCK:PekkoIdentityProcessorVerification |
| 28 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/VirtualPublisherTest.scala` | scala | 43 | 0 | fail (0) | TCK:PekkoIdentityProcessorVerification |
| 29 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/StreamAttributeDocTest.java` | java | 73 | 1 | N/A (Java) | junit_java |
| 30 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/StreamTest.java` | java | 30 | 0 | N/A (Java) | abstract/trait; junit_java |
| 31 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/io/InputStreamSinkTest.java` | java | 53 | 1 | N/A (Java) | junit_java |
| 32 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/io/OutputStreamSinkTest.java` | java | 73 | 1 | N/A (Java) | junit_java |
| 33 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/io/OutputStreamSourceTest.java` | java | 67 | 1 | N/A (Java) | junit_java |
| 34 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/io/SinkAsJavaSourceTest.java` | java | 46 | 1 | N/A (Java) | junit_java |
| 35 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/AttributesTest.java` | java | 80 | 6 | N/A (Java) | junit_java |
| 36 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowLogWithMarkerTest.java` | java | 33 | 0 | N/A (Java) | junit_java |
| 37 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowTest.java` | java | 2256 | 98 | N/A (Java) | junit_java |
| 38 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowThrottleTest.java` | java | 57 | 1 | N/A (Java) | junit_java |
| 39 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowUnfoldAsyncTest.java` | java | 57 | 1 | N/A (Java) | junit_java |
| 40 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowWithContextTest.java` | java | 207 | 4 | N/A (Java) | junit_java |
| 41 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowWithContextThrottleTest.java` | java | 73 | 1 | N/A (Java) | junit_java |
| 42 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FramingTest.java` | java | 41 | 1 | N/A (Java) | junit_java |
| 43 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/GraphDslTest.java` | java | 353 | 11 | N/A (Java) | junit_java |
| 44 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/JavaFlowSupportCompileTest.java` | java | 56 | 1 | N/A (Java) | junit_java |
| 45 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/JsonFramingTest.java` | java | 64 | 1 | N/A (Java) | junit_java |
| 46 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/KillSwitchTest.java` | java | 114 | 3 | N/A (Java) | junit_java |
| 47 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/LazyAndFutureFlowTest.java` | java | 73 | 3 | N/A (Java) | junit_java |
| 48 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/LazyAndFutureSourcesTest.java` | java | 109 | 6 | N/A (Java) | junit_java |
| 49 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/RetryFlowTest.java` | java | 285 | 4 | N/A (Java) | junit_java |
| 50 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/RunnableGraphTest.java` | java | 52 | 2 | N/A (Java) | junit_java |
| 51 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SetupTest.java` | java | 83 | 3 | N/A (Java) | junit_java |
| 52 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SinkTest.java` | java | 427 | 25 | N/A (Java) | junit_java |
| 53 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceRunWithTest.java` | java | 44 | 0 | N/A (Java) | junit_java |
| 54 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceTest.java` | java | 2355 | 127 | N/A (Java) | junit_java |
| 55 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceUnfoldTest.java` | java | 29 | 0 | N/A (Java) | junit_java |
| 56 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceWithContextTest.java` | java | 188 | 3 | N/A (Java) | junit_java |
| 57 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceWithContextThrottleTest.java` | java | 53 | 1 | N/A (Java) | junit_java |
| 58 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/TcpTest.java` | java | 236 | 3 | N/A (Java) | junit_java |
| 59 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/stage/StageTest.java` | java | 50 | 1 | N/A (Java) | junit_java |
| 60 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/ActorMaterializerSpec.scala` | scala | 187 | 8 | fail (0) |  |
| 61 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/DslConsistencySpec.scala` | scala | 172 | 2 | fail (0) | has_loop,interpolated_case |
| 62 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/DslFactoriesConsistencySpec.scala` | scala | 335 | 1 | fail (0) | has_loop,interpolated_case |
| 63 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/FusingSpec.scala` | scala | 541 | 24 | ok (24) | has_loop |
| 64 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/MaterializerWithAttributesSpec.scala` | scala | 115 | 3 | fail (0) |  |
| 65 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/SourceLocationAttributeSpec.scala` | scala | 31 | 1 | ok (1) |  |
| 66 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/StreamAttributeDocSpec.scala` | scala | 54 | 1 | ok (1) | has_loop |
| 67 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/StreamDispatcherSpec.scala` | scala | 43 | 2 | ok (2) |  |
| 68 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/SystemMaterializerSpec.scala` | scala | 56 | 2 | ok (2) |  |
| 69 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala` | scala | 286 | 14 | ok (14) |  |
| 70 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/FixedBufferSpec.scala` | scala | 161 | 15 | fail (0) | has_loop,interpolated_heading |
| 71 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala` | scala | 461 | 17 | fail (0) |  |
| 72 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/LinearTraversalBuilderSpec.scala` | scala | 922 | 58 | fail (0) | pending_case |
| 73 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala` | scala | 294 | 8 | fail (0) | has_loop |
| 74 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/SubInletOutletSpec.scala` | scala | 216 | 8 | fail (0) |  |
| 75 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala` | scala | 511 | 30 | fail (0) | has_loop |
| 76 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala` | scala | 650 | 43 | fail (0) |  |
| 77 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala` | scala | 495 | 13 | ok (13) |  |
| 78 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala` | scala | 306 | 9 | ok (9) | has_loop |
| 79 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ChasingEventsSpec.scala` | scala | 133 | 3 | ok (3) |  |
| 80 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterFailureModesSpec.scala` | scala | 128 | 9 | fail (0) |  |
| 81 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala` | scala | 1205 | 31 | fail (0) | has_loop,interpolated_case |
| 82 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala` | scala | 433 | 14 | fail (0) | has_loop |
| 83 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InstrumentationPointsSpec.scala` | scala | 44 | 1 | fail (0) |  |
| 84 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSpec.scala` | scala | 626 | 24 | fail (0) |  |
| 85 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterStressSpec.scala` | scala | 137 | 5 | fail (0) |  |
| 86 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala` | scala | 197 | 9 | fail (0) |  |
| 87 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/KeepGoingStageSpec.scala` | scala | 220 | 4 | ok (4) | has_loop |
| 88 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/LifecycleInterpreterSpec.scala` | scala | 266 | 13 | fail (0) |  |
| 89 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/io/TLSUtilsSpec.scala` | scala | 117 | 5 | ok (5) |  |
| 90 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/ByteStringParserSpec.scala` | scala | 173 | 5 | fail (0) |  |
| 91 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSinkSpec.scala` | scala | 250 | 10 | ok (10) |  |
| 92 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSourceSpec.scala` | scala | 321 | 12 | fail (0) | has_loop,interpolated_case |
| 93 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala` | scala | 287 | 20 | ok (20) | has_loop |
| 94 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala` | scala | 171 | 9 | ok (9) |  |
| 95 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala` | scala | 156 | 8 | ok (8) |  |
| 96 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala` | scala | 228 | 10 | ok (10) | has_loop |
| 97 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala` | scala | 1007 | 28 | fail (0) | has_loop |
| 98 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageCancellationSpec.scala` | scala | 331 | 3 | fail (0) | has_loop,interpolated_case |
| 99 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageEdgeCasesSpec.scala` | scala | 340 | 14 | ok (14) | has_loop |
| 100 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala` | scala | 1176 | 36 | fail (0) | has_loop,interpolated_case |
| 101 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala` | scala | 659 | 8 | fail (0) | has_loop,interpolated_case |
| 102 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportBackpressureSpec.scala` | scala | 149 | 1 | fail (0) | has_loop,interpolated_case |
| 103 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala` | scala | 541 | 16 | fail (0) | has_loop,interpolated_case |
| 104 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/CoderSpec.scala` | scala | 213 | 18 | fail (0) | abstract/trait; has_loop,interpolated_heading |
| 105 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/CompressionWithoutZstdSpec.scala` | scala | 91 | 1 | fail (0) |  |
| 106 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/DeflateAutoFlushSpec.scala` | scala | 30 | 0 | fail (0) |  |
| 107 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/DeflateSpec.scala` | scala | 45 | 1 | ok (1) |  |
| 108 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/GzipAutoFlushSpec.scala` | scala | 30 | 0 | fail (0) |  |
| 109 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/GzipSpec.scala` | scala | 60 | 5 | ok (5) |  |
| 110 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/GzipWithCustomCompressionLevelSpec.scala` | scala | 53 | 4 | ok (4) |  |
| 111 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/ZstdAutoFlushSpec.scala` | scala | 31 | 0 | fail (0) |  |
| 112 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/ZstdSpec.scala` | scala | 374 | 24 | ok (24) | has_loop |
| 113 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefBackpressureSinkSpec.scala` | scala | 263 | 10 | ok (10) | has_loop |
| 114 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefBackpressureSourceSpec.scala` | scala | 158 | 5 | ok (5) | has_loop |
| 115 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefSinkSpec.scala` | scala | 69 | 3 | ok (3) |  |
| 116 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefSourceSpec.scala` | scala | 318 | 18 | ok (18) | has_loop |
| 117 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/AggregateWithBoundarySpec.scala` | scala | 401 | 12 | fail (0) |  |
| 118 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/AttributesSpec.scala` | scala | 766 | 33 | fail (0) |  |
| 119 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BidiFlowSpec.scala` | scala | 178 | 10 | ok (10) |  |
| 120 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala` | scala | 245 | 12 | fail (0) | has_loop |
| 121 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CancellationStrategySpec.scala` | scala | 287 | 11 | fail (0) |  |
| 122 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CollectionSinkSpec.scala` | scala | 71 | 5 | fail (0) |  |
| 123 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CompressionSpec.scala` | scala | 61 | 3 | ok (3) |  |
| 124 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CoupledTerminationFlowSpec.scala` | scala | 279 | 5 | fail (0) | has_loop,interpolated_case |
| 125 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala` | scala | 193 | 15 | ok (15) | has_loop |
| 126 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FailedSourceSpec.scala` | scala | 40 | 1 | ok (1) |  |
| 127 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowAlsoToAllSpec.scala` | scala | 46 | 2 | ok (2) |  |
| 128 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowAlsoToSpec.scala` | scala | 288 | 11 | ok (11) |  |
| 129 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowAppendSpec.scala` | scala | 69 | 4 | fail (0) | has_loop |
| 130 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowAskSpec.scala` | scala | 270 | 11 | fail (0) | has_loop |
| 131 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchSpec.scala` | scala | 399 | 16 | ok (16) | has_loop |
| 132 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchWeightedSpec.scala` | scala | 54 | 1 | ok (1) |  |
| 133 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBufferSpec.scala` | scala | 241 | 9 | fail (0) | has_loop,interpolated_case |
| 134 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala` | scala | 85 | 5 | ok (5) |  |
| 135 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala` | scala | 58 | 2 | ok (2) | has_loop |
| 136 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectTypeSpec.scala` | scala | 53 | 2 | ok (2) |  |
| 137 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala` | scala | 93 | 5 | ok (5) |  |
| 138 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCompileSpec.scala` | scala | 133 | 16 | fail (0) |  |
| 139 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala` | scala | 112 | 6 | ok (6) | has_loop |
| 140 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala` | scala | 231 | 9 | ok (9) | has_loop |
| 141 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatSpec.scala` | scala | 604 | 39 | fail (0) | has_loop |
| 142 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConflateSpec.scala` | scala | 299 | 11 | ok (11) | has_loop |
| 143 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDelaySpec.scala` | scala | 479 | 26 | ok (26) | has_loop |
| 144 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDetacherSpec.scala` | scala | 52 | 3 | ok (3) |  |
| 145 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDispatcherSpec.scala` | scala | 49 | 2 | fail (0) | has_loop |
| 146 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDoOnCancelSpec.scala` | scala | 118 | 5 | ok (5) |  |
| 147 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDoOnFirstSpec.scala` | scala | 126 | 7 | ok (7) |  |
| 148 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala` | scala | 79 | 4 | ok (4) |  |
| 149 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropSpec.scala` | scala | 50 | 2 | ok (2) | has_loop |
| 150 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWhileSpec.scala` | scala | 60 | 4 | ok (4) |  |
| 151 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWithinSpec.scala` | scala | 66 | 2 | ok (2) | has_loop |
| 152 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowExpandSpec.scala` | scala | 352 | 16 | ok (16) | has_loop |
| 153 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowExtrapolateSpec.scala` | scala | 283 | 11 | ok (11) | has_loop |
| 154 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala` | scala | 112 | 6 | ok (6) | has_loop |
| 155 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala` | scala | 266 | 9 | fail (0) | has_loop,interpolated_case |
| 156 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala` | scala | 749 | 35 | fail (0) | interpolated_heading |
| 157 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala` | scala | 457 | 26 | fail (0) | has_loop,interpolated_case |
| 158 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFoldAsyncSpec.scala` | scala | 332 | 21 | ok (21) |  |
| 159 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFoldSpec.scala` | scala | 95 | 10 | ok (10) |  |
| 160 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFoldWhileSpec.scala` | scala | 46 | 3 | ok (3) |  |
| 161 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala` | scala | 67 | 4 | ok (4) | has_loop |
| 162 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala` | scala | 112 | 7 | ok (7) |  |
| 163 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFutureFlowSpec.scala` | scala | 538 | 24 | fail (0) | interpolated_heading |
| 164 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala` | scala | 729 | 23 | ok (23) | has_loop |
| 165 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedAdjacentByWeightedSpec.scala` | scala | 187 | 14 | ok (14) |  |
| 166 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedSpec.scala` | scala | 51 | 2 | ok (2) | has_loop |
| 167 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala` | scala | 114 | 9 | ok (9) |  |
| 168 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWithinSpec.scala` | scala | 466 | 20 | fail (0) | has_loop |
| 169 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowIdleInjectSpec.scala` | scala | 208 | 11 | ok (11) | has_loop |
| 170 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInitialDelaySpec.scala` | scala | 58 | 3 | ok (3) |  |
| 171 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala` | scala | 127 | 7 | fail (0) | has_loop |
| 172 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveSpec.scala` | scala | 267 | 14 | fail (0) | has_loop |
| 173 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowIntersperseSpec.scala` | scala | 83 | 8 | ok (8) |  |
| 174 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowIteratorSpec.scala` | scala | 193 | 10 | fail (0) |  |
| 175 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowJoinSpec.scala` | scala | 166 | 6 | ok (6) |  |
| 176 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowKillSwitchSpec.scala` | scala | 320 | 18 | ok (18) |  |
| 177 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitSpec.scala` | scala | 74 | 5 | ok (5) |  |
| 178 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitWeightedSpec.scala` | scala | 75 | 5 | ok (5) |  |
| 179 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLogSpec.scala` | scala | 192 | 10 | fail (0) |  |
| 180 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLogWithMarkerSpec.scala` | scala | 211 | 10 | fail (0) |  |
| 181 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncPartitionedSpec.scala` | scala | 677 | 24 | fail (0) | has_loop,interpolated_case |
| 182 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala` | scala | 604 | 30 | ok (30) | has_loop |
| 183 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncUnorderedSpec.scala` | scala | 433 | 22 | ok (22) | has_loop |
| 184 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapConcatSpec.scala` | scala | 88 | 5 | ok (5) | has_loop |
| 185 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapErrorSpec.scala` | scala | 82 | 5 | ok (5) |  |
| 186 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapSpec.scala` | scala | 58 | 2 | ok (2) | has_loop |
| 187 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapWithResourceSpec.scala` | scala | 634 | 23 | ok (23) | has_loop |
| 188 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMergeAllSpec.scala` | scala | 67 | 4 | ok (4) |  |
| 189 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMergeSpec.scala` | scala | 217 | 12 | fail (0) | has_loop |
| 190 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMonitorSpec.scala` | scala | 91 | 7 | ok (7) |  |
| 191 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnCompleteSpec.scala` | scala | 106 | 5 | ok (5) | has_loop |
| 192 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnErrorCompleteSpec.scala` | scala | 99 | 5 | ok (5) |  |
| 193 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnErrorContinueSpec.scala` | scala | 99 | 5 | ok (5) |  |
| 194 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOrElseSpec.scala` | scala | 173 | 12 | fail (0) | has_loop |
| 195 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala` | scala | 293 | 16 | ok (16) |  |
| 196 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrependSpec.scala` | scala | 50 | 2 | fail (0) | has_loop |
| 197 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPublisherSinkSpec.scala` | scala | 44 | 2 | ok (2) |  |
| 198 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverSpec.scala` | scala | 82 | 5 | ok (5) |  |
| 199 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala` | scala | 714 | 42 | ok (42) |  |
| 200 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala` | scala | 103 | 12 | ok (12) |  |
| 201 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowScanAsyncSpec.scala` | scala | 288 | 19 | fail (0) |  |
| 202 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowScanSpec.scala` | scala | 101 | 8 | ok (8) |  |
| 203 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSectionSpec.scala` | scala | 108 | 5 | fail (0) | has_loop |
| 204 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSlidingSpec.scala` | scala | 84 | 4 | ok (4) |  |
| 205 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSpec.scala` | scala | 669 | 37 | fail (0) | has_loop,interpolated_case |
| 206 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala` | scala | 316 | 11 | ok (11) |  |
| 207 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala` | scala | 399 | 13 | ok (13) |  |
| 208 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala` | scala | 135 | 4 | ok (4) | has_loop |
| 209 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala` | scala | 553 | 24 | ok (24) |  |
| 210 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala` | scala | 70 | 5 | ok (5) |  |
| 211 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala` | scala | 299 | 16 | ok (16) | has_loop |
| 212 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeSpec.scala` | scala | 60 | 3 | ok (3) | has_loop |
| 213 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala` | scala | 66 | 5 | ok (5) |  |
| 214 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWithinSpec.scala` | scala | 70 | 2 | ok (2) | has_loop |
| 215 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowThrottleSpec.scala` | scala | 473 | 28 | ok (28) | has_loop |
| 216 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWatchSpec.scala` | scala | 88 | 3 | fail (0) |  |
| 217 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWatchTerminationSpec.scala` | scala | 89 | 6 | ok (6) |  |
| 218 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala` | scala | 62 | 4 | ok (4) | has_loop |
| 219 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala` | scala | 121 | 6 | fail (0) |  |
| 220 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala` | scala | 300 | 11 | ok (11) | has_loop |
| 221 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextThrottleSpec.scala` | scala | 217 | 10 | fail (0) |  |
| 222 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipAllSpec.scala` | scala | 109 | 3 | fail (0) |  |
| 223 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipSpec.scala` | scala | 102 | 6 | fail (0) | has_loop |
| 224 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipWithIndexSpec.scala` | scala | 101 | 3 | ok (3) | has_loop |
| 225 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipWithSpec.scala` | scala | 162 | 11 | ok (11) | has_loop |
| 226 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ForComprehensionsCompileSpec.scala` | scala | 118 | 7 | ok (7) | has_loop |
| 227 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FramingSpec.scala` | scala | 445 | 16 | ok (16) | has_loop |
| 228 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala` | scala | 322 | 27 | fail (0) |  |
| 229 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBackedFlowSpec.scala` | scala | 362 | 15 | fail (0) |  |
| 230 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBalanceSpec.scala` | scala | 398 | 13 | ok (13) |  |
| 231 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBroadcastSpec.scala` | scala | 351 | 13 | ok (13) |  |
| 232 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphConcatSpec.scala` | scala | 165 | 7 | fail (0) | has_loop |
| 233 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphDSLCompileSpec.scala` | scala | 439 | 19 | fail (0) | has_loop |
| 234 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMatValueSpec.scala` | scala | 298 | 17 | ok (17) |  |
| 235 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergeLatestSpec.scala` | scala | 167 | 4 | fail (0) |  |
| 236 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergePreferredSpec.scala` | scala | 123 | 4 | ok (4) |  |
| 237 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergePrioritizedNSpec.scala` | scala | 189 | 5 | ok (5) | has_loop |
| 238 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergePrioritizedSpec.scala` | scala | 170 | 4 | ok (4) | has_loop |
| 239 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergeSequenceSpec.scala` | scala | 96 | 6 | fail (0) | has_loop |
| 240 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergeSortedSpec.scala` | scala | 62 | 1 | ok (1) |  |
| 241 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergeSpec.scala` | scala | 211 | 8 | fail (0) | has_loop |
| 242 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphOpsIntegrationSpec.scala` | scala | 272 | 8 | ok (8) | has_loop |
| 243 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphPartialSpec.scala` | scala | 134 | 4 | ok (4) |  |
| 244 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphPartitionSpec.scala` | scala | 397 | 15 | fail (0) |  |
| 245 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala` | scala | 243 | 6 | ok (6) |  |
| 246 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipSpec.scala` | scala | 216 | 7 | ok (7) |  |
| 247 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala` | scala | 377 | 9 | ok (9) |  |
| 248 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala` | scala | 68 | 4 | ok (4) |  |
| 249 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestSpec.scala` | scala | 309 | 14 | ok (14) | has_loop |
| 250 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala` | scala | 327 | 10 | ok (10) |  |
| 251 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala` | scala | 243 | 10 | fail (0) |  |
| 252 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipSpec.scala` | scala | 243 | 10 | fail (0) |  |
| 253 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithNSpec.scala` | scala | 219 | 12 | ok (12) | has_loop |
| 254 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala` | scala | 228 | 8 | ok (8) |  |
| 255 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala` | scala | 116 | 9 | ok (9) |  |
| 256 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HubSpec.scala` | scala | 1092 | 55 | ok (55) | has_loop |
| 257 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/JsonFramingSpec.scala` | scala | 600 | 37 | fail (0) | has_loop |
| 258 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala` | scala | 79 | 6 | ok (6) |  |
| 259 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazyFlowSpec.scala` | scala | 275 | 15 | ok (15) |  |
| 260 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySinkSpec.scala` | scala | 49 | 1 | ok (1) |  |
| 261 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala` | scala | 454 | 33 | ok (33) |  |
| 262 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/MaybeSourceSpec.scala` | scala | 122 | 7 | ok (7) |  |
| 263 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/NeverSourceSpec.scala` | scala | 42 | 1 | ok (1) |  |
| 264 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/PublisherSinkSpec.scala` | scala | 65 | 3 | ok (3) |  |
| 265 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSinkSpec.scala` | scala | 242 | 16 | ok (16) | has_loop |
| 266 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala` | scala | 404 | 30 | fail (0) | has_loop |
| 267 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/RestartSpec.scala` | scala | 1029 | 36 | fail (0) | has_loop |
| 268 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/RetryFlowSpec.scala` | scala | 591 | 27 | fail (0) |  |
| 269 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ReverseArrowSpec.scala` | scala | 261 | 19 | fail (0) |  |
| 270 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/RunnableGraphSpec.scala` | scala | 48 | 3 | ok (3) |  |
| 271 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala` | scala | 53 | 3 | ok (3) |  |
| 272 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkAsJavaStreamSpec.scala` | scala | 81 | 7 | ok (7) |  |
| 273 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkFoldSpec.scala` | scala | 35 | 1 | ok (1) |  |
| 274 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala` | scala | 268 | 7 | ok (7) | has_loop |
| 275 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala` | scala | 566 | 46 | fail (0) | has_loop |
| 276 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceFromPublisherSpec.scala` | scala | 38 | 1 | fail (0) |  |
| 277 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala` | scala | 87 | 6 | ok (6) |  |
| 278 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSpec.scala` | scala | 955 | 75 | ok (75) | has_loop |
| 279 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceWithContextSpec.scala` | scala | 370 | 18 | ok (18) | has_loop |
| 280 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/StageActorRefSpec.scala` | scala | 371 | 11 | fail (0) |  |
| 281 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/StreamConvertersSpec.scala` | scala | 384 | 25 | ok (25) |  |
| 282 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/StreamRefsSpec.scala` | scala | 699 | 27 | fail (0) | has_loop |
| 283 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SubscriberSinkSpec.scala` | scala | 37 | 1 | ok (1) |  |
| 284 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SubscriberSourceSpec.scala` | scala | 37 | 1 | ok (1) |  |
| 285 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SubstreamSubscriptionTimeoutSpec.scala` | scala | 132 | 3 | ok (3) |  |
| 286 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TakeLastSinkSpec.scala` | scala | 108 | 6 | ok (6) | has_loop |
| 287 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala` | scala | 143 | 8 | ok (8) |  |
| 288 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TlsEngineSelectionSpec.scala` | scala | 37 | 2 | fail (0) |  |
| 289 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/UnfoldResourceAsyncSourceSpec.scala` | scala | 464 | 21 | ok (21) | has_loop |
| 290 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/UnfoldResourceSourceSpec.scala` | scala | 297 | 11 | ok (11) | has_loop |
| 291 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/WithContextUsageSpec.scala` | scala | 225 | 5 | ok (5) |  |
| 292 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/snapshot/MaterializerStateSpec.scala` | scala | 144 | 5 | ok (5) |  |
| 293 | `stream-typed-tests` | `stream-typed-tests/src/test/scala/org/apache/pekko/stream/MapAsyncPartitionedSpec.scala` | scala | 521 | 22 | fail (0) | has_loop |
| 294 | `stream-typed` | `stream-typed/src/test/java/docs/javadsl/ActorFlowCompileTest.java` | java | 148 | 0 | N/A (Java) | junit_java |
| 295 | `stream-typed` | `stream-typed/src/test/java/org/apache/pekko/stream/typed/javadsl/ActorSourceSinkCompileTest.java` | java | 126 | 0 | N/A (Java) | junit_java |
| 296 | `stream-typed` | `stream-typed/src/test/java/org/apache/pekko/stream/typed/javadsl/CustomGuardianAndMaterializerTest.java` | java | 86 | 3 | N/A (Java) | junit_java |
| 297 | `stream-typed` | `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala` | scala | 212 | 9 | fail (0) |  |
| 298 | `stream-typed` | `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala` | scala | 177 | 6 | fail (0) |  |
| 299 | `stream-typed` | `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala` | scala | 80 | 4 | fail (0) |  |
| 300 | `stream-typed` | `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala` | scala | 72 | 2 | fail (0) |  |
