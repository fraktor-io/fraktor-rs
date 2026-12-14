# 束 2：Reactive Streams TCK（24 ファイル）の規則別件数と台帳下書き（#1945）

[English](bundle2-tck-rules.md) | 日本語

- 原典: Apache Pekko `v2.0.0`（`9fbd2283b1`、`project/Dependencies.scala` で `reactiveStreamsVersion = "1.0.4"`）
- TCK 原典: `reactive-streams/reactive-streams-jvm` tag `v1.0.4`（commit `944163a4b2477a2bebaaada86b0ba910b6302f2f`）の `tck/src/main/java/org/reactivestreams/tck/` 配下 4 ファイル。
- 数え方: 各 Java 検証クラス内のコメント外 `@Test` 注釈（`@Override @Test` を含む）に続く `public void <name>(...)` メソッドを機械抽出し、接頭辞（`required_`・`stochastic_`・`optional_`・`untested_`・その他）および規則節（`spec1xx`＝Rule 1.x、`spec2xx`＝Rule 2.x、`spec3xx`＝Rule 3.x）ごとに集計した。除外の可否は決めない。

## 2.1 `reactive-streams-tck` 1.0.4 検証クラス別の `@Test` 件数

| 検証クラス（v1.0.4） | `@Test` 計 | `required` | `stochastic` | `optional` | `untested`（スキップ） | その他 | Rule 1.x | Rule 2.x | Rule 3.x | 他 | Pekko 24 ファイル中の該当数 | 延べ件数 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `PublisherVerification.java` | 38 | 22 | 1 | 8 | 7 | 0 | 20 | 0 | 14 | 4 | 15 | 570 |
| `SubscriberBlackboxVerification.java` | 26 | 11 | 0 | 0 | 15 | 0 | 0 | 19 | 7 | 0 | 4 | 104 |
| `SubscriberWhiteboxVerification.java` | 27 | 14 | 0 | 0 | 13 | 0 | 0 | 19 | 7 | 1 | 1 | 27 |
| `IdentityProcessorVerification.java` | 68 | 38 | 1 | 8 | 20 | 1 | 21 | 19 | 21 | 7 | 4 | 272 |
| **合計** | — | — | — | — | — | — | — | — | — | — | **24** | **973** |

（延べ 973 件の内訳：接頭辞による対象 715 件［必須系 `required` 540 件＋`stochastic` 19 件＋接頭辞なし `mustImmediatelyPassOnOnErrorEventsReceivedFromItsUpstreamToItsDownstream` 4 件＝計 563 件、`optional` 152 件］、`untested` 258 件。）

> 注記：上記 715 件はテスト名の接頭辞（`required_`・`stochastic_`・`optional_` および接頭辞なし 1 件）による静的な `@Test` 注釈数であり、実行時に実際に走るテスト件数ではない。TCK 1.0.4 の `activePublisherTest` は、要求要素数が各 Publisher の `maxElementsFromPublisher()` を超えるテストを `SkipException` で省略し、`maxElementsFromPublisher()` が `Long.MAX_VALUE` を返す場合は `onComplete` を要求するテストも省略する（例：`maxElementsFromPublisher()` が 0 の場合は 5 要素を要求する `required_spec101_...` も省略される）。`optional_` 検査も実装側の対応可否により実行時にスキップされ得る。

## 2.2 規則番号別の検査数・算出根拠・代替案

各行の「延べ件数」は `PublisherVerification × 15 + SubscriberBlackboxVerification × 4 + SubscriberWhiteboxVerification × 1 + IdentityProcessorVerification × 4` で算出している（全行合計 973 件）。

| 規則番号 | Pub (×15) | SubBB (×4) | SubWB (×1) | IdProc (×4) | 延べ件数 | 算出根拠（v1.0.4 `@Test` メソッド接頭辞内訳） | 代替案（Quint 不変条件／Rust 試験） |
|---|---:|---:|---:|---:|---:|---|---|
| `spec101` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `required` 1（`subscriptionRequestMustResultInTheCorrectNumberOfProducedElements`） | Quint `boundary_demand.qnt`: `emittedNeverExceedsDemand`＋`rs_publisher_rules_test.rs`（要求数通りの送出） |
| `spec102` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `required` 1（`maySignalLessThanRequestedAndTerminateSubscription`） | Quint `boundary_demand.qnt`: `emittedNeverExceedsDemand`＋`rs_publisher_rules_test.rs`（要求未満での早期完了） |
| `spec103` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `stochastic` 1（`mustSignalOnMethodsSequentially`） | Quint `boundary_demand.qnt`: `signalsAreSequential`＋`rs_publisher_rules_test.rs`（並行送出なし） |
| `spec104` | 1 | 0 | 0 | 2 | 23 | Pub `optional` 1、IdProc `optional` 1＋`required` 1（`mustCallOnErrorOnAllItsSubscribersIfItEncountersANonRecoverableError`） | Quint `boundary_demand.qnt`: `failureSignalsOnError`＋`rs_publisher_rules_test.rs`／`rs_processor_rules_test.rs`（全購読者への `onError`） |
| `spec105` | 2 | 0 | 0 | 2 | 38 | Pub・IdProc 各 `required` 1＋`optional` 1（有限・空ストリームの `onComplete`） | Quint `boundary_demand.qnt`: `finiteStreamTerminates`＋`rs_publisher_rules_test.rs`（有限・空ストリーム完了） |
| `spec106` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `untested` 1（終了後のキャンセル扱い） | Quint `boundary_demand.qnt`: `terminalCancelsSubscription`（TCK 上も `untested`） |
| `spec107` | 2 | 0 | 0 | 2 | 38 | Pub・IdProc 各 `required` 1（`onComplete` 後）＋`untested` 1（`onError` 後） | Quint `boundary_demand.qnt`: `noSignalAfterTerminal`＋`rs_publisher_rules_test.rs`（終了後の追加通知禁止） |
| `spec108` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `untested` 1（キャンセル済み購読への終了通知抑止） | Quint `boundary_demand.qnt`: `cancelledStopsSignals`（TCK 上も `untested`） |
| `spec109` | 4 | 0 | 0 | 4 | 76 | Pub・IdProc 各 `required` 3（null 拒否・`onSubscribe` 発行・拒否時 `onError`）＋`untested` 1（非致命例外非送出） | Rust の型システムで null 非許容を保証＋`rs_publisher_rules_test.rs`（`onSubscribe` 発行・購読拒否時の `onError`） |
| `spec110` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `untested` 1（同一購読者の二重購読拒否） | Quint `boundary_demand.qnt`: `duplicateSubscribeRejected`（TCK 上も `untested`） |
| `spec111` | 5 | 0 | 0 | 5 | 95 | Pub・IdProc 各 `optional` 5（複数購読・マルチキャスト整合） | `rs_publisher_rules_test.rs`（fanout 対応ステージに対する複数購読独立性・同順序送出） |
| `spec201` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `required` 1（`mustSignalDemandViaSubscriptionRequest`） | Quint `boundary_demand.qnt`: `subscriberRequestsDemand`＋`rs_subscriber_rules_test.rs`（初期需要要求） |
| `spec202` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（非同期ディスパッチ推奨） | `GraphInterpreter` の非同期境界テスト（TCK 上も `untested`） |
| `spec203` | 0 | 2 | 2 | 2 | 18 | SubBB・SubWB・IdProc 各 `required` 2（`onComplete`/`onError` 内での Subscription/Publisher 呼出禁止） | Quint `boundary_demand.qnt`: `noCallbackInTerminal`＋`rs_subscriber_rules_test.rs` |
| `spec204` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（終了後のキャンセル扱い） | Quint `boundary_demand.qnt`: `terminalReleasesSubscription`（TCK 上も `untested`） |
| `spec205` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `required` 1（二重 `onSubscribe` 時の即時 `cancel`） | Quint `boundary_demand.qnt`: `duplicateSubscribeCancels`＋`rs_subscriber_rules_test.rs` |
| `spec206` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（無効化時の `cancel`） | `rs_subscriber_rules_test.rs` の drop/終了時キャンセル確認（TCK 上も `untested`） |
| `spec207` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（`Subscription` 呼出の同期化） | Rust 所有権・`Send`/`Sync` と `GraphInterpreter` 単一島直列化（TCK 上も `untested`） |
| `spec208` | 0 | 1 | 1 | 1 | 9 | SubBB `untested` 1、SubWB・IdProc 各 `required` 1（`cancel` 後の `onNext` 受容） | Quint `boundary_demand.qnt`: `cancelToleratesInFlightNext`＋`rs_subscriber_rules_test.rs` |
| `spec209` | 0 | 2 | 2 | 2 | 18 | SubBB・SubWB・IdProc 各 `required` 2（`request` 有無双方での `onComplete` 受容） | `rs_subscriber_rules_test.rs`（`request` 前後での `onComplete` 正常終了） |
| `spec210` | 0 | 2 | 2 | 2 | 18 | SubBB・SubWB・IdProc 各 `required` 2（`request` 有無双方での `onError` 受容） | `rs_subscriber_rules_test.rs`（`request` 前後での `onError` 正常処理） |
| `spec211` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（happens-before 保証） | Rust のチャネル／`Mutex` による happens-before 保証（TCK 上も `untested`） |
| `spec212` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（同一オブジェクトに対する `onSubscribe` 二重呼出禁止） | Quint `boundary_demand.qnt`: `singleOnSubscribe`（TCK 上も `untested`） |
| `spec213` | 0 | 4 | 4 | 4 | 36 | SubBB・SubWB・IdProc 各 `required` 3（`onSubscribe`/`onNext`/`onError` の null 引数 NPE）＋`untested` 1（シグナル内例外禁止） | Rust の型システムで null 非許容をコンパイル時保証＋`rs_subscriber_rules_test.rs`（シグナル処理でパニックしない） |
| `spec301` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（Subscriber 文脈外からの呼出禁止） | Rust の所有権で `Subscription` を Subscriber 内に閉包（TCK 上も `untested`） |
| `spec302` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `required` 1（`onNext`/`onSubscribe` からの同期 `request` 許容） | `rs_subscription_rules_test.rs`（コールバック内同期 `request` の再入許容） |
| `spec303` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `required` 1（無制限再帰の禁止） | Quint `boundary_demand.qnt`: `boundedSyncRecursion`＋`rs_subscription_rules_test.rs`（トランポリン／再入上限） |
| `spec304` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `untested` 1（`request` 内の重い処理禁止） | `GraphInterpreter` 境界設計（TCK 上も `untested`） |
| `spec305` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `untested` 1（`cancel` 内の重い同期処理禁止） | `GraphInterpreter` 境界設計（TCK 上も `untested`） |
| `spec306` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `required` 1（`cancel` 後の `request` は no-op） | Quint `boundary_demand.qnt`: `requestAfterCancelIsNoop`＋`rs_subscription_rules_test.rs` |
| `spec307` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `required` 1（`cancel` の冪等性） | Quint `boundary_demand.qnt`: `cancelIsIdempotent`＋`rs_subscription_rules_test.rs` |
| `spec308` | 0 | 1 | 1 | 1 | 9 | SubBB `untested` 1、SubWB・IdProc 各 `required` 1（正の需要登録） | Quint `boundary_demand.qnt`: `positiveDemandAccumulates`＋`rs_subscription_rules_test.rs` |
| `spec309` | 3 | 0 | 0 | 3 | 57 | Pub・IdProc 各 `required` 2（0・負数で `IllegalArgumentException`）＋`optional` 1（メッセージ） | Quint `boundary_demand.qnt`: `nonPositiveDemandErrors`＋`rs_subscription_rules_test.rs`（`n <= 0` の `onError`） |
| `spec310` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（`request` 内の同期 `onNext` 許容） | `rs_subscription_rules_test.rs`（同期送出パス許容、TCK 上も `untested`） |
| `spec311` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（`request` 内の同期終了通知許容） | `rs_subscription_rules_test.rs`（同期終了パス許容、TCK 上も `untested`） |
| `spec312` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `required` 1（`cancel` 後の送出停止） | Quint `boundary_demand.qnt`: `cancelledStopsSignals`＋`rs_subscription_rules_test.rs` |
| `spec313` | 1 | 0 | 0 | 1 | 19 | Pub・IdProc 各 `required` 1（`cancel` 後の Subscriber 参照解放） | `rs_subscription_rules_test.rs`（`Weak::upgrade().is_none()` による参照解放検証） |
| `spec314` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（他購読無し時のシャットダウン許容） | `rs_subscription_rules_test.rs`（最終購読キャンセル後の停止、TCK 上も `untested`） |
| `spec315` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（`cancel` は例外を投げず必要時 `onError`） | `rs_subscription_rules_test.rs`（`cancel` 非パニック検証、TCK 上も `untested`） |
| `spec316` | 0 | 1 | 1 | 1 | 9 | SubBB・SubWB・IdProc 各 `untested` 1（`request` は例外を投げず必要時 `onError`） | `rs_subscription_rules_test.rs`（`request` 非パニック検証、TCK 上も `untested`） |
| `spec317` | 3 | 0 | 0 | 3 | 57 | Pub・IdProc 各 `required` 3（`Long.MAX_VALUE` までの単発・積算需要と飽和） | Quint `boundary_demand.qnt`: `demandSaturatesAtMax`＋`rs_subscription_rules_test.rs`（`i64::MAX` / `u64::MAX` 飽和） |
| その他（ハーネス検証・Processor 固有） | 4 | 0 | 1 | 7 | 89 | Pub `required` 4（1/3 要素生成・`maxElements`・再帰上限）、SubWB `required` 1（`exerciseWhiteboxHappyPath`）、IdProc `required` 6＋接頭辞なし 1（`mustImmediatelyPassOnOnErrorEventsReceivedFromItsUpstreamToItsDownstream`・`mustRequestFromUpstreamForElementsThatHaveBeenRequestedLongAgo` 等） | Quint `graph_interpreter.qnt`: `upstreamErrorPropagatesDownstream`＋`rs_processor_rules_test.rs`（上流 `onError` の即時伝搬・過去需要の上流伝搬・基本送出） |
| **合計** | **38** | **26** | **27** | **68** | **973** | — | — |

## 2.3 Pekko `stream-tests-tck` 全 24 ファイル一覧

| # | ファイル（`stream-tests-tck/.../tck/`） | 基底クラス | 継承 `@Test` 数 |
|---:|---|---|---:|
| 1 | `CancelledSinkSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 2 | `ConcatTest.scala` | `PekkoPublisherVerification` | 38 |
| 3 | `EmptyPublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 4 | `FanoutPublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 5 | `FilePublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 6 | `FlatMapConcatDoubleSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 7 | `FlatMapPrefixTest.scala` | `PekkoPublisherVerification` | 38 |
| 8 | `FlattenTest.scala` | `PekkoPublisherVerification` | 38 |
| 9 | `FoldSinkSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 10 | `ForeachSinkSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 11 | `FusableProcessorTest.scala` | `PekkoIdentityProcessorVerification` | 68 |
| 12 | `FuturePublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 13 | `GroupByTest.scala` | `PekkoPublisherVerification` | 38 |
| 14 | `InputStreamSourceTest.scala` | `PekkoPublisherVerification` | 38 |
| 15 | `IterablePublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 16 | `IterablePublisherViaJavaFlowPublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 17 | `MapTest.scala` | `PekkoIdentityProcessorVerification` | 68 |
| 18 | `MaybeSourceTest.scala` | `PekkoPublisherVerification` | 38 |
| 19 | `PrefixAndTailTest.scala` | `PekkoPublisherVerification` | 38 |
| 20 | `SingleElementSourceTest.scala` | `PekkoPublisherVerification` | 38 |
| 21 | `SinkholeSubscriberTest.scala` | `SubscriberWhiteboxVerification` | 27 |
| 22 | `SplitWhenTest.scala` | `PekkoPublisherVerification` | 38 |
| 23 | `TransformProcessorTest.scala` | `PekkoIdentityProcessorVerification` | 68 |
| 24 | `VirtualPublisherTest.scala` | `PekkoIdentityProcessorVerification` | 68 |

## 2.4 規則ごとの代わり（Quint 不変条件＋Rust 試験）の台帳行下書き

台帳へ正式に入れる形式はオーナー確認後のため、ここでは検証クラス別の件数と規則番号ごとの対応を分けた下書き（YAML）として示す。

```yaml
# Draft: Reactive Streams 1.0.4 TCK rule-level alternatives (not yet in ledger/nodes.yaml)
verification_classes:
  PublisherVerification:
    pekko_file_count: 15
    tests_by_group: { rule_1x: 20, rule_2x: 0, rule_3x: 14, other: 4, total: 38 }
  SubscriberBlackboxVerification:
    pekko_file_count: 4
    tests_by_group: { rule_1x: 0, rule_2x: 19, rule_3x: 7, other: 0, total: 26 }
  SubscriberWhiteboxVerification:
    pekko_file_count: 1
    tests_by_group: { rule_1x: 0, rule_2x: 19, rule_3x: 7, other: 1, total: 27 }
  IdentityProcessorVerification:
    pekko_file_count: 4
    tests_by_group: { rule_1x: 21, rule_2x: 19, rule_3x: 21, other: 7, total: 68 }

tck_rule_alternatives:
  # --- Rule 1.x (Publisher: 15 files x 20 = 300, IdentityProcessor: 4 files x 21 = 84) ---
  - rule: spec101
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#emittedNeverExceedsDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec102
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#emittedNeverExceedsDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec103
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#signalsAreSequential
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec104
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 2 }
    weighted_total: 23
    quint: boundary_demand.qnt#failureSignalsOnError
    rust_test: crates/fraktor-stream-testkit/tests/rs_processor_rules_test.rs
  - rule: spec105
    counts_by_class: { PublisherVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 38
    quint: boundary_demand.qnt#finiteStreamTerminates
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec106
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#terminalCancelsSubscription
    rust_test: untested_in_tck
  - rule: spec107
    counts_by_class: { PublisherVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 38
    quint: boundary_demand.qnt#noSignalAfterTerminal
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec108
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#cancelledStopsSignals
    rust_test: untested_in_tck
  - rule: spec109
    counts_by_class: { PublisherVerification: 4, IdentityProcessorVerification: 4 }
    weighted_total: 76
    quint: boundary_demand.qnt#subscribeIssuesOnSubscribe
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec110
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#duplicateSubscribeRejected
    rust_test: untested_in_tck
  - rule: spec111
    counts_by_class: { PublisherVerification: 5, IdentityProcessorVerification: 5 }
    weighted_total: 95
    quint: boundary_demand.qnt#multicastSubscribersIndependent
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs

  # --- Rule 2.x (SubBB: 4 x 19 = 76, SubWB: 1 x 19 = 19, IdProc: 4 x 19 = 76) ---
  - rule: spec201
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#subscriberRequestsDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec202
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: graph_interpreter.qnt#asyncBoundaryDispatch
    rust_test: untested_in_tck
  - rule: spec203
    counts_by_class: { SubscriberBlackboxVerification: 2, SubscriberWhiteboxVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 18
    quint: boundary_demand.qnt#noCallbackInTerminal
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec204
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#terminalReleasesSubscription
    rust_test: untested_in_tck
  - rule: spec205
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#duplicateSubscribeCancels
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec206
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#invalidatedSubscriberCancels
    rust_test: untested_in_tck
  - rule: spec207
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: graph_interpreter.qnt#singleIslandSerialized
    rust_test: untested_in_tck
  - rule: spec208
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#cancelToleratesInFlightNext
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec209
    counts_by_class: { SubscriberBlackboxVerification: 2, SubscriberWhiteboxVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 18
    quint: boundary_demand.qnt#acceptOnCompleteWithOrWithoutDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec210
    counts_by_class: { SubscriberBlackboxVerification: 2, SubscriberWhiteboxVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 18
    quint: boundary_demand.qnt#acceptOnErrorWithOrWithoutDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec211
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: graph_interpreter.qnt#happensBeforePreserved
    rust_test: untested_in_tck
  - rule: spec212
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#singleOnSubscribe
    rust_test: untested_in_tck
  - rule: spec213
    counts_by_class: { SubscriberBlackboxVerification: 4, SubscriberWhiteboxVerification: 4, IdentityProcessorVerification: 4 }
    weighted_total: 36
    quint: boundary_demand.qnt#signalHandlersDoNotPanic
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs

  # --- Rule 3.x (Pub: 15 x 14 = 210, SubBB: 4 x 7 = 28, SubWB: 1 x 7 = 7, IdProc: 4 x 21 = 84) ---
  - rule: spec301
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#subscriptionOwnedBySubscriber
    rust_test: untested_in_tck
  - rule: spec302
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#syncRequestAllowed
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec303
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#boundedSyncRecursion
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec304
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: graph_interpreter.qnt#nonBlockingRequest
    rust_test: untested_in_tck
  - rule: spec305
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: graph_interpreter.qnt#nonBlockingCancel
    rust_test: untested_in_tck
  - rule: spec306
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#requestAfterCancelIsNoop
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec307
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#cancelIsIdempotent
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec308
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#positiveDemandAccumulates
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec309
    counts_by_class: { PublisherVerification: 3, IdentityProcessorVerification: 3 }
    weighted_total: 57
    quint: boundary_demand.qnt#nonPositiveDemandErrors
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec310
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#syncOnNextAllowed
    rust_test: untested_in_tck
  - rule: spec311
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#syncTerminalAllowed
    rust_test: untested_in_tck
  - rule: spec312
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#cancelledStopsSignals
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec313
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#cancelReleasesSubscriber
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec314
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#cancelMayShutdownUnusedPublisher
    rust_test: untested_in_tck
  - rule: spec315
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#cancelDoesNotThrow
    rust_test: untested_in_tck
  - rule: spec316
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#requestDoesNotThrow
    rust_test: untested_in_tck
  - rule: spec317
    counts_by_class: { PublisherVerification: 3, IdentityProcessorVerification: 3 }
    weighted_total: 57
    quint: boundary_demand.qnt#demandSaturatesAtMax
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs

  # --- Other (harness validation & IdentityProcessor-specific: Pub 4*15=60, SubWB 1*1=1, IdProc 7*4=28) ---
  - rule: other_harness_and_processor
    counts_by_class: { PublisherVerification: 4, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 7 }
    weighted_total: 89
    quint: graph_interpreter.qnt#upstreamErrorPropagatesDownstream
    rust_test: crates/fraktor-stream-testkit/tests/rs_processor_rules_test.rs
```
