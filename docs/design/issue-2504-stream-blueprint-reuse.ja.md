# Issue #2504：stream の設計図を Clone にして何度でも実体化・組み込みできるようにする（段 1 の設計書）

[English](issue-2504-stream-blueprint-reuse.md) | 日本語

状態：未承認。第 4 版（第 3 版と試作の突き合わせ（`check-v3.md`）で残った設計の指摘 4 件を、試作の試験と Quint で確かめて直した版）。オーナー承認を受けるまで、段 2（実装）には入らない。11 節の Q1 はオーナー裁定で案 B に決まった。

- 対象の issue：#2504（親の調べは #2500）
- オーナー裁定：#2500 のコメント（2026-12-12）。案 A だけを採る。案 B（内部表現の Traversal への統一）と案 C（段階の移行）は採らない。
- 書いた時点の main：`71ce8cb85`（stream の crate は第 1 版の `0502caf7c` から変わっていない）
- レビュー：第 1 版へのレビューは独立設計レビュー記録（`2504-design-review/review.md`）、第 2 版への再レビューは同じ場所の `review-2.md`、第 3 版と試作の突き合わせは `check-v3.md`。指摘ごとの扱いは 12 節。
- 試作の報告：同じ場所の `proto.md`（試作の源と差分は `proto-src/`）。この文書で「試作：`<試験名>`」と書くのは、その報告の使い捨ての crate `proto-2504` の試験で、`cargo test` で通ったもの。試作は kernel の段そのものは書き換えておらず、線形の段は今の kernel の段を実体化ごとに作り直す包みで代えた。
- 原典：Apache Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。本番コードの `stream/src/main/scala/org/apache/pekko/stream/` を `P:`、試験の `stream-tests/src/test/scala/org/apache/pekko/stream/` を `T:` と略す。fraktor の `crates/stream/kernel/src/` を `K:`、`crates/stream-testkit/bundle/` を `TK:`、`crates/stream/bundle/src/` を `S:` と略す。未マージのコードは SHA を添える。

第 4 版で変えたこと（`check-v3.md` の設計の指摘 4 件。どれも第 3 版の形で原典と違う観察になることを試作の試験で確かめてから直した）：

1. 段を作る口に、実体化先の環境（supervisor など）を渡す。`ClosedGraph::materialize(&self, env)` と、段を作る口の `cx: &CreateContext`（受け継いだ属性と実体化先の環境）（4.2・4.3・6 節）。
2. 線形の段は、段自身の関連型で入出力の型と値の型を決める（`TypedFlowStage` の `In`・`Out`・`Mat`）。呼び手が型を選んで包む口は無くす。single と shared の KillSwitch は別の段の型にする（4.2・4.3・6 節）。
3. 本体の流れと回復先に同じ源の設計図を渡す口を作る。回復の関数は、本体と同じ源の設計図を返す。`RecoverSource` は中だけの型にする（4.4・5.2・7.1 節）。
4. 形は自分のポートを挙げ、`build_partial` は開いたポートの集合と形のポートの集合の一致を、`connect` はポートの存在を確かめる（4.2 節）。

段 2 の実装で確かめる点は 9.6 節にまとめた。

第 3 版で変えたこと（`proto.md` 7 節の 9 点と、その節）：

1. 値の式（`MatExpr`）を、1 度しか使えない値の持ち手（`Mat<M>`）と、組み込みの順に記録して実体化ごとに全部実行する値の手順に替えた（4.2 節）。
2. 利用者の組み立ては `PartialGraph::create` で 1 回だけ実行し、組み込みは段・配線・値の手順・形を番号を付け替えて写す（4.2 節）。
3. 段を作る口を、受け継いだ属性と `Result` つきの 1 つの署名にまとめ、#2517 と同時に変える（4.3 節）。相方のトレイトと blanket impl はやめた。
4. 段の共有は `StageRef`、線形の段の型つきの面は持ち手の上に置く（4.2 節）。
5. 外への登録は `pre_start`、解除は論理が持つ guard の `Drop`。shared の KillSwitch の値は switch そのもの（6 節）。
6. 観察と状態は実体化の値にする（6 節）。数え直しの台本に `create_logic<T>`・`create_logics` を足した（8.3 節）。
7. 再入は `RecoverSource` のファクトリから同じ設計図を作り直す形で表す（4.4 節）。
8. Quint の仕様を不変条件ごとに分けて 48 秒に収め、書き方の決まりに試作で踏んだ 3 つの落とし穴を入れた（9.1・9.2 節）。
9. 今の kernel の `GraphStage` は属性を受けない。3 の署名の変更で全部の段を一度に移す（4.3 節）。

## 1. 目的と範囲

原典では、同じ設計図を何度でも実体化でき、1 つのグラフの何か所にも組み込める。実体化どうしは、段の状態も実体化の値も共有しない。fraktor の設計図は `FnOnce` と値の消費で 1 回しか使えない。移植済みの 11 件の試験は、設計図を毎回作り直して、この差を隠している。

この設計で直すこと：

- DSL の 4 型（`Source`・`Flow`・`Sink`・`RunnableGraph`）と、グラフの部品（`StageNode`・`PartialGraph`・#2499 の `GraphFragment`）を `Arc` の共有と `Clone` にする。
- ステージの 4 トレイトの、段を作る口を 1 つの署名にまとめる：`create_logic_and_materialized_value(&self, …, cx: &CreateContext<'_>) -> Result<(StageLogic, Self::Mat), StreamError>`。`cx` は受け継いだ属性（#2517）と実体化先の環境を持つ。受け継いだ属性、実体化先の環境、実体化の時点の失敗を同じ変更で通す（4.2・4.3 節）。
- 段の論理と実体化の値と、値の変換・結合を、組み込みの時点ではなく実体化の時点で作る（3 節）。値は 1 度しか使えない持ち手（`Mat<M>`）で扱い、builder が組み込みの順に記録した値の手順を、実体化ごとに順に全部実行する（4.2 節）。
- 差を隠している 11 件の試験を、原典どおり同じ設計図を使い回す形へ戻す（10 件をこの PR で戻す。11 件目は #2516 に切り出した。Q1）。
- 実体化どうしの状態の独立を、Quint と 1:1 MBT と負の対照で固定する。

やらないこと：

- Traversal への統一（案 B）。DSL の閉包と Traversal の二重の構造は残す。`GraphDsl` に足す値の手順（4.2 節）は `GraphDsl` の中で閉じ、DSL の 4 型の内部表現は替えない。
- 原典の観察できる振る舞いを変える案。原典で共有されるもの（利用者の関数とそれが捕まえた状態、外から渡された資源、shared の KillSwitch）は、fraktor でも共有する。
- 後方互換の別名と再エクスポート。古い `FnOnce` の形は 1 本の PR で消す。
- no_std を崩すこと、外部依存の追加、`parking_lot`。製品コードに試験の口を足すこと。

## 2. 原典はどこで何を作るか

| 作るもの | 作る時期 | 原典の `file:line` |
|---|---|---|
| 段の論理（`GraphStageLogic`） | 実体化の時点。materializer が原子の部品ごとに `createLogicAndMaterializedValue` を呼ぶ | `P:impl/PhasedFusingActorMaterializer.scala:532-541`（`MaterializeAtomic`）、`:739-746`（`materializeAtomic`） |
| 段の実体化の値 | 同じ呼び出しで、論理と一緒に作る | `P:stage/GraphStage.scala:56-70`（`GraphStageWithMaterializedValue`）、`:121-126`（`GraphStage` は `NotUsed`） |
| 値の変換（`mapMaterializedValue`）と結合（`Keep`・`combine`） | 実体化の時点。値の積み上げの上で `Transform`・`Compose` を評価する | `P:impl/PhasedFusingActorMaterializer.scala:552-563` |
| 組み込み（`Builder.add`） | 組み立ての時点では、形を写すことと部品を登録することだけ。値は作らない | `P:scaladsl/Graph.scala:1725-1733`（`shape.deepCopy()` と `traversalBuilder.add`）、`:1735-1753`（変換と結合も登録だけ） |
| `b.materializedValue` | 組み立ての時点で `Source.maybe` を登録し、実体化の時点の結合で、そのグラフの値を流す | `P:scaladsl/Graph.scala:1787-1791` |
| `GraphDSL.create(graphs)` の値の列 | 組み立ての時点で結合を登録し、実体化の時点で列を作る | `P:scaladsl/Graph.scala:1689-1699` |
| `fromMaterializer` のファクトリ | 実体化した論理の `preStart`。値の future は論理と一緒に作る | `P:scaladsl/Source.scala:400-401`、`P:impl/SetupStage.scala:97,115-117` |
| `fromIterator` の反復子 | 最初の pull。監督の `Restart` で作り直す | `P:impl/fusing/IteratorSource.scala:44-50,60-66,74-78` |
| `fromInputStream`・`fromOutputStream` の資源 | `preStart`。`Promise[IOResult]` は論理と一緒に作る | `P:impl/io/InputStreamSource.scala:51-52,61-63`、`P:impl/io/OutputStreamGraphStage.scala:41-42,49-51` |
| 圧縮器 | 論理を作るとき | `P:impl/io/compression/CompressionUtils.scala:31-37` |
| `keepAlive` の注入する要素 | 注入のたびに `inject()` を呼ぶ | `P:impl/Timers.scala:238,295` |
| `ByteStringParser` の最初の段 | 論理ごとに `startWith` | `P:impl/io/ByteStringParser.scala:37-43` |
| `recoverWith` の回復先 | 回復を決めたとき。反復子の源はそのときに作る | `P:impl/fusing/Ops.scala:2373-2412` |
| 利用者の関数（`map(f)` の `f` など） | 設計図を作るときに 1 つだけ。全部の実体化に同じ関数を渡す | `P:impl/fusing/Ops.scala:60`（`Map(f)` は `f` を持つ不変の設計図）、`T:scaladsl/GraphMatValueSpec.scala:277-279`（`matGen` を 2 回の実体化で共有する） |
| 受け入れた TCP 接続の流れ | 1 回しか実体化できない。2 回目は `IllegalStateException` | `P:impl/io/TcpStages.scala:526,544-545` |
| 発信の TCP 接続 | 実体化ごとに新しい試み | `P:impl/io/TcpStages.scala:564,579-583` |
| `KillSwitches.single` の switch | 実体化ごとに作る | `P:KillSwitch.scala:53-54,89` |
| `SharedKillSwitch` | 設計図の外で 1 つ作り、全部の実体化が同じ switch を使う | `P:KillSwitch.scala:45,257,290-299` |

試験が約束する観察：

- 同じ設計図を 2 か所に組み込み、2 本の流れで使っても、状態を共有しない。`T:scaladsl/FlowThrottleSpec.scala:73-79`（「If there is accidental shared state then we would not be able to pass through the single element」）。
- 実体化ごとに新しい値を作り、その値は `b.materializedValue` の outlet から流れてくる。`T:scaladsl/GraphMatValueSpec.scala:276-293`。
- 同じ設計図を組み込んでも、値の結合は組み込みごとに働く。`T:scaladsl/GraphMatValueSpec.scala:95-119`。
- ファクトリは 1 回の実体化で 2 回呼ばれることがある（`Restart`）。`T:scaladsl/SourceSpec.scala:595-620`。

## 3. 決めた境界

**組み込みは記録だけ、実体化で全部作る。** 段の論理、段の実体化の値、値の変換と結合、ファクトリの生成物は、どれも実体化の時点で、その実体化のためだけに作る。組み込み（`GraphDsl::add`・`add_mat`・`add_partial`）と合成（`to_mat`・`via`・`Mat` の変換と結合）は、形を写し、作り方と値の手順を記録するだけにする。利用者の組み立て（`GraphDSL.create` の block に当たるもの）は設計図を作るときに 1 回だけ実行する（`PartialGraph::create`）。第 1 版の、値を組み込みの時点で作る `GraphFragment`（#2499 の `8e0fe18dd`）、「値を持つ部品は `PartialGraph` の使い回しに入れない」制約（第 1 版の U9）、第 2 版の `Clone` で root から評価する値の式（`MatExpr`）は捨てる。

設計図が持つのは、作り方（`Arc` の閉包・段の設計図の `Arc`・ファクトリ）、不変の設定、利用者の関数、外から渡された資源だけにする。`Clone` は手で書き、`Arc` と設定を写すだけにする（`#[derive(Clone)]` は型引数に `Clone` を足すので使わない）。

この境界で、口ごとに何を共有し、何を実体化ごとに作るかを次の表に示す。「作る時期」は 2 節の原典の時期に合わせる。

| 口 | 設計図に残すもの（全部の実体化で共有） | 実体化ごとに作るもの | 作る時期 | 原典 |
|---|---|---|---|---|
| `Source::single`・`from_vec`・`from_vec_then_fail`・`failed` | 要素と失敗の値（`Arc` で共有。流すときに写す） | 出口の境目（`ActorOutputBoundary`）と、そこに入れる写し | 実体化（`build` の閉包を呼ぶとき） | `P:scaladsl/Source.scala:413-446,479,602` |
| `Source::from_publisher`・`Sink::from_subscriber` | 渡された publisher・subscriber（同じものを使う） | 包み（`RetainedPublisher`）と購読 | 実体化 | `P:scaladsl/Source.scala:287`、`P:scaladsl/Sink.scala:179` |
| `Source`・`Flow`・`Sink` の `from_materializer` | ファクトリ | ファクトリが返す設計図と、その実体化 | 実体化（今の fraktor は `build` の閉包の中、原典は `preStart`。どちらもその実体化の中なので変えない） | `P:impl/SetupStage.scala:97,115-117` |
| `Sink::as_publisher(false)` | なし | `VirtualPublisher`（`K:kernel/dsl/sink.rs:50`） | 実体化 | `P:scaladsl/Sink.scala:307` |
| `Flow::from_function` | 利用者の関数、値 `mat` | 変換の閉包（共有の関数を呼ぶだけ）、`mat` の写し | 実体化 | `P:scaladsl/Flow.scala:459` |
| `RunnableGraph::new`・`with_attr_runner`・`map_materialized_value`・`run` | 閉包と変換の関数 | 実体化の値と変換の結果 | 実体化 | `P:scaladsl/Flow.scala:784,800` |
| junction（`Balance`・`Broadcast`・`Merge`・`MergePrioritized`・`Partition`・`Concat`・`Interleave`・`Detacher`） | 数と設定、`partitioner` | 論理と `Arc<LockCell<…State>>` | 実体化（`create_logic(&self)`） | `P:scaladsl/Graph.scala:100-111,343-354,469-482,647-695,873-880,1006-1017,1411-1423` |
| `GraphDsl::add`・`add_mat`・`add_partial`、`PartialGraph::create` | 段の設計図の `Arc`（`StageRef`）、配線、値の手順（4.2 節） | 組み込みごとの論理と値、変換と結合の結果（捨てる枝も手順の順に実行する） | 実体化（`ClosedGraph::materialize`）。利用者の組み立ては設計図を作るときに 1 回 | `P:scaladsl/Graph.scala:1689-1699,1725-1753`、`P:impl/PhasedFusingActorMaterializer.scala:532-563` |
| 線形の段の利用者の関数（`MapStage`・`RecoverStage` ほか、5.3 節） | 利用者の関数 | 論理、監督の状態、効く属性 | 実体化 | `P:impl/fusing/Ops.scala:60,279,327` |
| `ThrottleStage` と async_time の組み立て役 9 つ | 速さ・時間・利用者の関数 | 持ち札・保留要素・タイマー | 実体化（`build_stage_logic(&self)`） | `P:impl/Throttle.scala:39,61` |
| `KeepAliveStage` | 注入する要素のファクトリ | 期限と注入の状態 | 論理は実体化、要素は注入のたび | `P:impl/Timers.scala:238,295` |
| `RetryFlow`・`RetryFlowCoordinator` | 内側の組み立て役、`decide_retry`、backoff の設定、ジッタの種 | 調整役の状態、ジッタの列（種から作る） | 実体化 | `P:scaladsl/RetryFlow.scala:51-61`、`P:impl/RetryFlowCoordinator.scala:45,62` |
| `FlowWithContext` | 段を作る関数の列 | 段の列（`take_while` の終わり、`drop` の残り、`drop_repeated_with` の直前の値、`limit_weighted` の残り予算） | 実体化 | `P:scaladsl/FlowWithContext.scala:37` |
| `ExpandStage` | 利用者の関数、`initial` | 今の反復子 | 実体化 | `P:impl/fusing/Ops.scala:1219` |
| `BatchStage` | `seed`・`aggregate`・`cost` | 集めている値 | 実体化 | `P:impl/fusing/Ops.scala:1057` |
| `ByteStringParserStage` | 最初の段のファクトリ | 最初の段と、その後の段 | 論理を作るとき | `P:impl/io/ByteStringParser.scala:37-43` |
| framing の 4 段 | 区切り・長さ・利用者の関数 | 入れ物と解析の状態 | 実体化 | `P:scaladsl/Framing.scala:209-222,376-399` |
| io の 4 段（`InputStreamSourceStage`・`OutputStreamSinkStage`・`FileSourceStage`・`FileSinkStage`） | 資源のファクトリか、開く役と path | `IoResultFuture`（値）、資源 | 値は実体化、資源は `pre_start` | `P:impl/io/InputStreamSource.scala:51-63`、`P:impl/io/OutputStreamGraphStage.scala:41-51` |
| `ForeachSink` | 利用者の関数 | 完了の値（`Future[Done]` に当たる） | 実体化 | `P:scaladsl/Sink.scala:343-344` |
| `OnCompleteSink` | 利用者の関数 | 通知済みの印 | 実体化 | `P:scaladsl/Sink.scala:560-592` |
| `RecoverWithStage`・`RecoverSource` | 回復の関数、回復先の設計図（ファクトリ） | 回数の状態、回復先の反復子 | 論理は実体化、反復子は回復を決めたとき | `P:impl/fusing/Ops.scala:2355,2373-2412` |
| testkit の `GraphSeqSink` | なし（記録の入れ物は値へ移す、4.2 節） | 記録の入れ物（実体化の値） | 実体化 | `P:impl/Sinks.scala:230-242`（`SeqStage`） |
| testkit の `GraphVecSource` | 要素の列 | 送る順番の列 | 実体化 | `P:scaladsl/Source.scala:437` |
| 凍結の前に入る行（TCP・KillSwitch・ActorRef の sink と source・Split・GroupBy・FlattenMerge・PrefixAndTail・SubFlowMerge・mapAsync） | 6 節 | 6 節 | 6 節 | 6 節 |

試作で確かめたこと：同じ設計図を 2 か所に組み込み、2 本の流れで使っても段の状態を共有しない（試作：`reuse_throttle_must_work_if_there_are_two_throttles_in_different_streams`）。同じ閉じたグラフを 2 回実体化すると、組み込みごと・実体化ごとに別の値になる（試作：`reuse_work_with_5_way_balance`、`v3_nested_partial_embedded_twice_has_its_own_values`）。観察の値を設計図に置くと 2 回の実体化が 1 つを数える（試作：`v2_observer_in_blueprint_is_shared_by_runs`）。

ライブラリが実体化のために作るものは、上の表の「実体化ごとに作るもの」で、これは実体化どうしで共有しない。利用者の関数が捕まえた値、外から渡された資源、同じ materializer の停止、shared の KillSwitch は、原典でも実体化をまたいで効くので、fraktor でも共有する（`K:kernel/materializer/stream_materializer.rs:129-135`、`P:KillSwitch.scala:257-290`）。

## 4. 型の形

### 4.1 DSL の 4 型

内部の閉包の型を次のように替える。今の閉包に `Send` の制約が無いので、`Send`・`Sync` は足さない。

| 型（main の `file:line`） | 今 | 後 |
|---|---|---|
| `Source<Out>`（`K:kernel/dsl/source.rs:31,57`） | `Box<dyn FnOnce(&StreamMaterializer, &Attributes) -> Arc<dyn Publisher<Out>>>` | `Arc<dyn Fn(&StreamMaterializer, &Attributes) -> Arc<dyn Publisher<Out>>>` |
| `Flow<In, Out, Mat>`（`K:kernel/dsl/flow.rs:25-26,29`） | `Box<dyn FnOnce(…) -> Result<(Box<dyn FnMut(In) -> Out + Send>, Mat), StreamError>>` | 外側を `Arc<dyn Fn(…)>` にする。内側の変換の閉包は 1 回の実体化のものなので `FnMut` のまま |
| `Sink<In, Mat>`（`K:kernel/dsl/sink.rs:30,33`） | `Box<dyn FnOnce(Arc<dyn Publisher<In>>, &StreamMaterializer, &Attributes) -> Mat>` | `Arc<dyn Fn(…) -> Mat>` |
| `RunnableGraph<Mat>`（`K:kernel/dsl/runnable_graph.rs:23,26`） | `Box<dyn FnOnce(&StreamMaterializer, &Attributes) -> Mat>` | `Arc<dyn Fn(…) -> Mat>` |

- 実体化の口は `&self` で受ける：`RunnableGraph::run(&self, …)`、`Source::run_with(&self, sink: &Sink<Out, Mat>, …)`、`Flow::materialize_with_attrs(&self, …)`（公開）、`Sink::materialize_with_attrs(&self, …)`（crate 内）。
- 合成の口（`to_mat`・`with_attributes`・`add_attributes`・`named`・`async_boundary`・`map_materialized_value`）は `self` のまま。使い回すときは `.clone()` してから合成する。原典の合成も新しい設計図を返すだけ（`P:scaladsl/Flow.scala:169`）。

### 4.2 グラフの部品と、実体化の時点の値

使い捨ての試作（`proto.md`）で、次の形が型として成り立ち、今の kernel の `GraphInterpreter` で動くことを確かめた。第 2 版の値の式（`MatExpr`）は 2 点で捨てた。写した式で同じ値を 2 度取り出せた（試作：`v2_cloned_expr_takes_one_slot_twice`）。root から評価するので、捨てた枝の変換が走らなかった（試作：`v2_discarded_transform_never_runs`）。

```rust
// 1 度しか使えない値の持ち手。Clone を持たず、作った builder の id を持つ。
pub struct Mat<M> { owner: BuilderId, slot: usize, _m: PhantomData<fn() -> M> }

// 段の設計図の持ち手。Clone でない段も、1 度包めば何か所にも組み込める。
pub struct StageRef<G: ?Sized>(Arc<G>); // Clone は Arc の写し
impl<G: GraphStage> From<G> for StageRef<G> { /* Arc に包む */ }

// 組み込みの順に記録する値の手順。実体化ごとに先頭から順に全部実行する。
enum MatOp { Create { node, slot }, Map { from, to, f }, Combine { left, right, to, f }, Discard { slot }, Unit { slot } }

impl GraphDsl {
  pub fn add<G: GraphStage>(&mut self, stage: impl Into<StageRef<G>>) -> G::Shape; // 作る・捨てるの手順を記録
  pub fn add_mat<G: GraphStage>(&mut self, stage: impl Into<StageRef<G>>) -> (G::Shape, Mat<G::Mat>);
  pub fn map<M, N>(&mut self, mat: Mat<M>, f: impl Fn(M) -> N + Send + Sync + 'static) -> Result<Mat<N>, GraphWiringError>;
  pub fn combine<A, B, R>(&mut self, a: Mat<A>, b: Mat<B>, f: impl Fn(A, B) -> R + Send + Sync + 'static) -> Result<Mat<R>, GraphWiringError>;
  pub fn discard<M>(&mut self, mat: Mat<M>) -> Result<(), GraphWiringError>;
  pub fn not_used(&mut self) -> Mat<NotUsed>;
  pub fn add_partial<S: Shape, M>(&mut self, graph: &PartialGraph<S, M>) -> (S, Mat<M>);
  pub fn add_partial_with_attributes<S: Shape, M>(&mut self, graph: &PartialGraph<S, M>, attributes: &Attributes) -> (S, Mat<M>);
  pub fn build_partial<S: Shape, M>(self, shape: S, root: Mat<M>) -> Result<PartialGraph<S, M>, GraphWiringError>;
  pub fn build<M>(self, root: Mat<M>) -> Result<ClosedGraph<M>, GraphWiringError>;
}

impl<S: Shape, M> PartialGraph<S, M> { // Clone
  /// `GraphDSL.create`：利用者の組み立てを今 1 回だけ実行し、不変の設計図にする。
  pub fn create(block: impl FnOnce(&mut GraphDsl) -> Result<(S, Mat<M>), GraphWiringError>) -> Result<Self, GraphWiringError>;
}

impl<M> ClosedGraph<M> { // Clone
  /// 値の手順を順に実行し、組み込みごとに論理と値を新しく作る。段には実体化先の環境を渡す。
  /// 段が失敗したら、それまでに作った論理と値を捨てて Err を返す。
  pub fn materialize(&self, env: &MaterializationEnv) -> Result<(GraphInterpreter, M), StreamError>;
}

/// 1 回の実体化の環境。設計図には置かない。
pub struct MaterializationEnv { supervisor: StreamSupervisor, timers: StageTimerRegistry, async_inputs: AsyncInputBinding }
/// 段を作るときに見られるもの：受け継いだ属性と、実体化先の環境。
pub struct CreateContext<'a> { pub inherited: &'a Attributes, pub env: &'a MaterializationEnv }

/// 形：組み込みのたびに段の番号を付け替え、自分が公開するポートを挙げる。
pub trait Shape: Sized {
  fn reindex(&self, offset: usize) -> Self;
  fn inlet_ports(&self) -> Vec<(usize, usize)>;
  fn outlet_ports(&self) -> Vec<(usize, usize)>;
}

/// 線形の段：入出力の型と値の型は段自身が決める。
pub trait TypedFlowStage: Send + Sync + 'static {
  type In; type Out; type Mat: Send + 'static;
  fn create_logic_and_materialized_value(&self, in_conn: usize, out_conn: usize, cx: &CreateContext<'_>)
    -> Result<(StageLogic, Self::Mat), StreamError>;
}
/// 線形の段をグラフに組み込む面。形は FlowShape<S::In, S::Out>、値は S::Mat。
pub struct TypedFlow<S: TypedFlowStage>(StageRef<S>);
```

island の経路を一本化した時点（#2789）から、`GraphDsl` はこれらの操作を 1 つの `Traversal` の手順として記録し、materializer の 2 つの入口は同じ `Traversal` を実行する。`MatOp` の一覧は別には持たない。

- **値は 1 度だけ使う。** `Mat<M>` は `Clone` を持たないので、同じ値を 2 度使う式は型で書けない（試作：`compile_fail` の doctest と、`clone` しない正の対の doctest）。別の builder の値は、`map`・`combine`・`build` が `GraphWiringError` で断る（試作：`v3_value_from_another_builder_is_rejected`）。
- **値の手順は組み込みの順に、実体化ごとに全部実行する。** 原典の traversal の順（`P:impl/PhasedFusingActorMaterializer.scala:532-563`：作る・変換・結合・捨てるを順に）と同じにする。捨てる枝の変換も実行し、後に組み込んだ段のファクトリは前の変換の結果を見る（試作：`v3_discarded_transform_runs_before_later_stages_are_created`）。組み立てた時点では何も実行しない。実体化の終わりに残った値は捨てる。
- **`add` は値を捨てても作る。** 原典の `Builder.add`（`P:scaladsl/Graph.scala:1725-1733`）と同じく、`add` した段の値も実体化の時点で作り、作るときの副作用は起きる。`add` は「作る」と「捨てる」の 2 つの手順を記録する。
- **利用者の組み立ては 1 回。** `PartialGraph::create(block)` は block を今 1 回だけ実行する（原典の `GraphDSL.create`）。組み込みのたびに block を呼ぶ第 2 版の `GraphFragment` の形は捨てる（試作：`v2_fragment_runs_the_user_block_on_every_embedding` と `v3_partial_graph_runs_the_user_block_once`）。
- **組み込みは番号を付け替えて写す。** `add_partial` は段・配線・値の手順・形を写し、段の番号と値のスロットを付け替える。形の型 `S` には `Shape`（第 3 版の `Reindex` にポートの列挙を足したもの）を求める。付け替えない形を使うと、2 回目の組み込みが前の段を指す（試作：`v3_partial_graph_ports_are_renumbered_on_each_embedding`）。入れ子の `PartialGraph` を 2 回組み込み 2 回実体化しても、値は全部別になる（試作：`v3_nested_partial_embedded_twice_has_its_own_values`）。
- **属性は組み込みで受け継ぐ。** `add_partial_with_attributes` で付けた属性は、中の段の `create_logic_and_materialized_value` に `inherited` として届く（試作：`v3_partial_graph_attributes_reach_the_stage`。#2517 の署名の確かめ。属性の解決の中身は #2517 で扱う）。
- **配線は作るときに確かめる。** `connect` は、builder に無い段やポートを `GraphWiringError` で断る（第 3 版の試作は数だけを比べたので、無いポートをつなぐと `build` が通り、`materialize` の添字で panic した）。`build_partial` は、builder の開いたポートの集合と、形が公開するポートの集合が一致することを確かめる（原典の `GraphDSL.Builder.result`、`P:scaladsl/Graph.scala:1795-1818`。main の `build_partial`、`K:kernel/graph_ops/graph_dsl.rs:175-199` も公開していないポートをここで検査する）。`build` は開いたポートが無いことを集合で確かめる（試作：`partial_graph_rejects_a_shape_that_leaves_an_open_port_out`、`connect_rejects_a_port_that_does_not_exist`。どちらも第 3 版の試作では落ち、第 4 版の形で通った）。
- **実体化先の環境は実体化のときに渡す。** 段を作る口は `cx.env` から実体化先の supervisor（と、タイマーの登録器、非同期の入力のつなぎ先）を受ける。`Source.actorRef` のように、実体化のときに actor を登録してその `ActorRef` を値として返す段（9B-1 の `ActorRefSource`・`ActorRefBackpressureSource`、原典 `P:impl/ActorRefSource.scala:47-71`・`P:impl/ActorRefBackpressureSource.scala:44-52`）は、ここで登録する。設計図に supervisor を持たせると、別の実体化先で使っても元の supervisor に登録する（試作：`v3_supervisor_fixed_in_the_blueprint_registers_in_the_wrong_place`）。同じ設計図を 2 つの環境で実体化すると、それぞれの supervisor に 1 件ずつ登録し（試作：`v4_source_registers_in_the_supervisor_of_each_materialization`）、登録の失敗は実体化そのものの失敗になる（試作：`v4_registration_failure_fails_the_materialization_itself`）。
- **失敗はその場で返す。** 段を作る口が `Err` を返したら、`materialize` もその場で `Err` を返す。それまでに作った論理と値は `materialize` の中で捨て、interpreter も値も呼び出し元に渡らない（試作：`v3_failed_materialization_releases_what_it_made`）。
- `StageNode`（`K:kernel/graph_ops/stage_node.rs:26`）は作り方と受け継いだ属性を持ち、`Clone` になる。実体化先の環境は持たない。作り方の型は `Arc<dyn Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, Box<dyn Any + Send>), StreamError> + Send + Sync>`。`ClosedGraph::materialize(&self, env)` が、組み込みごとに `CreateContext { inherited: そのノードの属性, env }` を作って作り方に渡す（試作の `NodeFactory` と `materialize_in` が同じ形）。`Box<dyn Any>` は `GraphDsl` の中に閉じ、公開の型は `Mat<M>` で型を保つ。Traversal の `MatValue` には寄せない（案 B を避ける）。
- `add` は今の値渡し（`b.add(Merge::new(2))`）をそのまま受けるので、試験の約 140 か所の呼び出しは変わらない。`Clone` でない段を 2 か所に組み込むときは `let s = StageRef::from(stage); b.add(s.clone()); b.add(s);` と書く（試作：`reuse_work_with_5_way_balance` は 1 つの sink の持ち手を 5 回組み込む）。`impl Into<Arc<G>>` で受ける形は、`Arc<G>` を渡したときに推論が決まらず通らなかった。
- 今の `GraphDsl::build(self) -> GraphInterpreter` と `build_parts` の呼び出し（試験と testkit）は `build(root)?.materialize(&env)?` に移す。部品を `GraphInterpreterSpecKit::new` に渡していた testkit は、interpreter を受ける入口を足す。起動前に `StageLogic` の取り消しの方針を書き換えていた試験（`TK:tests/flow_or_else_spec.rs:69-84`）は、実体化の前の属性で表す。製品の interpreter に試験用の setter は足さない。古い形は残さない。
- `GraphDsl` は原典の `Builder` と同じ 1 回きりの組み立て役なので、`self` を消費する `build`・`build_partial` はそのまま。
- `GraphDsl::materialized_value()`（`P:scaladsl/Graph.scala:1787-1791`）は、値の手順に「その段へ値を渡す」結合を足す形で載る。#2516 で足す（Q1）。

**型つきの面。** 線形の段の入出力の型と値の型は、段自身の関連型（`TypedFlowStage` の `In`・`Out`・`Mat`）で決める。グラフに組み込む面 `TypedFlow<S>` は、形 `FlowShape<S::In, S::Out>` と値 `S::Mat` を段から受け取る。第 3 版の試作の、型を消した段に呼び手が型を選んで付ける面（`TypedFlow<I, O>`）では、`i32 -> String` の段を `i32 -> i32` として組み込めてしまい、`i32` の sink に何も届かなかった（試作：`v3_untyped_wrapper_accepts_a_stage_of_another_type`）。第 4 版の面では、型の違う組み込みはコンパイルで落ち、合う組み込みは通る（試作：型の違う組の `compile_fail` の doctest と、合う組の正の対の doctest）。1 つの持ち手を 1 つのグラフに 2 回組み込み、同じ持ち手を線形の流れでも使える（試作：`v3_one_typed_handle_embedded_twice_and_used_linearly`。第 4 版の面で書き直して通った）。型を消した `dyn FlowStage` は、型つきの段からライブラリが作る（試作の `linear(&StageRef<S>)`）だけにし、呼び手が型を選んで付ける口は置かない。main の `GraphFlow::from_flow_stage` は `TypedFlowStage<In = I, Out = O>` を求めて同じ取り違えを doctest で退けており、その形をこの面の上に移す（`K:kernel/graph_ops/graph_flow.rs:35-64,88-99`、`K:kernel/operators/typed_flow_stage.rs:21-33`）。

**値を持つ線形の段。** `KillSwitches.single` と `sharedKillSwitch.flow` は別の段の型にし、値の型をそれぞれ `UniqueKillSwitch`・`SharedKillSwitch` にする（今の候補の 8B は 1 つの `KillSwitchFlow<T>` を両方に使う、`25cee69c6 K:kernel/flow_control/kill_switches.rs:29-41`、`shared_kill_switch.rs:44-49`）。single は組み込みごとに新しい switch を値に返し、片方を止めてももう片方の流れは止まらない（試作：`v4_single_switch_value_is_new_for_each_embedding`）。shared は持ち主の switch を全部の組み込みの値に返し、1 回の停止で全部が止まる（試作：`v4_shared_switch_value_is_the_owner_for_each_embedding`）。段の列を型消去で持つ口（`dyn FlowStage<Mat = NotUsed>`）には値を持つ段を入れず、値を持つ段は `add_mat` か、値を返す線形の道具で受ける。

**#2499 の `GraphFragment`・`GraphFlow`・`BidiFlow`。** 中の閉包で組み立てる形をやめ、`PartialGraph` の上に作る。`map_materialized_value` と `combine` は値の手順の `Map`・`Combine` に替え、組み込みの時点では呼ばない（`8e0fe18dd K:kernel/graph_ops/graph_fragment.rs:30-65,103-126`、`bidi_flow.rs:30-61` を直す）。

**testkit の `GraphSeqSink`。** 記録の入れ物を設計図から外し、実体化の値として実体化ごとに作る（原典の `Sink.seq` の `SeqStage`、`P:impl/Sinks.scala:230-242`）。`Clone` で入れ物を共有する今の形（`TK:src/testkit/graph_seq_sink.rs:31-34,58-61`）は消す。試作の `SeqSink` が同じ形。

### 4.3 ステージの 4 トレイト

| トレイト（main の `file:line`） | 今 | 後 |
|---|---|---|
| `GraphStage`（`K:kernel/graph_ops/graph_stage.rs:24,38`） | `create_logic(self, in_connections, out_connections) -> StageLogic where Self: Sized`。属性を受けない（#2517） | `create_logic_and_materialized_value(&self, in_connections, out_connections, cx: &CreateContext<'_>) -> Result<(StageLogic, Self::Mat), StreamError>`。`type Mat: Send + 'static`。`Send + Sync + 'static` |
| `FlowStage`（`K:kernel/operators/flow_stage.rs:26,28`） | `create_logic(self: Box<Self>, in_conn, out_conn, inherited) -> StageLogic` | `create_logic_and_materialized_value(&self, in_conn, out_conn, cx) -> Result<(StageLogic, Self::Mat), StreamError>`。`type Mat`。`Send + Sync`。入出力の型は持たない（異なる段を `dyn FlowStage<Mat = NotUsed>` の列に入れるため）。入出力の型と値の型を持つのは型つきの段のトレイト `TypedFlowStage`（`type In`・`type Out`・`type Mat`、#2499 の同名のトレイトに寄せる）で、型消去した `FlowStage` はライブラリが型つきの段から作る（4.2 節の「型つきの面」、試作の `linear(&StageRef<S>)`） |
| `SinkStage`（`K:kernel/operators/sink_stage.rs:24,26`） | `create_logic(self: Box<Self>, in_conn, inherited)` | `create_logic_and_materialized_value(&self, in_conn, cx) -> Result<(StageLogic, Self::Mat), StreamError>`。`type Mat`。`Send + Sync` |
| `SourceStage`（`K:kernel/operators/source_stage.rs:24,26`） | `create_logic(self: Box<Self>, out_conn, inherited)` | `create_logic_and_materialized_value(&self, out_conn, cx) -> Result<(StageLogic, Self::Mat), StreamError>`。`type Mat`。`Send + Sync` |

**段を作る口は 1 つの署名にまとめる。** 第 2 版の「今のトレイトと、値を返す相方のトレイトと blanket impl」の 2 本立てはやめる。各トレイトの段を作る口を、原典の `createLogicAndMaterializedValue(inheritedAttributes)`（`P:stage/GraphStage.scala:56-70`）と同じ 1 つにする。

- `&self`：同じ設計図から何度でも論理を作る。
- `cx: &CreateContext`：受け継いだ属性（`cx.inherited`）と実体化先の環境（`cx.env`）。環境は 4.2 節。今の `GraphStage` は属性を受けず、`PartialGraph` に付けた属性が中の段に届かない（#2517）。#2504 と #2517 は同じ署名を触るので、全部の段を 1 回の書き換えで移す（試作：`v3_partial_graph_attributes_reach_the_stage`）。属性の解決の中身は #2517 で扱う。
- `Result`：原典で `createLogicAndMaterializedValue` が投げる失敗（TCP の受信の 2 回目、`P:impl/io/TcpStages.scala:544-545`）を、実体化そのものの失敗として返す（試作：`v3_incoming_connection_second_materialization_fails_at_once`）。失敗の論理を返す第 2 版の形では、2 回目の実体化が成功に見えた（試作：`v2_incoming_connection_second_materialization_reports_success`）。
- `type Mat`：値を持たない段は `type Mat = NotUsed;` と書く（関連型の既定値は stable に無い）。値を持つ段は自分の型を書く。段の列を型消去で持つ口は `dyn FlowStage<Mat = NotUsed>` にする。試作の段のトレイト（`ReusableGraphStage`）はこの形で、kernel の今の段も、値を持つ試作の段（`SeqSink`・`SharedSwitchFlow`・`ObservedPerRun`）も同じトレイトで扱えた。blanket impl は使わないので、第 2 版の U5（impl の重なり）は無くなる。

`Box<dyn FlowStage>` を受けていた口（`TK:src/testkit/linear_stream_probe.rs:135-206`、`S:dsl/framing.rs:32-74`・`json_framing.rs:28`）は `Arc<dyn FlowStage>` を受けて返す。段を 1 本の流れで実体化する道具（`LinearStreamProbe::from_source_stage`・`manual_to_sink` ほか）は、値を持つ段を受けて値を返す。共有の段を今の `Box<dyn FlowStage>` の口へ渡す形は、試作では包み（`SharedFlowStage`）で確かめた（試作：`reuse_support_resume` ほか、`reuse_*` の線形の試験）。

**main で値を設計図の中で作っている 5 段。** `io_result()`・`on_done` を消して、`create_logic_and_materialized_value` の中で作り、`Mat` として返す。資源を開くのは今どおり `pre_start`。open・close・失敗・取り消しは、その実体化の資源と値だけを更新する。

| 段（main の `file:line`） | 設計図の中の値 | 原典 |
|---|---|---|
| `InputStreamSourceStage`（`K:kernel/io/input_stream_source_stage.rs:39,57,64`） | `io_result: IoResultFuture` | `P:impl/io/InputStreamSource.scala:51-52` |
| `OutputStreamSinkStage`（`K:kernel/io/output_stream_sink_stage.rs:39,53,60`） | 同上 | `P:impl/io/OutputStreamGraphStage.scala:41-42` |
| `FileSourceStage`（`K:kernel/io/file_source_stage.rs:44,66,80`） | 同上 | `P:scaladsl/FileIO.scala:47,66` |
| `FileSinkStage`（`K:kernel/io/file_sink_stage.rs:40,58,73`） | 同上 | `P:scaladsl/FileIO.scala:88,113` |
| `ForeachSink`（`K:kernel/operators/foreach_sink.rs:27,36`） | `callback: CompletionCallback`（1 回きりの `on_done`） | `P:scaladsl/Sink.scala:343-344`（`Future[Done]`） |

`OnCompleteSink` は原典でも値が `NotUsed` で、`callback` は利用者の関数（`P:scaladsl/Sink.scala:560-592`）。関数を `Fn` で共有し、通知済みの印を論理に持たせる。今の `CompletionCallback` の `Option::take`（`K:kernel/operators/completion_callback.rs:26-53`）の性質（1 回の実体化で 1 回だけ通知、正常・異常の終わりの後の `post_stop` で 2 度通知しない）は論理の中の印で保つ。原典は利用者の関数が戻ってから印を付けるので、関数が panic したときの扱いは通常の終わりと分けて試験する。

**状態を値で持つ 3 段。**

| 段（main の `file:line`） | 設計図の中の状態 | 直し |
|---|---|---|
| `ByteStringParserStage`（`K:kernel/io/byte_string_parser_stage.rs:39,48,196`） | `initial: Box<dyn ParseStep<T>>`（`ParseStep::parse(&mut self, …)`、`K:kernel/io/parse_step.rs:30`） | 最初の段のファクトリ `impl Fn() -> P + Send + Sync` を持ち、論理を作るときに呼ぶ。#2490 の `from_factory` も同じ形 |
| `ExpandStage`（`K:kernel/operators/expand_stage.rs:47-51`） | `expander: Box<dyn Expander<In, Out>>`（今の反復子、`K:kernel/operators/expander.rs:22-33`） | 利用者の関数を `Arc<dyn Fn>` で持ち、論理を作るときに `IteratorExpander`・`ExtrapolationExpander` を作る |
| `FlowWithContext`（`K:async_time/flow_with_context.rs:30,36-38,307`） | `node: Box<dyn ContextNode<…>>` | 段を作る関数の列（`Arc<dyn Fn() -> Node + Send + Sync>`）を持ち、`build_stage_logic(&self)` の中で段を作る |

**async_time の組み立て役。** `build_stage_logic(self, …)` 9 つと `RetryFlow::build_segment(self, …)`（`K:async_time/` の `keep_alive_stage.rs:140`・`retry_flow_coordinator.rs:256`・`flow_with_context.rs:631`・`initial_timeout_stage.rs:76`・`throttle_stage.rs:193`・`initial_delay_stage.rs:80`・`backpressure_timeout_stage.rs:99`・`idle_timeout_stage.rs:93`・`completion_timeout_stage.rs:69`、`retry_flow.rs:67`）を `&self` にし、型に `Clone` を付ける。状態はどれも組み立ての中で作っている（`retry_flow_coordinator.rs:267` は `JitterDraw::new(self.jitter_seed)`）。

### 4.4 スレッドの制約

| 置き場所 | 制約 | 理由 |
|---|---|---|
| DSL の 4 型の閉包 | 足さない（`Fn` のみ） | 今の閉包に `Send` が無い。設計図を別のスレッドへ送る口も無い |
| 段の論理の中で呼ぶ利用者の関数（4.3 節の段、5.3 節の表） | `Fn + Send + Sync` | 段の設計図（`Send + Sync` のトレイト）が `Arc` で持つため。原典の共有を保つ |
| 実体化ごとに作る生成物（反復子・解析の段・I/O の資源・圧縮器） | 生成物には足さない。ファクトリだけ `Fn + Send + Sync` | 生成物は 1 つの論理の中だけで使う |
| `RetryFlow::with_backoff` の `inner` | `Fn`（`Send`・`Sync` は足さない）。試作：`retry_flow_with_backoff_and_context_should_send_elements_through` ほか、1 つの `FAIL_EVEN` を 4 本で使う | 今も `Send` が無く（`K:async_time/retry_flow.rs:25`）、`build_segment` の中でその場で呼ぶ。DSL の `Flow` を捕まえられるように、DSL と同じ制約にする |
| 値の手順の変換・結合の関数（`GraphDsl::map`・`combine`） | `Fn + Send + Sync` | `ClosedGraph` を `Clone` にし、段の設計図と同じ `Arc` に載せるため。利用者の手元の値を捕まえる変換（#2499 の `GraphFragment::map_materialized_value` の `FnOnce`）は書けなくなる。仕様上の制限として doc に書き、手元の値は `Arc` か atomic で渡す |

増える制約で書けなくなる呼び方と、同じ観察を保つ書き方：

- 利用者の関数は `Arc<dyn Fn + Send + Sync>` で全部の実体化に共有する。共有した関数は 2 本の流れで続けて数える（試作：`v3_shared_user_function_counts_across_runs` は `1, 2` と `3, 4`）。実体化ごとに写す `FnMut + Clone` の形は数え直す（試作：`mutant_copied_user_function_restarts_the_count` は `1, 2` と `1, 2`）ので採らない。
- 再入：`Send + Sync` の利用者の関数は DSL の `RunnableGraph`（`Send` を持たない）を捕まえられない（試作：`compile_fail` の doctest と、捕まえない正の対）。原典の `oneThenBoom` の再入は、回復の関数が本体と同じ源の設計図を返し、回復の段がそれを切り替えのたびに実体化し直す形で表す（5.2 節。試作：`v4_one_blueprint_is_the_stream_and_its_recovery`）。DSL の閉包に `Send + Sync` を足すかは、この PR では決めない（11.2 節の U12）。
- `Cell<u32>` や捕まえた `let mut` を更新する `FnMut` は `Fn + Sync` を満たさない。原典の `var attempts`（`T:scaladsl/SourceSpec.scala:595-620`）や `matGen`（`T:scaladsl/GraphMatValueSpec.scala:278`）は、`AtomicUsize` などを共有して書く。原典はこの変数を全部の実体化で共有するので、観察は同じになる。
- 値で持つ要素（`RecoverSource::single`・`from_vec`、`ExpandStage` の `initial`、`GraphVecSource` の列、4D の `IntersperseStage` の区切り）は、`Send + Sync` の段の設計図が `Arc` で持ち、流すときに写すので、`T: Clone + Send + Sync` になる。DSL の `Source` の閉包は `Sync` を要らないので、DSL の `Source::single`・`from_vec` は `Out: Clone` だけを足す。
- 製品コードの共有の状態は今の `LockCell` と atomic で持つ。利用者の関数、型引数の `clone`、外の資源の `Drop` は、ロックの外で呼ぶ（`K:kernel/sync/lock_cell.rs:25-37,53-67`、`tools/syn-check` の `lock-callback`）。`spin::Mutex` は試験の中の状態だけに使う。

### 4.5 段を作る口の移行で変わる実装の数

main（`71ce8cb85`）での数：

| 種類 | 本番（`src/`、`_test.rs` を除く） | 試験 |
|---|---|---|
| `GraphStage` の実装 | 13（kernel 8、testkit 5） | 12 |
| `FlowStage` の実装 | 16 | 2 |
| `SinkStage` の実装 | 4 | 0 |
| `SourceStage` の実装 | 2 | 0 |
| `build_stage_logic(self)`・`build_segment(self)` | 10 | 0 |
| 計 | 45 | 14 |

凍結の前に入る見込みの行の分は 6 節。突き合わせの時点の main（`8ecb404283`、#2499 と #2490 を含む）では、本番の 4 トレイトの実装は `GraphStage` 17、`FlowStage` 18、`SinkStage` 4、`SourceStage` 2 の計 41（上の表の 35 から 6 増えた）。凍結の始めに 8.3 節の台本で数え直す。

## 5. 突き合わせの表

### 5.1 `FnOnce` を受ける公開の口（main の全件）

main の `crates/stream/*/src` の `FnOnce`（`git grep` で 58 行。型の別名と crate の中の呼び出しを含む）のうち、公開の口を全部分けた。設計図の口は 15、実体化の中の口は 18。#2500 の報告の「16」は内訳が書かれておらず、どの口を数えたかは分からない。この表の 15 は「設計図を作る公開の口で、閉包を設計図に保存するもの」を数えた。

**設計図の口（直す。15）**

| # | fraktor の口（`file:line`） | 原典の口（`file:line`） | 原典の引数の種類 | 後の形と呼ぶ時期 |
|---|---|---|---|---|
| 1 | `Source::from_materializer(factory)`（`K:kernel/dsl/source.rs:162-163`） | `Source.fromMaterializer(factory)`（`P:scaladsl/Source.scala:400-401`） | ファクトリ | `impl Fn(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + 'static`。実体化ごとに 1 回。原典の値は `Future[M]` で、fraktor の値と失敗の型は今の形のまま（`T:scaladsl/FromMaterializationSpec.scala:46-53,146-153,246-251` の観察は今と同じ） |
| 2 | `Flow::from_materializer(factory)`（`K:kernel/dsl/flow.rs:46-47`） | `Flow.fromMaterializer(factory)`（`P:scaladsl/Flow.scala:529`） | ファクトリ | 同上 |
| 3 | `Sink::from_materializer(attach)`（`K:kernel/dsl/sink.rs:75`） | 同名は無い。近いのは `Sink.fromGraph(g)`（`P:scaladsl/Sink.scala:151`）。使う所は `TK:src/testkit/test_sink.rs:27-35` | 設計図（段） | `impl Fn(Arc<dyn Publisher<In>>, &StreamMaterializer) -> Mat + 'static`。実体化ごとに 1 回 |
| 4 | `Sink::from_materializer_with_attrs(factory)`（`K:kernel/dsl/sink.rs:85-86`） | `Sink.fromMaterializer(factory)`（`P:scaladsl/Sink.scala:167`） | ファクトリ | 1 と同じ |
| 5 | `RunnableGraph::new(runner)`（`K:kernel/dsl/runnable_graph.rs:34`） | `RunnableGraph.fromGraph(g)`（`P:scaladsl/Flow.scala:784`） | 設計図 | `impl Fn(&StreamMaterializer) -> Mat + 'static`。実体化ごとに 1 回 |
| 6 | `RunnableGraph::with_attr_runner(attributes, runner)`（同 `:40-42`） | 同上 | 設計図 | `impl Fn(&StreamMaterializer, &Attributes) -> Mat + 'static` |
| 7 | `RunnableGraph::map_materialized_value(self, f)`（同 `:82`） | `RunnableGraph.mapMaterializedValue(f)`（`P:scaladsl/Flow.scala:800`） | 関数 | `impl Fn(Mat) -> Mat2 + 'static`。実体化ごとに 1 回 |
| 8 | `ForeachSink::new(f, on_done)` の `on_done`（`K:kernel/operators/foreach_sink.rs:34-36`） | `Sink.foreach(f)` の `Future[Done]`（`P:scaladsl/Sink.scala:343-344`） | 実体化の値 | `on_done` を消し、完了の値を `Mat` として実体化ごとに返す |
| 9 | `OnCompleteSink::new(callback)`（`K:kernel/operators/on_complete_sink.rs:44`） | `Sink.onComplete(callback)`（`P:scaladsl/Sink.scala:560`） | 関数 | `impl Fn(Result<(), StreamError>) + Send + Sync + 'static`。実体化ごとに終わりで 1 回 |
| 10 | `InputStreamSourceStage::new(factory, chunk_size)`（`K:kernel/io/input_stream_source_stage.rs:49-50`） | `StreamConverters.fromInputStream(in, chunkSize)`（`P:scaladsl/StreamConverters.scala:56`） | ファクトリ | `impl Fn() -> Result<Box<dyn BlockingByteSourcePort>, StreamError> + Send + Sync + 'static`。`pre_start` で呼ぶ（起動せずに捨てた論理では 0 回） |
| 11 | `OutputStreamSinkStage::new(factory, auto_flush)`（`K:kernel/io/output_stream_sink_stage.rs:46-47`） | `StreamConverters.fromOutputStream(out, autoFlush)`（`P:scaladsl/StreamConverters.scala:89`） | ファクトリ | 同上（`BlockingByteSinkPort`） |
| 12 | `RetryFlow::with_backoff(…, inner, decide_retry)` の `inner`（`K:async_time/retry_flow.rs:41-46`） | `RetryFlow.withBackoff(…, flow)(decideRetry)`（`P:scaladsl/RetryFlow.scala:51-61`） | 設計図（`Flow`） | `impl Fn(usize, usize, usize, &StageTimerRegistry) -> StageLogic + 'static`（4.4 節）。実体化ごとに 1 回。原典は `flow` の値を保つ（`Keep.right`）が、fraktor の `inner` は値を持たない。値を保つ形は `GraphFlow` の上で `RetryFlow` を組み直すときに足す |
| 13 | `StreamConverters::from_input_stream(factory)`（`S:dsl/stream_converters.rs:36-37`） | `StreamConverters.fromInputStream(in)`（`P:scaladsl/StreamConverters.scala:56`） | ファクトリ | `impl Fn() -> io::Result<R> + Send + Sync + 'static`。10 と同じ時期 |
| 14 | `StreamConverters::from_input_stream_with(factory, chunk_size)`（同 `:44-45`） | 同上 | ファクトリ | 同上 |
| 15 | `StreamConverters::from_output_stream(factory, auto_flush)`（同 `:60-61`） | `StreamConverters.fromOutputStream(out, autoFlush)`（`P:scaladsl/StreamConverters.scala:89`） | ファクトリ | `impl Fn() -> io::Result<W> + Send + Sync + 'static`。11 と同じ時期 |

ファクトリの口は原典どおりファクトリのまま `Fn` にし、ファクトリにも生成物にも `Clone` を足さない。

**実体化の中の口（`FnOnce` のまま。18）**

| fraktor の口（`file:line`） | 原典 | 残す理由 |
|---|---|---|
| `StageLogic::set_pre_start`・`set_post_stop`・`set_post_stop_fallible`（`K:kernel/stage/stage_logic.rs:180,186,194`） | 論理の `preStart`・`postStop`（`P:stage/GraphStage.scala:1681-1690`） | 1 つの論理の寿命で 1 回 |
| `FanoutPublisherBridge::set_upstream_cancel_hook`（`K:kernel/boundary/fanout_publisher_bridge.rs:210`） | fraktor 独自 | 実体化した境目に 1 回 |
| `StreamError::catching`（`K:kernel/error/stream_error.rs:74`） | fraktor 独自 | その場で 1 回 |
| `LockCell::with`（`K:kernel/sync/lock_cell.rs:54`） | fraktor 独自 | その場で 1 回 |
| `TestPublisher::expect_event_pf`（`TK:src/testkit/test_publisher.rs:120`）・`TestSubscriber::expect_next_pf`（`TK:src/testkit/test_subscriber.rs:134`） | testkit の `expectEventPF`・`expectNextPF` | その場で 1 回 |
| `AsyncTimeChain::via`・`via_segment`（`TK:src/testkit/async_time_chain.rs:58,72`） | fraktor 独自（試験の流れを 1 回組む道具） | 1 本の流れを 1 回組む。使い回す段は閉包の中で `&self` の組み立て役を呼ぶ |
| `AsyncTimeProbe::manual` を含む 6 つ（`TK:src/testkit/async_time_probe.rs:201-252`） | fraktor 独自 | 同上 |
| `AsyncTimeProbe::invoke`（`TK:src/testkit/async_time_probe.rs:353-362`） | fraktor 独自 | 実体化した interpreter で action を 1 回呼ぶ |
| `GraphTwoStreamsSetup::new(fixture)`（`TK:src/testkit/graph_two_streams_setup.rs:45`） | fraktor 独自 | 1 本の試験の組み立て |

第 1 版の表にあった `AsyncTimeChain` の下流の組み立て（`async_time_chain.rs:94`、`finish`）は `pub(crate)` なので外し、漏れていた `AsyncTimeProbe::invoke` を足した。crate の中だけの `FnOnce`（`retained_registry.rs:25`、`completion_callback.rs:26,35`、`shared_core.rs:42`、`port_call.rs:27,37`、`graph_interpreter.rs:242,278,506`、`flow_with_context.rs:738`、`context_poll.rs:36`）も、1 回の実体化かその場の呼び出しの中だけで使う。`completion_callback.rs` は 8・9 番の直しで使い道が無くなれば消す。

### 5.2 値を直接受ける口

| fraktor の口（`file:line`） | 原典の口（`file:line`） | 原典の引数の種類 | 後の形 |
|---|---|---|---|
| `Source::single`（`K:kernel/dsl/source.rs:66`） | `Source.single`（`P:scaladsl/Source.scala:479`） | 値 | 値のまま。`Out: Clone` を足す（4.4 節） |
| `Source::from_vec`（`source.rs:85`） | `Source.apply(seq)`（`P:scaladsl/Source.scala:413,437`） | 値（不変の列） | 列は `Arc` で共有し、`Out: Clone` |
| `Source::from_vec_then_fail`（`source.rs:106`） | 原典に同名は無い（fraktor 独自の公開の口） | 値 | 同上。`StreamError` は `Clone`（`K:kernel/error/stream_error.rs:34`） |
| `Source::failed`（`source.rs:127`） | `Source.failed`（`P:scaladsl/Source.scala:602`） | 値 | 値のまま |
| `Source::from_publisher`（`source.rs:145`） | `Source.fromPublisher`（`P:scaladsl/Source.scala:287`） | 外の資源 | 同じ publisher を使う。2 回目の購読の扱いは publisher が決め、原典と同じ |
| `Sink::from_subscriber`（`K:kernel/dsl/sink.rs:62`） | `Sink.fromSubscriber`（`P:scaladsl/Sink.scala:179`） | 外の資源 | 同じ subscriber を使う |
| `Sink::as_publisher`（`sink.rs:45`） | `Sink.asPublisher`（`P:scaladsl/Sink.scala:307`） | 値 | 変えない。`fanout = true` は main でも別の道（`FanoutPublisherBridge`）を求める |
| `Flow::from_function(f, mat)`（`K:kernel/dsl/flow.rs:37`） | `Flow.fromFunction(f)`（`P:scaladsl/Flow.scala:459`。値は `NotUsed`） | 関数、fraktor 独自の `mat` | `f` は `impl Fn(In) -> Out + Send + Sync`。`mat` は残し `Mat: Clone`（12 節の指摘 5 の U6 への反論）。公開の契約として「渡された `mat` を実体化ごとに `clone` する。同じものが要るときは共有の持ち手（`Arc` など）を渡し、実体化ごとに別の値が要るときは `Flow::from_materializer` の中で作る」と doc に書く |
| `RecoverSource::single`・`from_vec`（`K:kernel/operators/recover_source.rs:56,62`） | `Source.single`・`Source.apply(seq)` | 値 | `T: Clone + Send + Sync`（段の設計図が持つため） |
| `RecoverSource::from_iterator`（`recover_source.rs:68`） | `Source.fromIterator(f: () => Iterator)`（`P:scaladsl/Source.scala:300`） | **ファクトリ** | **ファクトリへ寄せ、源の設計図にする**：本体の source としても回復先としても使える再利用の源（試作の `IterSource`）。中身は `impl Fn() -> I + Send + Sync + 'static`。回復の関数（`RecoverWithStage`）は `RecoverSource` ではなくこの源の設計図を返し、回復の段が切り替えのたびに実体化し直す。`RecoverSource` は回復の段の中だけの型にする（第 3 版では `RecoverSource` は本体の source に使えなかった：試作の `compile_fail` の doctest。第 4 版の源は本体に使える：正の対の doctest、`v4_same_blueprint_runs_again_independently`） |
| `RecoverSource::from_graph`（`recover_source.rs:81`） | 合成した設計図（`T:scaladsl/FlowRecoverWithSpec.scala:370-372`） | 設計図 | **ファクトリへ寄せる**：`impl Fn() -> I + Send + Sync + 'static`。回復を決めたときに呼ぶ |
| `RecoverSource::empty`・`failed`・`failing_materialization`（`recover_source.rs:50,74,87`） | `Source.empty`・`Source.failed`（`P:scaladsl/Source.scala:580,602`） | 値 | 値のまま |
| `ByteStringParserStage::new(initial)`（`K:kernel/io/byte_string_parser_stage.rs:48`） | 論理ごとの `startWith(step)`（`P:impl/io/ByteStringParser.scala:37-43`） | 論理ごとに作る段 | **ファクトリへ寄せる**：`impl Fn() -> P + Send + Sync + 'static`。`P: Clone` は足さない |
| `ExpandStage::extrapolate(…, initial)`（`K:kernel/operators/expand_stage.rs:99`） | `extrapolate(extrapolator, initial)`（`P:scaladsl/Flow.scala:2586`） | 関数と値 | `initial` は `T: Clone + Send + Sync` |
| `FileIO::from_path`・`from_path_with`・`to_path`・`to_path_with`（`S:dsl/file_io.rs:47,56,64,72`） | `FileIO.fromPath`・`toPath`（`P:scaladsl/FileIO.scala:47,66,88,113`） | 値（path） | 値のまま。開く役を共有し、ファイルは `pre_start` で実体化ごとに開く。値は実体化ごと |
| `GraphVecSource::new`（`TK:src/testkit/graph_vec_source.rs:36`） | `Source.apply(seq)` | 値 | `T: Clone + Send + Sync` |
| `LinearStreamProbe::from_elements(elements, operators)`（`TK:src/testkit/linear_stream_probe.rs:151`） | 試験の道具（1 回の実体化） | 値 | `elements` は 1 回の実体化の入力なので値のまま。`operators` は `Vec<Arc<dyn FlowStage>>` |

`Source::from_iter`・`Source::from_iterator` は main に無い。

### 5.3 段が持つ利用者の関数（`FnMut` から `Fn` へ）

原典は同じ関数のオブジェクトを全部の実体化に渡す（2 節）。fraktor では `Arc<dyn Fn(…) + Send + Sync>` で共有する。`FnMut + Clone` で写す形は、捕まえた状態を分けてしまい、原典と観察が変わるので採らない。main の `Partition`（`K:kernel/graph_ops/partition.rs:54,62`）と `TraversalBuilder`（`K:kernel/traversal/traversal_builder.rs:63,89,177,187`）はすでにこの形。main の `impl FnMut`・`dyn FnMut` は本番の src で 86 行あり、次の表は公開の口を全部挙げる。

| fraktor の口（`file:line`） | 原典の口（`file:line`） |
|---|---|
| `MapStage::new`・`try_new`（`K:kernel/operators/map_stage.rs:47,53`） | `map(f)`（`P:scaladsl/Flow.scala:1095`） |
| `Flow::wire_tap_foreach`、`Source::wire_tap_foreach`（`K:kernel/dsl/flow.rs`、`K:kernel/dsl/source.rs`） | `wireTap(f)`（`P:scaladsl/Flow.scala:1139`） |
| `DoOnFirstStage::new`・`try_new`（`do_on_first_stage.rs:46,52`） | `doOnFirst(f)`（`P:scaladsl/Flow.scala:1614`） |
| `DoOnCancelStage::new`（`do_on_cancel_stage.rs:45`） | `doOnCancel(f)`（`P:scaladsl/Flow.scala:1634`） |
| `MapErrorStage::new`（`map_error_stage.rs:44`） | `mapError(pf)`（`P:scaladsl/Flow.scala:1079`） |
| `RecoverStage::new`（`recover_stage.rs:43`） | `recover(pf)`（`P:scaladsl/Flow.scala:902`） |
| `RecoverWithStage::new`・`with_retries`（`recover_with_stage.rs:46,54`） | `recoverWith`・`recoverWithRetries`（`P:scaladsl/Flow.scala:925,953`） |
| `OnErrorCompleteStage::matching`（`on_error_complete_stage.rs:48`） | `onErrorComplete(pf)`（`P:scaladsl/Flow.scala:992`） |
| `ExpandStage::new`・`try_new`・`extrapolate`・`try_extrapolate`（`expand_stage.rs:56,69,99,111`） | `expand`・`extrapolate`（`P:scaladsl/Flow.scala:2555,2586`） |
| `BatchStage::new`・`weighted`・`conflate_with_seed`・`try_new`・`try_weighted`・`try_conflate_with_seed`・`conflate`・`try_conflate`（`batch_stage.rs:70,80,98,107,121,142,163,169`） | `batch`・`batchWeighted`・`conflateWithSeed`・`conflate`（`P:scaladsl/Flow.scala:2485,2518,2428,2458`） |
| `ForeachSink::new` の `f`（`foreach_sink.rs:35`） | `Sink.foreach(f)`（`P:scaladsl/Sink.scala:343`） |
| `LengthFieldFramingStage` の `compute_frame_size`（`K:kernel/framing/length_field_framing_stage.rs:75`）、`Framing::length_field_with_compute_frame_size`（`S:dsl/framing.rs:54`） | `Framing.lengthField(…, computeFrameSize)`（`P:scaladsl/Framing.scala:98`） |
| `ThrottleStage::new` の `cost_calculation`（`K:async_time/throttle_stage.rs:150`） | `throttle(cost, per, costCalculation)`（`P:scaladsl/Flow.scala:3085`） |
| `KeepAliveStage::new` の `inject`（`K:async_time/keep_alive_stage.rs:133`） | `keepAlive(maxIdle, injectedElem: () => U)`（`P:scaladsl/Flow.scala:2976`）。**ファクトリ**。注入のたびに呼ぶ（`P:impl/Timers.scala:295`） |
| `RetryFlow` の `decide_retry`（`K:async_time/retry_flow.rs:47,100`、`retry_flow_coordinator.rs:232`） | `decideRetry`（`P:scaladsl/RetryFlow.scala:56,95`） |
| `FlowWithContext` の `as_source_with_context`・`as_flow_with_context`・`from_tuple_function`・`map`・`try_map`・`map_context`・`filter`・`filter_not`・`collect`・`collect_while`・`collect_first`・`map_concat`・`take_while`・`take_until`・`drop_while`・`drop_repeated_with`・`limit_weighted`・`map_error`・`unsafe_data_via`・`unsafe_optional_data_via`（`K:async_time/flow_with_context.rs:323,344,364,379,386,398,407,413,419,432,444,457,502,517,531,545,577,592,599,609`） | `Source.asSourceWithContext`（`P:scaladsl/Source.scala:268`）、`Flow.asFlowWithContext`（`P:scaladsl/Flow.scala:414-419`）、`FlowWithContextOps` の `map`・`mapError`・`collect`・`filter`・`filterNot`・`takeWhile`・`dropWhile`・`mapConcat`（`P:scaladsl/FlowWithContextOps.scala:134,153,203-206,215,225,262,289,437,445-446`）、`FlowWithContext.fromTuples`（`P:scaladsl/FlowWithContext.scala:37,64-77`） |

凍結の前に入る見込みの行が足す関数（#2499 の `GraphFlow::from_fn`、6B-2 の mapAsync の関数、7B-1 の `SplitStage`・`GroupByStage` の述語とキー、4D の各段）も同じ形にし、凍結の始めに 8.3 節の台本で拾う。

変えないもの：`GraphInterpreter::set_push_instrumentation_hook`（`K:kernel/interpreter/graph_interpreter.rs:99`）は 1 つの実体化した interpreter に付ける口。`SupervisionDecider`（`K:kernel/supervision/supervision_decider.rs:34,60-61`）はすでに `Fn + Send + Sync`。

### 5.4 ファクトリを呼ぶ時期と回数

第 1 版の「ファクトリは実体化ごとに 1 回」（`factoryOncePerRun`）は、原典の正しい振る舞い（`Restart` で作り直す、起動しなかった論理では 0 回）を排除するので捨てる。代わりに口ごとに契機を決め、Quint では「呼び出しは、その実体化の契機の数と同じで、ほかの実体化の契機では呼ばれない」と書く（9.1 節の `blueprint_reuse_factories.qnt`）。

| ファクトリ | 契機（原典） | 失敗の扱い | fraktor の今と直し |
|---|---|---|---|
| `from_materializer`（Source・Flow・Sink） | 実体化の中で 1 回（`P:impl/SetupStage.scala:115-117` は `preStart`） | 失敗はその実体化だけを失敗させる（`K:kernel/dsl/source.rs:176-182`、`sink.rs:98-102`） | 実体化の閉包の中で 1 回。変えない |
| `fromInputStream`・`fromOutputStream`・`FileIO` | `preStart` で 1 回（`P:impl/io/InputStreamSource.scala:61-63`、`OutputStreamGraphStage.scala:49-51`）。起動しなければ 0 回 | 値の future を失敗で終える | `pre_start` で 1 回（`K:kernel/io/input_stream_source_stage.rs:147-176`、`output_stream_sink_stage.rs:127-157`）。値を作る場所だけ実体化へ移す |
| `RecoverSource::from_iterator`・`from_graph` | 回復を決めて切り替えるたびに 1 回（`P:impl/fusing/Ops.scala:2373-2412`） | ファクトリの panic は回復の関数の panic と同じに扱う。今の `RecoverWithStage` は回復の関数と反復子の `next()` を捕まえている（`K:kernel/operators/recover_with_stage.rs:86-132,143-153,194-217`）。ファクトリの呼び出しを同じ捕まえの中に置き、取り出した core を戻してから失敗させる | 値の反復子を直接持つ。ファクトリに替える |
| `keepAlive` の `inject` | 注入のたび（`P:impl/Timers.scala:295`） | 利用者の関数の例外と同じ | `FnMut` を注入のたび。`Fn` に替える |
| `ByteStringParserStage` の最初の段 | 論理を作るとき（`P:impl/io/ByteStringParser.scala:37-43`） | 論理を作る失敗 | 設計図の値。ファクトリに替える |
| 圧縮器（#2490） | 論理を作るとき（`P:impl/io/compression/CompressionUtils.scala:31-37`、`P:scaladsl/Compression.scala:187-189`） | 論理を作る失敗 | `FnOnce`（`1735215d6 K:kernel/compression/compressor_stage.rs:33-49`）。`Fn` にし、同じ時期 |
| zstd の展開の文脈（#2490） | 実体化ごとに自分の文脈を作り、止まるときに閉じる（`P:impl/io/compression/ZstdDecompressor.scala:50-53` のコメント） | 論理を作る失敗 | 設計図が `context: Box<dyn ZstdDecompressContextPort>` を値で持つ（`1735215d6 K:kernel/compression/zstd_decompressor_stage.rs:35-38`）。文脈のファクトリを持ち、論理を作るときに作る形に替える |
| `ByteStringParserStage::from_factory`（#2490） | 論理を作るとき（`P:impl/io/ByteStringParser.scala:37-43`） | 論理を作る失敗 | `FnOnce`（`1735215d6 K:kernel/io/byte_string_parser_stage.rs:56`）。`new` と 1 つにまとめ、`Fn` のファクトリだけを残す |
| 一般の `Source.fromIterator` | 最初の pull と `Restart`（`P:impl/fusing/IteratorSource.scala:44-50,60-66,74-78`） | `Restart` なら作り直す | main に無い。足すときはこの契機に従う |

## 6. 凍結の前に入る実装の、設定と実体化の状態の分け方

止めている 4 段と、その前に入る見込みの行。SHA はレビューが読んだもので、どれも進むので、凍結の始めに数え直す。

| 行 | 読んだ SHA | 設計図に残すもの | 実体化ごとに作るもの（直し） | 原典 |
|---|---|---|---|---|
| TCP の発信（thornyhead-2） | `d2342ce30` | `TcpOutgoingConnection`（宛先と設定、`S:dsl/tcp_outgoing_connection.rs:22-44`） | 接続の試み・結果の future・停止の guard。今は `materialize(&self)` が、guard と結果を持つ `TcpConnectionStage`（`K:kernel/io/tcp_connection_stage.rs:31-80`、`tcp_stage_guard.rs:19-26`）を返し、その段の `create_logic` が guard を `post_stop` へ移す。発信の設計図そのものを `FlowStage`（`type Mat` は結果の future と I/O の操作の持ち手）にし、`create_logic_and_materialized_value(&self, …)` で試みと future と guard を作る。接続の開始は `pre_start`（原典の `preStart` が `Connect` を送る、`P:impl/io/TcpStages.scala:291-305`）で、段を作るときや起動しないまま捨てたときには接続しない（試作：`v3_outgoing_connection_connects_only_when_started`）。今の `driver()` で受け取っていた I/O の操作（`K:kernel/io/tcp_connection_stage.rs:52-80`、試験の `crates/stream/bundle/tests/support/flow_probe.rs:89-128`）は値に入れる。`TcpConnectionStage` は公開の段から外す | `P:impl/io/TcpStages.scala:564,579-583`、`T:io/TcpSpec.scala:431-468,677-690` |
| TCP の受信 | `d2342ce30` | 受け入れた接続（`S:dsl/tcp_incoming_connection.rs:23-47`） | 1 回しか実体化できない。所有の印を段を作るときに原子的に取り、取れなければ `create_logic_and_materialized_value` が `Err` を返す。実体化そのものが失敗し、2 本目の論理も値も呼び出し元に渡らない（原典と同じ）。1 本目の流れはその後も使える。途中で失敗した実体化が作った論理と値は `materialize` の中で捨てる（試作：`v3_incoming_connection_second_materialization_fails_at_once`、`v3_failed_materialization_releases_what_it_made`） | `P:impl/io/TcpStages.scala:526,544-545` |
| KillSwitch（turbot-2、8B） | `25cee69c6` | single：なし。shared：`SharedKillSwitch` | single：今は `KillSwitches::single()` が設計図と switch を対で作る（`K:kernel/flow_control/kill_switches.rs:29-41`）。switch を値（`type Mat = UniqueKillSwitch`）として実体化ごとに作る。shared：値は持ち主の switch そのもの（`type Mat = SharedKillSwitch`。今の候補は shared からも値の無い `KillSwitchFlow` を返す、`shared_kill_switch.rs:44-49`）。switch は共有し、listener だけを実体化ごとに登録・解除する。登録は `pre_start` で行い、解除は論理が持つ guard の `Drop` で行う（今の候補は論理を作るときに登録し `post_stop` で解除する、`kill_switch_flow.rs:37-40,56-78`。起動しないまま捨てた interpreter では `post_stop` が呼ばれず、登録が残る）。起動前に止まっていれば起動で終わる（試作：`v3_shared_switch_is_the_value_of_every_materialization_and_stops_all`、`v3_unstarted_or_unfinished_interpreter_leaves_no_listener`、`v3_switch_stopped_before_start_completes_at_start`、`v2_listener_registered_at_creation_leaks_when_never_started`） | `P:KillSwitch.scala:53-54,89`（single）、`:257,290-299`（shared）、`T:scaladsl/FlowKillSwitchSpec.scala:57-75,132-171` |
| ActorRef の source 2 つ（pearlfish-2、9B-1） | `29b539890` | matcher・宛先の設定 | 関数の ref か eager の stage actor、バッファー、callback、返す `ActorRef`。登録は段を作る口で `cx.env` の supervisor に行い、登録した `ActorRef` を値として返す（原典も実体化のときに eager の materializer で登録する）。設計図に supervisor を持たせない。今の組み立てのエラー（`K:kernel/actor_interop/actor_ref_backpressure_source.rs:82-110`）は、段を作る口の `Err` で返す（`actor_ref_source.rs:33-41,81-122`）。試作：`v4_source_registers_in_the_supervisor_of_each_materialization`、`v4_registration_failure_fails_the_materialization_itself` | `P:impl/ActorRefSource.scala:47`、`P:impl/ActorRefBackpressureSource.scala:44` |
| ActorRef の sink 2 つ（pearlfish-2、9B-1） | `29b539890` | 宛先・メッセージ・利用者の関数 | 終わりの通知済みの印・ack・バッファー・stage actor。今は設計図の中の `core`（`K:kernel/actor_interop/actor_ref_sink.rs:46-48,85-99`、`plain_sink_core.rs:28-38`、`actor_ref_backpressure_sink.rs:43-47,90-114,127-139`、`backpressure_sink_core.rs:29-72`）を論理へ移している。設定と `core` を分け、`core` を論理を作るときに作る | `P:impl/ActorRefSinkStage.scala:39-54`、`P:impl/ActorRefBackpressureSinkStage.scala:29,41-75` |
| Split・GroupBy（wolfeel-2、7B-1） | `61c2164ae` | 述語・キーの関数・監督（段 ID と `AsyncCallbackQueue` は設計図に持たず、`cx.env` の非同期の入力のつなぎ先から得る） | `snapshot`（今は設計図が持ち `observer()` で共有する、`K:substreams/split_stage.rs:33-65,75-92`、`group_by_stage.rs:36-41,71-83,94-98`）。観察は実体化の値として返す形に替える。`SubFlow` の `SplitterFn`（`sub_flow.rs:30-60`）は `Fn` にし、作る論理ごとに新しい `snapshot` を作る。固有の `create_logic(self, …)` 3 つは `&self`。`FlattenMergeStage`・`PrefixAndTailStage` もコンストラクターで `snapshot` を作り `observer()` で共有し、`SubFlowMerge::observer` は前者へ委ね、`create_logics(self, …)` が splitter と flattener を消費する（`61c2164ae K:substreams/flatten_merge_stage.rs:33-39,98-119`、`prefix_and_tail_stage.rs:29-60`、`sub_flow_merge.rs:23-53`）。どれも観察を実体化の値にし、`create_logics` は `&self` にする（試作：`v2_observer_in_blueprint_is_shared_by_runs`、`v3_observer_is_a_value_of_each_run`。7B-1 の段そのものは未マージなので、同じ形の試作の段で確かめた） | `P:impl/fusing/StreamOfStreams.scala:385-395`（`GroupBy`）、`:599-609`（`Split`）。どちらも論理ごとに状態を持つ |
| mapAsync（steelhead-2、6B-2） | `b8257167f` | 利用者の関数、並び、監督、ログ | `MapAsyncStatus`（今は設計図の中で作る、`K:async_map/map_async_stage.rs:314-345,374-401`、`map_async_unordered_stage.rs:287-318,347-375`）。観察は実体化の値で返す。利用者の関数は `Fn + Send + Sync`。callback とキューは論理が持ち、ほかの実体化に届かない。取り出しと実行の分かれ目は、`AsyncCallback` の統一の後に確かめる（11.2 節の U11） | `P:impl/fusing/Ops.scala:1355`（`MapAsync`）、`:1503`（`MapAsyncUnordered`）。論理ごとに buffer を持つ |
| 5B-2（#2499） | `8e0fe18dd` | 4.2 節 | 4.2 節（`PartialGraph` と値の手順に替える） | 2 節 |
| 10B-2（#2490。12/12 02:21 JST にマージキューへ） | `1735215d6` | 圧縮器のファクトリ、zstd の展開の設定と文脈のファクトリ | 圧縮器、zstd の展開の文脈（5.4 節）。`CompressorStage`・`ZstdDecompressorStage` の 2 段と `ByteStringParserStage::from_factory` の 1 口が増える（#2504 のコメント https://github.com/fraktor-io/fraktor-rs/issues/2504#issuecomment-7628825800）。圧縮の試験が設計図を作り直して差を隠しているかは見ていない。凍結の始めの数え直しで、7.1 節の 11 件に加わるものがあるかを確かめる | `P:impl/io/compression/CompressionUtils.scala:31-37`、`P:scaladsl/Compression.scala:187-189`、`P:impl/io/compression/ZstdDecompressor.scala:50-53` |
| 4D（seabiscuit-2） | `188295b04` | 数・区切りの値・利用者の関数 | 論理の状態。`IntersperseStage` の区切りは `T: Clone + Send + Sync`（`K:kernel/operators/intersperse_stage.rs:34-51,90-95`） | 各演算子の `createLogic` |

数（本番と試験の実装・組み立て役。第 1 版で各行の SHA に同じ数え方を当てた）：6B-2 2、7B-1 3、8B 4（本番 1）、9B-1 6（本番 2）、5B-2 6（本番 4）、10B-2 2、4D 11（本番 10）、TCP 1。段 2 の時点で本番約 70、試験約 20 になる見込み。

## 7. 差を隠している 11 件と、未移植 8 件

### 7.1 原典どおりの再利用へ戻す 11 件

| # | 原典 | fraktor の試験（今） | 戻した形 | 要る口 |
|---|---|---|---|---|
| 1 | `T:scaladsl/FlowRecoverWithSpec.scala:369-379`（`oneThenBoom`、`-1`） | `TK:tests/flow_recover_with_spec.rs:292-302` | 1 つの源の設計図（`one_then_boom`）を、本体の source と、回復の関数（`move \|_\| Some(one_then_boom.clone())`）の両方に渡す。本体も回復先も、同じ設計図をそのつど実体化する | 本体にも回復先にも使える源の設計図（5.2 節）。試作：`v4_one_blueprint_is_the_stream_and_its_recovery`（5 要素 `1` を読み、設計図は本体と各回復で 5 回以上実体化された）。第 3 版の試作の `reuse_recover_infinitely_*` は、本体を要素の列と `MapStage` で、回復先を `RecoverSource` で別々に作っていた |
| 2 | 同 `:382-391`（`-10`） | 同 `:304-310` | 同上 | 同上 |
| 3 | `T:scaladsl/FlowSupervisionSpec.scala:32,40-52`（`failingMap`） | `TK:tests/flow_supervision_spec.rs:35-37,46,51,57` | 1 つの `MapStage` を 3 本の試験で `failing_map.clone().with_attributes(…)` として使う。3 本の試験で 1 つの値を共有するため、試験のファイルに `static` の `LazyLock` を置く（U7 への反論は 12 節） | `MapStage: Clone`、`&self` の段を作る口。試作：`reuse_stop_and_complete_stream_with_failure_by_default`・`reuse_support_resume`・`reuse_support_restart` |
| 4 | `T:scaladsl/FlowThrottleSpec.scala:73-79`（`sharedThrottle`） | `TK:tests/flow_throttle_spec.rs:148-156` | 1 つの `ThrottleStage` を、2 本の流れのそれぞれで 2 回使う | `ThrottleStage: Clone`、`build_stage_logic(&self)`。試作：`reuse_throttle_must_work_if_there_are_two_throttles_in_different_streams` |
| 5 | `T:scaladsl/FramingSpec.scala:84,109,221,266,346`（`rechunk`） | `crates/stream/bundle/tests/framing_spec.rs:67,170,244,291,350` | 1 つの `Arc<dyn FlowStage>` を各試験で使う。`:366` の `BidiFlow.fromFlowsMat(rechunk, rechunk)` は #2499 の後に同じ値で書ける | `FlowStage` の `&self`、共有の持ち手。試作：`work_with_various_delimiters_and_test_sequences` ほか 4 本 |
| 6 | `T:scaladsl/GraphBalanceSpec.scala:144-160`（`sink` を 5 回） | `TK:tests/graph_balance_spec.rs:136-157` | 1 つの `StageRef<GraphSeqSink<_>>` を `add_mat` で 5 回組み込み、5 つの値を `combine` して `ClosedGraph::materialize` の値で受け取る | 4.2 節（`add_mat`・`Mat`・`ClosedGraph`）、`GraphSeqSink` の値。試作：`reuse_work_with_5_way_balance` |
| 7 | 同 `:164-180`（`outputs` を 3 回） | 同 `:136-149,160-166` | 同上（3 回） | 同上。試作：`reuse_balance_between_all_three_outputs` |
| 8 | `T:scaladsl/GraphBroadcastSpec.scala:81-100`（`headSink` を 5 回） | `TK:tests/graph_broadcast_spec.rs:104-127` | 同上（5 回） | 同上。試作：`reuse_work_with_n_way_broadcast` |
| 9 | `T:scaladsl/RetryFlowSpec.scala:35,150,174,221,241`（`failEvenValuesFlow`） | `TK:tests/retry_flow_spec.rs:102-104,200` ほか | 1 つの `FlowWithContext` を 4 本の試験で使う | `FlowWithContext: Clone`、`build_stage_logic(&self)`。試作：`retry_flow_with_backoff_and_context_should_send_elements_through` ほか 4 本 |
| 10 | 同 `:41,165,259`（`failAllValuesFlow`） | 同 `:106-108` ほか | 同上（2 本） | 同上。試作：`retry_flow_with_backoff_and_context_should_send_failures_through_after_retrying`・`aborting_should_propagate_error_from_upstream` |
| 11 | `T:scaladsl/GraphMatValueSpec.scala:276-293`（同じ `Source.fromGraph` を 2 回 `runWith`、`b.materializedValue` の outlet から 1、2 を読む） | `crates/stream/bundle/tests/graph_mat_value_spec.rs:52-67`（Traversal を直接 2 回実体化し、値だけを読む） | **この PR では戻さない。#2516 で戻す（Q1、案 B）。** この PR では `ledger/nodes.yaml` で L282 のケースを移植済みに数えず、理由に #2516 を書く | #2516（`Source` の `Mat` 型引数・`materializedValue`・`Source::from_graph`・`Sink::head`） |

試作では、10 件を全部この形で書き、通った（`proto.md` 4 節。写した元の試験ファイルの残りのケースも通った）。

第 1 版の 11 件目の代わりの案（`RunnableGraph` の値だけを 2 回読む）は、outlet から流れる要素を読まないので、outlet が前の値を流しても通ってしまう（レビュー指摘 2）。この案は捨てる。今の低層の試験も同じ点を見ていない。

### 7.2 未移植 8 件の扱い

| 原典（`file:line`） | 台帳 | 扱い |
|---|---|---|
| `T:scaladsl/GraphMatValueSpec.scala:33`（`foldSink` を 5 回） | `red`（2/17） | `GraphDSL.createGraph` と `b.materializedValue` が要る。Q1 が案 B に決まったので、この PR では移さない。#2516 の口が入った後、GraphMatValueSpec の残りを移す issue で、同じ設計図を使い回す形で移す |
| 同 `:77`（`foldFeedbackSource`） | 同 | 同上 |
| 同 `:96`（`compositeSource1`。`:95-119` は結合が組み込みごとに働くことを見る） | 同 | 同上 |
| `T:FusingSpec.scala:40,45,419` | `red`（4/24） | `flatMapMerge` と `async` の島が要る。7B-1 の後。FusingSpec の残りの issue の受け入れ条件に「同じ設計図を使い回す形で移す」と書く |
| `T:impl/fusing/ActorGraphInterpreterSpec.scala:149`（`identityBidiF` を 3 回 `atop`） | `red`（3/13） | #2499 の `BidiFlow` を値の手順に直した後なら移せる。この PR に入れる |
| 同 `:205`（`takeAll` を `createGraph` で 2 回） | 同 | 7.1 節の 6〜8 と同じ口で移せる。この PR に入れる |
| （参考）`T:scaladsl/SourceSpec.scala:111,314,315` | `unported` | SourceSpec を移す issue で、同じ設計図を使い回す形で移す |

`docs/pekko-differences/` に設計図の再利用の項目は今は無い。11 件目（L282）は、この PR で `ledger/nodes.yaml` のケースを移植済みに数えず、`tests_not_counted` の理由に #2516 を書いて結ぶ（差を隠したまま green にしない）。

## 8. 一括で移す計画

### 8.1 方針

後方互換の別名、再エクスポート、古い `FnOnce` の口を残す期間は作らない。新しい口を入れる PR の中で全部の呼び出しを移し、古い口を消す。

### 8.2 凍結と順番

1. 止めている 4 段（6B-2・7B-1・8B・9B-1）と、#2499・#2490・4D・TCP が main に入るのを待つ。
2. 最後の 1 本が入った時点で、運用担当が stream の PR の起票を止める（凍結の始め）。bug の直しは共通の決まりどおり止めない。凍結中に stream の crate へ bug の直しが入ったら、この PR が取り込み直し、直しの中の口も同じ形に移す。
3. 凍結の始めに 8.3 節の台本で数え直す。この文書の数とずれたら、PR の本文に書く。
4. 1 本の PR で、次の順にコミットを重ねる。各コミットで、変えた crate とそれに依存する crate の `cargo check --all-targets`（`examples/` を含む）と `cargo test --doc` が通る状態を保つ（`--all-targets` は doctest を含まない）。型と、その実装と、それを直接呼ぶ testkit・試験・examples は、同じコミットで移す。段のトレイトを `&self + Sync` にするコミットでは、その段が持つ利用者の関数（`Box<dyn FnMut + Send>`）の型も同じコミットで移す。
   1. ステージの 4 トレイトの 1 つの署名（受け継いだ属性と `Result`。#2517 と同時）、`StageRef`、`StageNode`・`PartialGraph`・`GraphDsl` の `Mat` と値の手順と `ClosedGraph`。全実装と、`GraphDsl::build`・`LinearStreamProbe`・`GraphSeqSink` を呼ぶ試験・testkit・examples を同じコミットで移す。値を持つ段（4.3 節の 5 段と、6 節の single KillSwitch・TCP の発信・Split・GroupBy・mapAsync）もここ。
   2. #2499 の `GraphFragment`・`GraphFlow`・`BidiFlow` を `PartialGraph` と値の手順に替え、型つきの面を足し、呼び出しを移す。
   3. DSL の 4 型を `Arc<dyn Fn>` と `Clone` に。5.1 節の 15 の口と呼び出し。
   4. 段の利用者の関数を `Fn + Send + Sync` に（5.3 節）、値の口の制約（5.2 節）、ファクトリの口と時期（5.4 節）。呼び出しを同じコミットで移す。
   5. 10 件の試験を戻す（7.1 節の 1〜10）。L282 のケースは `ledger/nodes.yaml` で移植済みに数えず、#2516 を結ぶ（11.1 節）。
   6. Quint・MBT・負の対照（9 節）。
5. `bash scripts/check_pr.sh` を 1 回通し、PR を出す。凍結は PR が main に入った時点で解く。

凍結の長さは見積もりで、測っていない（2 日前後）。凍結の始めの数え直しで見直す。

### 8.3 凍結の始めに流す数え直しの台本

```sh
# FnOnce（本番の src。設計図の口と実体化の中の口を 5.1 節で分ける。main では 58 行）
git grep -nE "impl FnOnce|dyn FnOnce" -- 'crates/stream/*/src/**' ':!*_test.rs'
# ステージの 4 トレイトの実装（main では本番 35、試験 14）
git grep -cE "impl(<[^>]*>)? +(GraphStage|FlowStage|SinkStage|SourceStage) +for" -- 'crates/stream/*/src/**' ':!*_test.rs'
git grep -cE "impl(<[^>]*>)? +(GraphStage|FlowStage|SinkStage|SourceStage) +for" -- 'crates/stream/*/tests/**' 'crates/stream/*/src/**/*_test.rs'
# self を消費する組み立て役。複数行（main では 9）と 1 行（main では 40。トレイトの実装 35、トレイトの宣言 4、flow_with_context.rs:631 の 1）
git grep -nE -A1 "fn (build_stage_logic|build_segment|create_logic)\($" -- 'crates/stream/*/src/**' ':!*_test.rs' | grep -E -- "-[0-9]+-\s+(mut )?self,"
git grep -nE "fn (build_stage_logic|build_segment|create_logic)\((mut )?self[,:]" -- 'crates/stream/*/src/**' ':!*_test.rs'
# 値や観察を設計図の中で作っている段（main では io_result 4 と ForeachSink・OnCompleteSink の callback）
git grep -nE "IoResultFuture::new\(\)|CompletionCallback::new|Status::new\(\)|Snapshot::default\(\)|TerminationSignal::new\(\)" -- 'crates/stream/*/src/**' ':!*_test.rs'
# 段が持つ利用者の FnMut（main では 86 行）
git grep -nE "impl FnMut|dyn FnMut" -- 'crates/stream/*/src/**' ':!*_test.rs'
# 設計図が値で持つ状態（Box<dyn …> の欄を目で確かめる）
git grep -nE "^  [a-z_]+: Box<dyn " -- 'crates/stream/*/src/**' ':!*_test.rs'
# 組み込みの時点で値を作る形（FnOnce の combine・map）
git grep -nE "combine: impl FnOnce|map: impl FnOnce" -- 'crates/stream/*/src/**'
# 段を作る口の別の名前（7B-1 の create_logic<T> と create_logics）
git grep -nE "fn create_logics?(<[^>]*>)?\(" -- 'crates/stream/*/src/**' ':!*_test.rs'
# Quint の代入の右辺の or（9.2 節の 1）
git grep -nE "' = [^(]* or " -- 'crates/stream/*/specs/*.qnt'
# examples と doctest の呼び出し
git grep -nE "Flow::from_function|GraphDsl::new|create_logic|io_result\(" -- examples 'crates/stream/*/src/**'
```

### 8.4 触るファイルの見積もり

| 区分 | 数 | 数え方 |
|---|---|---|
| main の stream の Rust ファイル | 156 | 4〜5 節の口と型の名前と呼び出しを含むファイルを `git grep` で数えた（上限に近い） |
| 凍結の前に入る行が足すファイルのうち、同じ口を含むもの | 95（main に無いファイル） | 各行の SHA に同じ正規表現を当てた（重なりを除いて 113） |
| `examples/` | 1 以上 | `examples/examples/stream/classic/stream_quickstart_sample.rs:111-118` ほか |
| Rust の合計 | 約 250 | 上限寄り |
| 仕様と MBT | 約 20 | 仕様 3 本（`blueprint_reuse_values.qnt`・`blueprint_reuse_runs.qnt`・`blueprint_reuse_factories.qnt`）と、それぞれの MBT の試験・トレース 2・`mbt-replays` の登録 2・fixture の台本・`quint-verify/` の登録。`blueprint_reuse_callbacks.qnt` は U11 の後 |
| 台帳と表 | 3〜4 | `specs/requirements/blueprint_reuse/links.yaml`、`docs/verification/public-api-coverage.tsv` と `public-api-evidence.json`、`ledger/nodes.yaml`（戻す 10 件の結び直しと、L282 を移植済みに数えず #2516 を結ぶ直し） |

## 9. Quint と 1:1 MBT と負の対照

### 9.1 受け持ちの仕様と分け方

既存の仕様は 1 つの実体化の中を受け持ち、実体化をまたぐ独立を受け持つ仕様が無い（`traversal_builder.qnt:14-16` は利用者の閉包の中身を範囲の外に置く）。新しく書く。原典の根拠は 2 節の表。

試作で、値の手順を 1 つの仕様（実体化 2 本が 6 段の手順を交互に進めるモデル）に書くと、Apalache の正しい版の検証が 1236 秒かかった（`proto.md` 6 節。CI の目安は 1 仕様 48 秒）。実体化 2 本 × 手順 6 段の交互の組み合わせが効いていた。そこで、不変条件ごとに状態を絞った仕様に分ける。値の手順の性質は、実体化 1 本で見られるもの（消費と、捨てる枝の実行）と、2 本の交互が要るもの（実体化どうしの独立）に分かれる。

| 仕様（モジュール） | 状態 | 不変条件 | 負の対照（`MODE`） |
|---|---|---|---|
| `consumeOnce`（実体化 1 本、手順 6 段） | `pc`、スロットごとの「値が入っている」 | `consumedOnce`（値は 1 度だけ取り出す。空のスロットから取り出さない）、`releasedAtEnd`（手順の終わりに値が残らない） | `MODE 1`：写した式。結合が s2 を 2 度取り出す |
| `branchRuns`（実体化 1 本、手順 6 段） | `pc`、変換が走ったか、後の段が変換の結果を見たか | `discardedBranchRuns`（捨てた枝の変換が走り、後に作った段がその結果を見た） | `MODE 3`：第 2 版の root だけの評価。変換と捨てる段を飛ばす |
| `runIsolation`（実体化 2 本が交互、手順 2 段） | 実体化ごとの `pc`・root・登録した環境、置き場ごとの持ち主と生まれた番号 | `noCrossRun`（ほかの実体化の値を読まない）、`distinctRoots`（終わった 2 本の値は別）、`registeredInOwnEnv`（自分の実体化先の環境にだけ登録する。第 4 版で足した） | `MODE 2`：値の置き場を実体化どうしで共有する。`MODE 4`：環境を設計図に固定する（第 4 版で足した） |

段 1 で、この 3 つを 1 つのファイルに書いて Apalache で確かめた（`proto-src/specs/blueprint_reuse_split.qnt`。`heavy-queue-quint-verify`、遠隔の機械、quint 0.35.0・Apalache 0.62.4、`--max-steps=8`）。第 4 版で `runIsolation` に `registeredInOwnEnv` と `MODE 4` を足し、7 つ全部を流し直した：

| モジュール | 見た不変条件 | 結果 | Apalache の時間（wall） |
|---|---|---|---|
| `consumeOnceOk` | `invariant` | `[ok]` No violation found | 3.7 秒（23 秒） |
| `consumeOnceClonedExpr` | `invariant` | `[violation]`、6 段目 | 3.7 秒（12 秒） |
| `branchRunsOk` | `invariant` | `[ok]` | 3.2 秒（14 秒） |
| `branchRunsRootOnly` | `invariant` | `[violation]`、6 段目 | 3.2 秒（13 秒） |
| `runIsolationOk` | `invariant`（`registeredInOwnEnv` を含む） | `[ok]` | 3.7 秒（22 秒） |
| `runIsolationSharedSlots` | `invariant` | `[violation]`、3 段目 | 3.7 秒（13 秒） |
| `runIsolationFixedEnv` | `registeredInOwnEnv` | `[violation]`、1 段目（`noCrossRun` だけなら `quint run` で `[ok]`。狙った不変条件だけで破れる） | 3.5 秒（18 秒） |

どれも 48 秒の目安に収まる。段 2 では、この 3 つを `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` に置き、`quint-verify/` の段数を full の段数のまま測り直す。

値の手順のほかの観察は、同じ分け方で仕様を足す。どれも 1 仕様 48 秒に収める。収まらなければ、さらに観察の組で分ける。

| 仕様 | 観察 | 原典の根拠 |
|---|---|---|
| `blueprint_reuse_runs.qnt` | 組み込みと実体化の位置ごとの段の状態（持ち札）と出力、片方の取り消し・失敗が他方へ波及しないこと、利用者の関数の共有（数の列）、shared の KillSwitch の共有と、登録の解除（起動しないまま捨てる・`finish` せずに捨てる） | `T:scaladsl/FlowThrottleSpec.scala:73-79`、`T:scaladsl/GraphMatValueSpec.scala:277-279`、`P:KillSwitch.scala:257-317` |
| `blueprint_reuse_factories.qnt` | ファクトリの呼び出しと契機（5.4 節）：io は `pre_start`、回復先は切り替えのとき、起動しない論理では 0 回、受信の TCP の 2 回目は実体化が失敗する | `P:impl/io/InputStreamSource.scala:61-63`、`P:impl/fusing/Ops.scala:2373-2412`、`P:impl/io/TcpStages.scala:544-545` |
| `blueprint_reuse_callbacks.qnt` | 非同期の callback の待ち・取り出し・実行の分かれ目、止めた後の feedback、未実行の破棄、再入（11.2 節の U11：6B-2 の `AsyncCallback` の統一の後に書く） | `P:stage/GraphStage.scala:1462-1530` |

### 9.2 Quint と fixture の書き方の決まり

試作で、次の 3 つの落とし穴を踏んだ。段 2 の仕様と fixture はこの決まりで書き、レビューで見る。

1. **代入の右辺の `or` は括弧で囲む。** Quint では `x' = a or b` が `(x' = a) or b` と読まれ、`a` が真なら `b` を見ずに `x' = a` だけが選ばれる。試作の最初の仕様は、これで共有の変異を見逃し、`quint run` が偽の `[ok]` を返した。`x' = (a or b)` と書く。段 2 の PR では、`.qnt` に `' = [^(]* or ` の形が無いことを確かめる。
2. **手順が終わった後も動ける遷移を置く。** 全部の実体化が手順を終えると、どの遷移も動けなくなる。`--max-steps` がその先まである探索では、Apalache はこれを deadlock として `[violation]` を返す（試作の最初の仕様は、正しい版で 28 分走った後に deadlock を報告した）。終わった状態で何も変えずに進む遷移（`finished`）を `step` に入れる。
3. **関数の写しを見分ける fixture は、写すと数え直す値を、値ごと捕まえる。** Rust 2021 の閉包は、使った欄だけを捕まえる（disjoint capture）。`counter.0.fetch_add(…)` と書くと、閉包は中の `Arc` だけを捕まえ、閉包を写しても数は分かれず、変異を見逃す（試作の最初の試験がこれだった）。`Clone` で新しい数を始める型を作り、メソッド呼び出し（`counter.next()`）で値ごと捕まえる（試作：`mutant_copied_user_function_restarts_the_count`）。`Arc<AtomicUsize>` をそのまま捕まえるだけでは、写した変異も同じ数を続けて見分けられない（試作：`mutant_with_plain_arc_capture_is_not_visible`）。

ほかに、正しい版の `[ok]` だけでなく、負の対照ごとに狙った不変条件で `[violation]` になることを確かめる（Apalache の出力の判定の行を読む。exit 0 だけで数えない）。

### 9.3 1:1 MBT

仕様ごとに 1 つの MBT（fixture の再生）を書く。再生は公開の口と実際の実体化の経路を通り、最初に食い違った段と値を出して落ちる。試作の試験は、どの公開の経路でどの観察が読めるかを確かめたもの。

| 仕様 | 公開の経路 | 読む観察 | 試作で同じ経路を通した試験 |
|---|---|---|---|
| `blueprint_reuse_values` | `GraphDsl::add_mat`・`map`・`combine`・`discard`・`add_partial`・`build`・`ClosedGraph::materialize` | 値の識別、捨てる枝の変換の回数、後の段が見た値、別の builder の値の拒否 | `v3_nested_partial_embedded_twice_has_its_own_values`、`v3_discarded_transform_runs_before_later_stages_are_created`、`v3_value_from_another_builder_is_rejected` |
| `blueprint_reuse_runs` | 同じ `ThrottleStage` を 2 回使う流れを `AsyncTimeChain`（`StageTimerRegistry` つき）で 2 本、1 つの `MapStage` を 2 本、shared の switch の流れを 2 本 | 各流れの出力と、同じ時刻の需要、数の列、`listener_count` | `reuse_throttle_must_work_if_there_are_two_throttles_in_different_streams`、`v3_shared_user_function_counts_across_runs`、`v3_shared_switch_is_the_value_of_every_materialization_and_stops_all`、`v3_unstarted_or_unfinished_interpreter_leaves_no_listener` |
| `blueprint_reuse_factories` | `InputStreamSourceStage`・`RecoverWithStage` と `RecoverSource`・受信と発信の TCP | ファクトリの呼び出し数、`IoResultFuture::value()`、2 回目の `materialize` の `Err` | `v3_outgoing_connection_connects_only_when_started`、`v3_incoming_connection_second_materialization_fails_at_once` |

`AsyncTimeChain` は testkit にあり、今の kernel の dev-dependency に無い（`crates/stream/kernel/Cargo.toml:23-27`）。タイマーの要る再生は `crates/stream-testkit/bundle/tests/` に置き、`mbt-replays` の登録の `package`・`target` をそこに合わせる。監督の `Restart` でファクトリを作り直す経路は、一般の `Source.fromIterator` が main に無いので今は再生しない。回復の切り替えと初回の起動だけを再生する。

### 9.4 負の対照

| 壊した版 | 中身 | 食い違う観察 |
|---|---|---|
| `consumeOnceClonedExpr`（仕様）と、写した式（Rust は型で書けない） | 同じ値を 2 度取り出す | `consumedOnce` |
| `branchRunsRootOnly`（仕様）と `v2_discarded_transform_never_runs`（試作） | root からだけ評価する | `discardedBranchRuns`、後の段が見た値 |
| `runIsolationSharedSlots`（仕様） | 値の置き場を実体化どうしで共有する | `noCrossRun` |
| `runIsolationFixedEnv`（仕様）と `v3_supervisor_fixed_in_the_blueprint_registers_in_the_wrong_place`（試作） | 実体化先の環境（supervisor）を設計図に固定する | `registeredInOwnEnv`、登録された supervisor |
| `v3_untyped_wrapper_accepts_a_stage_of_another_type`（試作） | 線形の段に呼び手が型を選んで付ける | 型の違う sink に何も届かない（第 4 版では型で書けない） |
| `shared_logic_state` | 持ち札を設計図に 1 つだけ持つ | 2 本目（か 2 か所目）で、同じ時刻に需要があるのに出力が無い（FlowThrottleSpec のコメントどおり） |
| `copied_user_fn` | 利用者の関数を実体化ごとに写す | 数の列に同じ数が 2 度現れる（9.2 節の 3 の捕まえ方で） |
| `registered_at_creation` | shared の switch の登録を段を作るときに行う | 起動せずに捨てた後も `listener_count` が 1 残る（試作：`v2_listener_registered_at_creation_leaks_when_never_started`） |
| `failure_as_logic` | 受信の TCP の 2 回目を、失敗する論理で返す | 2 回目の `materialize` が `Ok` になる（試作：`v2_incoming_connection_second_materialization_reports_success`） |

負の対照の関数は fixture を読み、食い違った段を名指しして落ちる（#2290 の検査が入る前提）。

### 9.5 Rust 固有の点検と Arc の寿命

- 観点①（in-flight / deferred callback）と観点③（コールバックの中の再入）の、取り出しと実行の分かれ目は、6B-2 の `AsyncCallback` の統一の後に確かめる（11.2 節の U11）。今の interpreter の公開の `run_async_inputs` は取り出しと実行を 1 回の呼び出しで行うので、公開の経路で作れる止め方を、その統一の後に選ぶ。
- 観点②（未実行の Drop）：設計図の持ち手の破棄と、起動しない論理の破棄を分けて見る。起動しない論理を捨てても外への登録が残らないことは、登録を `pre_start` で行い、解除を論理が持つ guard の `Drop` で行う形で確かめた（試作：`v3_unstarted_or_unfinished_interpreter_leaves_no_listener`）。
- 観点③（再入）：同じ設計図の別の実体化への再入は、`RecoverSource` のファクトリから同じ設計図を作り直す形で表す（4.4 節）。
- 設計図が `Arc` で閉包に入るので、`Weak::upgrade().is_none()` の試験と `Drop` の再入の試験を入れる。
- 製品コードの共有の状態は `LockCell` と atomic で持ち、利用者の関数と `clone` と外の資源の `Drop` はロックの外（4.4 節）。

### 9.6 段 2 の実装で確かめる点

試作は、kernel の段を書き換えず、未マージの段（TCP・8B・7B-1・6B-2）を同じ形の試作の段で代えた。次の点は試作では確かめられないので、段 2 の実装の中で、決めた試験で確かめる。どれも凍結の前に入る段が main に入った後に、その段の製品の経路で確かめる。

| 点 | 確かめること | 確かめる試験と段 |
|---|---|---|
| 実の TCP の受信 | 1 回限りの印と、受け入れた socket の取り出しを同じ操作にする。2 回目の実体化はその場で `Err`、1 回目の流れはその後も使える。後の段が失敗した実体化では、引き取った socket を閉じる。一度作った受信の段の印は戻らない（`P:impl/io/TcpStages.scala:534-555`） | 8.2 節の 4-1 のコミット（段のトレイトの移行）で、thornyhead の `crates/stream/bundle/tests/tcp_spec.rs` に「同じ受信の流れを 2 回実体化する」「後の段が失敗した実体化で socket が閉じる」の 2 本を足す。`blueprint_reuse_factories` の MBT の `incomingTwice` の再生も同じ経路を通す |
| 実の TCP の発信 | `StdTcpConnect::start`（`crates/stream/adaptor-std/src/std_tcp_connect.rs:38-48`）を `pre_start` まで遅らせる。起動しないまま捨てた実体化は接続せず、future と guard を解放する。2 回の実体化の結果と driver が別 | 同じコミットで、`tcp_spec.rs` に「起動せずに捨てる」「同じ発信の設計図を 2 回実体化する」の 2 本を足す。`T:io/TcpSpec.scala:431-468,677-690` の再利用の形のケースを移す |
| 待っている shared の KillSwitch | 試作の switch は `on_push` で印を読むだけで、要素の来ない流れは止まらなかった（`check-v3.md`）。8B の `AsyncCallback` の通知で止める。要素を出さない上流で 2 本を待たせ、`shutdown` と `abort` で上流の取り消しと下流の完了・失敗を見る。登録と停止が重なったときは、登録済みの callback か確定済みの結果のどちらかを受ける。実体化と起動の間に止めた場合と、起動していない interpreter が生きている間の登録数 0 も見る（作るときに登録して guard で解除する変異を退けるため、捨てた後だけでなく生きている間も見る） | 8.2 節の 4-1 のコミットで、turbot の `TK:tests/flow_kill_switch_spec.rs` に `T:scaladsl/FlowKillSwitchSpec.scala:132-171` の再利用の形のケースを移し、上の 4 本を足す。`blueprint_reuse_runs` の MBT で `listener_count` を再生する |
| Quint の跡の再生 | 仕様の正の跡と変異の跡を、同じ Rust の再生器で読み、最初に食い違った段を名指しして落ちる（#2290 の検査の前提）。`runIsolation` の交互は、`ClosedGraph::materialize` を 2 回順に呼ぶだけでは作れないので、A の値を持ったまま B を実体化する（利用者が渡せる値の変換の中で B を実体化する）か、2 スレッドを止め合わせて交互に進める公開の経路で再生する。別の builder の値を断ることは Quint の遷移に持たせず、Rust の型とエラーの試験（`v3_value_from_another_builder_is_rejected`）で受け持つ | 8.2 節の 4-6 のコミットで、`blueprint_reuse_values_mbt_test.rs`・`blueprint_reuse_runs_mbt_test.rs`・`blueprint_reuse_factories_mbt_test.rs` と `mbt-replays` の正・負の登録を足す |
| callback の取り出しと実行の分かれ目（観点①③） | 6B-2 の `AsyncCallback` の統一の後、公開の経路で作れる止め方（取り出した後に止める、待ちを残して止める）を選び、止めた後の feedback が 1 度だけ失敗すること、未実行の破棄が資源を 1 度だけ放すこと、別の実体化へ届かないことを見る。今の interpreter の公開の呼び出しは取り出しと実行が 1 続きで、`pop` は crate の中にある（`766c4fe012 K:kernel/interpreter/graph_interpreter.rs:128-160`、`K:kernel/stage/async_input_queue.rs:35-46`） | U11。6B-2 が main に入った後、この PR の 4-6 のコミットで `blueprint_reuse_callbacks.qnt` と MBT を足す。6B-2 が凍結の始めまでに入らなければ、この点だけを別の issue に切り出す（運用担当に伺う） |
| タイマーの登録器と非同期の入力のつなぎ先を環境で渡す | 試作が環境で確かめたのは supervisor だけ。`StageTimerRegistry`（async_time の 9 段と `RetryFlowCoordinator`）と、7B-1 の段 ID と `AsyncCallbackQueue` も `cx.env` から受ける形にし、同じ設計図を 2 回実体化して、タイマーとキューが別になることを見る | 8.2 節の 4-1 のコミットで、`reuse_throttle_must_work_if_there_are_two_throttles_in_different_streams` の製品版（`TK:tests/flow_throttle_spec.rs`）と、7B-1 の substream の試験に 2 回実体化のケースを足す（U14） |


## 10. Lean の要否

再設計の後の製品コードごとに判断する。段 2 の PR の本文に、項目ごとの `file:line`、厳格 4 類のどれに当たるか、代わりの Quint・MBT・試験を書く。

- 所有の替え方（`Box<dyn FnOnce>` から `Arc<dyn Fn>`、`self` から `&self`）とトレイトの配線は、④（新しい判定を含まない薄い委譲・型配線）に当たる。対象：`K:kernel/graph_ops/stage_node.rs:26`、`K:kernel/dsl/source.rs:31`・`flow.rs:25-26`・`sink.rs:30`・`runnable_graph.rs:23`、`K:kernel/graph_ops/graph_stage.rs:38`、`K:kernel/operators/flow_stage.rs:28`・`sink_stage.rs:26`・`source_stage.rs:26`。
- 実体化どうしの独立、外への登録と解除、未実行の破棄、再入は、①（並行・寿命）に当たり、9 節で受け持つ。
- 持ち札を数える判定は今の純粋な判定（`K:async_time/throttle_stage.rs:150-157` の先）で、変えない。
- **Lean 対象に入る見込みのもの（配線の検査）**：`build_partial` の「開いたポートの集合と形が公開するポートの集合の一致」と、`connect` の「ポートの存在」の判定は、新しい純粋な判定になる。`fraktor-stream-domain` の `graph_ops`（今の `PortSlot`・`FreePortSearch` の隣）に切り出し、Lean で証明する（U10 と同じ issue に結ぶ）。
- **Lean 対象に入る見込みのもの**：値の手順の付け替えと消費の規則（`add_partial` での段の番号とスロットのオフセット、各値をちょうど 1 度取り出すか捨てること、別の builder の値を断ること）は、新しい純粋な計算になる。段 2 で `fraktor-stream-domain` に切り出し、「付け替えた後も、手順の各スロットはちょうど 1 度作られ、ちょうど 1 度取り出されるか捨てられる」を Lean で証明する。`Lean #1707` か新しい issue に結ぶ（U10）。Quint の `consumeOnce` はこの規則の 1 本の実体化の版で、Lean は手順の全部の形に対する証明になる。
- 遅れた callback を受けるか捨てるかの判定を新しく書くなら、それも切り出して Lean 対象にする。6B-2 の `AsyncCallbackPhase`（domain にある）を使うなら新しい判定は足さない。

段 2 のコミットメッセージには、9.1 節の仕様の val と action の名前ごとに `Lean 対象外：<名前>（理由）` か `Lean #<issue>：<名前>` を書く（#1710 の検査）。

## 11. 決まったことと未決

### 11.1 決まったこと（Q1）

**Q1. 11 件目（`GraphMatValueSpec.scala:276-293`、L282 のケース）を、この PR で原典の形に戻すか。**

オーナー裁定で案 B に決まった。

- この PR（#2504）では、残りの 10 件（7.1 節の 1〜10）を原典どおりの設計図の再利用に戻す。
- 11 件目は #2516 に切り出した。#2516 は、原典の形に戻すのに要る口（`Source` の実体化の値の型引数、`GraphDsl::materialized_value()`、`Source::from_graph`、`Sink::head`）を揃え、そのうえで L282 のケースを原典の形で移す。
- この PR では、`ledger/nodes.yaml` で L282 のケースを移植済みに数えず、`tests_not_counted` の理由に #2516 を書いて結ぶ。今の低層の試験（`crates/stream/bundle/tests/graph_mat_value_spec.rs:52-67`）で green に数えて差を隠すことはしない。
- #2516 が足す口は、4.2 節の値の手順の上に積む。この PR の 4.2 節の形は、#2516 の `materialized_value()`（実体化の時点の結合で、そのグラフの値を段へ渡す、`P:scaladsl/Graph.scala:1787-1791`）を足せる形にしておく。

伺ったときに並べた 2 案（記録として残す）：

| 案 | 中身 | 足すもの | 影響 |
|---|---|---|---|
| A：この PR で戻す | 最小の追加で原典の形に戻す | (1) 4.2 節の値の手順。(2) `GraphDsl::materialized_value()`（`M: Clone`）。(3) `Source<Out, Mat>` と `map_materialized_value`、`Source::empty`。(4) `Source::from_graph`（DSL の materializer の上で `GraphDsl` のグラフを走らせる新しい道）。(5) `Sink::head` | 差分が大きく、(3) と (4) は再利用の範囲を超える。凍結が長くなる |
| B：別の issue にする（**採用**） | この PR では 10 件を戻し、11 件目は別の issue で原典の形に戻す | この PR では足さない。台帳で移植済みに数えず、別の issue を結ぶ | 裁定の「11 件とも同じ PR で」を変えた。(2)〜(5) は #2516 で、値の手順の上に積む |

第 1 版の案（`RunnableGraph` の値を 2 回読む）は、outlet を読まないので捨てた（7.1 節）。

### 11.2 未決（段 2 で決める・確かめる）

| # | 点 | 扱い |
|---|---|---|
| U2 | 6〜8 番と 4.2 節の `GraphFragment` は #2499 の採用版に依る | #2499 を凍結の前提に入れる（8.2 節）。採用版の API（`8e0fe18dd` の `TypedFlowStage`・`add_with_attributes` の公開を含む）で 4.2 節の形を照らし直す |
| U5 | （第 2 版）相方の blanket impl の重なり | 閉じた。第 3 版は段を作る口を 1 つの署名にし、blanket impl を使わない（4.3 節） |
| U8 | 凍結の長さ（2 日前後）は見積もり | 凍結の始めの数え直しで見直す |
| U10 | 値の手順の付け替えと消費の規則を Lean に載せる切り出しの形 | 10 節。段 2 で domain に切り出す形を決める |
| U11 | 非同期の callback の取り出しと実行の分かれ目（観点①③）、止めた後の feedback | 試作では、main に `AsyncCallback` が無く確かめられなかった。6B-2 の `AsyncCallback` の統一の後に、公開の経路で作れる止め方を選び、`blueprint_reuse_callbacks.qnt` と MBT で確かめる |
| U12 | DSL の 4 型の閉包に `Send + Sync` を足すか | この PR では足さない（4.1・4.4 節）。`Send + Sync` の利用者の関数から DSL の設計図を捕まえる使い方が要るときに、別に決める |
| U14 | タイマーの登録器と非同期の入力のつなぎ先を実体化の環境で渡す形 | 試作は環境で supervisor だけを確かめた。段 2 で 9.6 節の表の試験で確かめる |
| U13 | pointer 幅の atomic が無い構成（`thumbv6m`） | 試作は `thumbv7em`（pointer 幅の atomic あり）でだけ build した。段 2 は `crate::kernel::sync::{Arc, Weak}` を使い、`thumbv6m` は #243 の導入のときに確かめる |

第 1 版の U1 は Q1 に移した。U3・U4・U6・U7・U9 は 12 節の扱いのとおり閉じた。

## 12. レビューの指摘ごとの扱い

### 12.1 第 1 版へのレビュー（`review.md`）の指摘ごとの扱い

第 2 版で扱ったもの。第 3 版で形を変えたところは、その行の終わりに書いた。

| 指摘（review.md） | 扱い | 根拠と、この版での直し | 直しが足した状態と、要るか |
|---|---|---|---|
| 1. 値付きの `PartialGraph` を写すと値を共有する（U9） | 直した | `8e0fe18dd K:kernel/graph_ops/graph_fragment.rs` の `map_result`・`from_stage` と `bidi_flow.rs` の `from_flows_mat`・`atop_mat` が、組み込みの時点で値を作り結合を呼ぶことを確かめた。原典は値と結合を実体化の時点で作る（`P:impl/PhasedFusingActorMaterializer.scala:532-563`、`P:scaladsl/Graph.scala:1725-1753`）。3 節で境界を「組み込みは記録だけ、実体化で全部作る」に決め、4.2 節で値の式（`MatExpr`）と `ClosedGraph` に替えた。U9 の制約は捨てた。試作で、写した `PartialGraph` を 2 回組み込んでも、2 回実体化しても値を共有しないことを確かめた。第 3 版で、`MatExpr` は `Mat` と値の手順に替えた（12.2 節の 1・2） | 製品：1 回の実体化の値の入れ物（`MatSlots`）。要る。原典も実体化の時点に値の積み上げ（`matValueStack`、`P:impl/PhasedFusingActorMaterializer.scala:532-563`）を持ち、それに当たる。実体化の中だけに置き、設計図には足さない。値の手順は不変の記録で状態ではない |
| 2. GraphMatValueSpec の 11 件目は値を流れから受け取る（U1） | 伺った（Q1）。オーナー裁定で案 B：#2516 に切り出した | 原典 `T:scaladsl/GraphMatValueSpec.scala:276-293` と `P:scaladsl/Graph.scala:1787-1791` を確かめた。代わりの案（値だけを読む）は捨てた。11.1 節に裁定を書いた。この PR では 10 件を戻し、L282 は `ledger/nodes.yaml` で移植済みに数えず、#2516 を結ぶ | この PR では足さない。#2516 で `materialized_value()` の段が実体化ごとに値を 1 つ持つ（原典の `Source.maybe` の約束に当たる） |
| 3. `Clone` でない段を繰り返し組み込む方法 | 直した | `K:kernel/graph_ops/graph_dsl.rs:78-83` と `8e0fe18dd` の `from_stage` が段を移すことを確かめた。`StageRef<G>`（段を 1 度 `Arc` に包む持ち手）を `add`・`add_mat`・`from_stage`・`from_flow_stage` が `impl Into<StageRef<G>>` で受ける形にした（4.2 節）。`impl Into<Arc<G>>` は推論が決まらず通らないことを試作で確かめた | 足さない。`StageRef` は不変の持ち手 |
| 4. TCP などの実行の状態 | 直した | `d2342ce30`・`25cee69c6`・`29b539890`・`61c2164ae`・`b8257167f` の各行を確かめた。6 節に、設計図に残すものと実体化ごとに作るものを行ごとに分けた。受信の TCP は原典どおり 2 回目の実体化を失敗にする（`P:impl/io/TcpStages.scala:544-545`）。shared の KillSwitch は原典どおり共有する | 製品：受信の TCP の「実体化した」印 1 つ。要る。原典の `hasBeenCreated`（`P:impl/io/TcpStages.scala:544-545`）に当たる。ほかの行は、設計図にあった状態を論理か値へ移すだけで、増やさない |
| 5. 公開 API の型の制約（U4・U6） | 一部直し、一部反論 | 直した：4.4 節に置き場所ごとの制約と、`Cell` などで書けなくなる呼び方と、`AtomicUsize` で同じ観察を保つ書き方を書いた。`RetryFlow` の `inner` は DSL と同じ `Fn` だけにした（`K:async_time/retry_flow.rs:25`）。段の値に `Sync` が要ること（`RecoverSource`・`ExpandStage`・`GraphVecSource`・4D）を 4.4・5.2・6 節に書いた。5.3 節に漏れていた `FlowWithContext` の 8 口・`try_extrapolate`・`BatchStage` の 6 口を足した。反論（U6）：`Flow::from_function` の `mat` は `NotUsed` に揃えず、`Mat: Clone` で残す。`mat` は利用者が渡す定数で、原典で定数を返す `mapMaterializedValue(_ => m)`（`P:scaladsl/Flow.scala:169`）も全部の実体化に同じオブジェクトを返す。実体化ごとの値が要るときは `Flow::from_materializer` の中で作れば実体化ごとになる（`TK:tests/from_materialization_spec.rs:49-57` は今もこの形）。ライブラリが作る状態の独立（3 節）には当たらない。`examples/examples/stream/classic/stream_quickstart_sample.rs:111-118` の文字列の値もこの形で通る | 足さない（制約だけ） |
| 6. ファクトリを呼ぶ時期 | 直した | `P:impl/fusing/IteratorSource.scala:44-78`・`T:scaladsl/SourceSpec.scala:595-620`・`P:impl/io/InputStreamSource.scala:51-63`・`P:impl/fusing/Ops.scala:2373-2412` を確かめた。`factoryOncePerRun` を捨て、5.4 節に口ごとの契機と失敗の扱いを書き、Quint を `factoryCallsFollowTriggers` に替えた。`RecoverSource` のファクトリの panic の扱いを書いた | 製品は足さない（呼ぶ時期は今の実装のまま。`RecoverSource` は今の値の反復子をファクトリに替えるだけ）。仕様は契機の数（`factoryTriggers`）を足す。観察のために要る |
| 7. Quint と MBT の漏れ | 直した | 9 節を書き直した：観察を実体化と組み込みの位置で引ける形にし、配線と実体化を分け、出力・組ごとの `IoResultFuture`・共有のカウンターの列で照合する。負の対照を 6 つにし、それぞれ食い違う観察と遷移を決めた。観点①〜③の遷移を足した | 仕様の変数だけ（9.1 節。実体化と組み込みの位置ごとの観察、callback の待ち、再入）。製品の状態ではない。指摘の観察を表すのに要る。48 秒に収まらなければ分ける |
| 書き足し：`FnOnce` の残す 18 件 | 直した | `AsyncTimeChain` の `pub(crate)` の行を外し、`AsyncTimeProbe::invoke` を足した（5.1 節） | 足さない |
| 書き足し：16 と 15 の差 | 直した | 5.1 節に数えた条件を書いた | 足さない |
| 書き足し：io 4 段・Foreach・OnComplete の終わりの扱い、値で持つ 3 段の初期化 | 直した | 4.3 節 | 足さない。`OnCompleteSink` の通知済みの印は今の `CompletionCallback` の `Option::take` を論理へ移すだけ |
| 書き足し：移行の順番のコンパイル可能性、`examples/` と doctest | 直した | 8.2 節（型と実装と直接の呼び出しを同じコミットで移す）、8.3 節の台本に `examples` を足した | 足さない |
| 書き足し：Lean は再設計後に判断 | 直した | 10 節。値の手順の付け替えと消費の規則を Lean 対象に入れる見込みにした | 足さない |
| 書き足し：`spin::Mutex` は試験だけ | 直した | 4.4 節 | 足さない |
| U3（相方のトレイト） | 直した（第 3 版で形を変えた） | 第 2 版は相方のトレイトを足した。第 3 版は相方をやめ、4 つのトレイトの段を作る口を `type Mat` つきの 1 つの署名にした（4.3 節）。`GraphDsl` に値を持つ段を組み込む口（`add_mat`）と、値を捨てても作るときの副作用を起こす道（`add`）は残した（4.2 節） | 足さない。値は今も設計図の中にあり、作る場所を実体化へ移すだけ |
| U7（`failingMap` を 1 つの試験の中で 3 回実体化する推奨） | 反論 | 原典は 3 本の別の試験ケース（`T:scaladsl/FlowSupervisionSpec.scala:40-52`）で、台帳はケースを 1:1 で数える。1 本にまとめるとケースの対応が崩れる。3 本の試験のまま、ファイルの `static` の `LazyLock` で 1 つの設計図を共有する（試験は std なので使える） | 試験だけ（`static` の設計図 1 つ） |
| U2・U5・U8 | U2・U8 は未決のまま。U5 は第 3 版で閉じた（11.2 節） | — | 足さない |
| 軽微：`RunnableGraph` の原典の参照 | 直した | `P:scaladsl/Flow.scala:784,800`（第 1 版は `Graph.scala` と書き誤っていた） | 足さない |
| 軽微：`materialize_with_attrs` の公開範囲、`ExpandStage` の行 | 直した | 4.1 節、4.3 節 | 足さない |

### 12.2 再レビュー（`review-2.md`）の指摘ごとの扱い

第 3 版では、文章の直しではなく、使い捨ての試作と Quint で確かめてから書き直した（`proto.md`）。「試験」は試作の crate の試験で、全部通った。

| 指摘（review-2.md） | 扱い | 確かめた試験と、この版での直し | 直しが足した状態と、要るか |
|---|---|---|---|
| 1. 値の式を写すと同じスロットを 2 度使える、別の builder の値を使える | 直した | `MatExpr` を捨て、`Clone` を持たず builder の id を持つ `Mat<M>` にした（4.2 節）。試験：`v2_cloned_expr_takes_one_slot_twice`（第 2 版で起きる）、`compile_fail` の doctest、`v3_value_from_another_builder_is_rejected`、`v3_nested_partial_embedded_twice_has_its_own_values`。Quint：`consumeOnce` の `[ok]` と `consumeOnceClonedExpr` の `[violation]`（9.1 節） | 製品：値の持ち手の builder の id。要る。別の builder の値を断るのに使う。値のスロットは実体化の中だけ |
| 2. 捨てた枝の変換が走らない、組み立ての閉包を組み込みごとに呼ぶ | 直した | 値の手順を組み込みの順に記録し、実体化で全部を順に実行する。組み立ては `PartialGraph::create` で 1 回（4.2 節）。試験：`v2_discarded_transform_never_runs`、`v3_discarded_transform_runs_before_later_stages_are_created`、`v2_fragment_runs_the_user_block_on_every_embedding`、`v3_partial_graph_runs_the_user_block_once`。Quint：`branchRuns` の `[ok]` と `branchRunsRootOnly` の `[violation]` | 製品：値の手順（不変の記録）。状態ではない |
| 3. TCP の受信の 2 回目は実体化そのものが失敗する、発信は起動まで接続しない | 直した | 段を作る口と `materialize` が `Result` を返す（4.3 節）。所有の印は段を作るときに取り、接続の開始は `pre_start`（6 節）。試験：`v3_incoming_connection_second_materialization_fails_at_once`、`v2_incoming_connection_second_materialization_reports_success`、`v3_outgoing_connection_connects_only_when_started`、`v3_failed_materialization_releases_what_it_made` | 第 2 版で足した受信の印のまま。新しく足さない |
| 4. 共有の持ち手と型つきのポート、`PartialGraph<S>` の番号 | 直した | 持ち手（`StageRef`）の上に型つきの面（`TypedFlow<I, O>`）を置き、形には `Reindex` を求める（4.2 節）。第 4 版で、面は段の関連型から型を決める `TypedFlow<S>` に、`Reindex` はポートを挙げる `Shape` に替えた（12.3 節の 2・4）。試験：`v3_one_typed_handle_embedded_twice_and_used_linearly`、`v3_partial_graph_ports_are_renumbered_on_each_embedding` | 足さない |
| 5. shared の KillSwitch の値と、未起動で捨てたときの登録 | 直した | shared の値は switch そのもの。登録は `pre_start`、解除は論理が持つ guard の `Drop`（6 節）。試験：`v3_shared_switch_is_the_value_of_every_materialization_and_stops_all`、`v3_unstarted_or_unfinished_interpreter_leaves_no_listener`、`v3_switch_stopped_before_start_completes_at_start`、`v2_listener_registered_at_creation_leaks_when_never_started` | 製品：登録の guard（論理の中）。要る。`post_stop` が呼ばれない捨て方でも解除するため |
| 6. 7B-1 の観察の状態と一回きりの組み立て | 直した | `FlattenMergeStage`・`PrefixAndTailStage`・`SubFlowMerge` の観察を実体化の値にする（6 節）。8.3 節の台本に `create_logic<T>` と `create_logics` を足した。試験：`v2_observer_in_blueprint_is_shared_by_runs`、`v3_observer_is_a_value_of_each_run`（7B-1 の段そのものは未マージなので、同じ形の試作の段で確かめた） | 足さない（設計図にあった状態を値へ移す） |
| 7. Quint と MBT で予定の遷移を再生できない | 一部直し、一部残す | 直した：仕様を不変条件ごとに分け、48 秒に収めた（9.1 節）。再生の経路を試作の試験で確かめた（9.3 節）。関数の写しを見分ける捕まえ方を決めた（9.2 節の 3。試験：`mutant_copied_user_function_restarts_the_count`、`mutant_with_plain_arc_capture_is_not_visible`）。再入は `RecoverSource` のファクトリの経路で表す（`compile_fail` の doctest）。`AsyncTimeChain` の再生は testkit の試験に置く。残す：callback の取り出しと実行の分かれ目は、6B-2 の `AsyncCallback` の統一の後に確かめる（11.2 節の U11）。監督の `Restart` の再生は、一般の `Source.fromIterator` が入るまで行わない | 仕様の変数だけ |
| 前回の判定の 5（`MatExpr` の `Send + Sync`） | 直した | 値の手順の関数は `Fn + Send + Sync`。手元の値を捕まえる `FnOnce` の変換は書けなくなることを、仕様上の制限として 4.4 節に書いた | 足さない |
| U6 の反論への判定（「渡された値を実体化ごとに clone する」と書く） | 直した | 5.2 節の `Flow::from_function` の行に、公開の契約として「渡された `mat` を実体化ごとに `clone` する。同じものが要るときは共有の持ち手、別々の値が要るときは `from_materializer`」と書いた | 足さない |
| 3 節の表にない口（ActorRef の source、FlattenMerge ほか、`Sink::from_materializer` の 2 種、`to_mat`・`run_with`、`add_with_detached_inputs`・`build_parts`、`BufferStage`・testkit の probe、圧縮の DSL） | 一部直し | ActorRef の source と 7B-1 の残りを 6 節に足した。`build_parts` は `build(…)?.materialize()` へ移すと 4.2 節に書いた。ほかは 3 節の表の原則（設定は設計図、状態と値は実体化）で、段 2 の凍結の始めの数え直し（8.3 節）で 1 つずつ当てる | 足さない |
| `cargo check --all-targets` は doctest を含まない、`&self + Sync` と `Box<dyn FnMut>` の移行は同じ単位 | 直した | 8.2 節の各コミットの確かめに `cargo test --doc` を足し、段のトレイトと、その段が持つ利用者の関数の型を同じコミットで移すと書いた | 足さない |
| thumbv7em は pointer 幅の atomic がある構成 | 書き足した | 段 2 で `crate::kernel::sync::{Arc, Weak}` を使い、trait object は `Arc::from(Box::new(v) as Box<dyn …>)` で作る。pointer 幅の atomic が無い構成（`thumbv6m`、#243）は別に確かめる（11.2 節の U13） | 足さない |

### 12.3 第 3 版と試作の突き合わせ（`check-v3.md`）の指摘ごとの扱い

設計の指摘 4 件は、どれも試験を先に書き、第 3 版の形で原典と違う観察になる（落ちる）ことを確かめてから直した。試験は `proto-src/tests/review3_items.rs`・`review3_wiring.rs`、doctest は `proto-src/lib.rs`。第 4 版の試作で、統合試験 153 本（第 3 版の 136 本と、足した 10 本、書き直した 2 本を含む）と doctest 8 本が通った。

| 指摘 | 扱い | 第 3 版で落ちた試験・観察 | 第 4 版で通った試験 | 直しが足した状態と、要るか |
|---|---|---|---|---|
| 1. 実体化先の supervisor を段に渡す口が無い | 直した | `v3_supervisor_fixed_in_the_blueprint_registers_in_the_wrong_place`（別の環境で実体化しても元の supervisor に登録する。この試験は第 3 版の形の誤りを期待値にして残す） | `v4_source_registers_in_the_supervisor_of_each_materialization`、`v4_registration_failure_fails_the_materialization_itself`。Quint：`runIsolationOk` の `[ok]` と `runIsolationFixedEnv` の `[violation]`（`registeredInOwnEnv`） | 製品：1 回の実体化の環境（`MaterializationEnv`）。要る。原典も実体化のときの materializer を段に渡す（`P:impl/ActorRefSource.scala:47-71`）。設計図には置かない |
| 2. 線形の段の入出力の型と値の型を保つ口が無い | 直した | `v3_untyped_wrapper_accepts_a_stage_of_another_type`（`i32 -> String` の段が `i32 -> i32` として組み込め、sink に何も届かない） | 型の違う組の `compile_fail` の doctest と、合う組の正の対の doctest。`v4_single_switch_value_is_new_for_each_embedding`、`v4_shared_switch_value_is_the_owner_for_each_embedding`、書き直した `v3_one_typed_handle_embedded_twice_and_used_linearly` と `v3_partial_graph_ports_are_renumbered_on_each_embedding` | 足さない（型の決め方だけ） |
| 3. 同じ `RecoverSource` を本体と回復に渡す経路が無い | 直した | `RecoverSource` を本体の source に渡す `compile_fail` の doctest（第 3 版では型が無い） | `v4_one_blueprint_is_the_stream_and_its_recovery`、`v4_same_blueprint_runs_again_independently`、源の設計図を本体に渡す正の対の doctest | 足さない（`RecoverSource` を中だけの型にし、公開の源の設計図を足す） |
| 4. `PartialGraph` を作るときの配線の検証が無い | 直した | `partial_graph_rejects_a_shape_that_leaves_an_open_port_out` と `connect_rejects_a_port_that_does_not_exist`（どちらも第 3 版の試作で落ちた：前者は `Ok`、後者は無いポートを受け付けた） | 同じ 2 本が第 4 版の試作で通った | 足さない（形のポートの列挙と、集合での照合） |
| 書き足し：共有 KillSwitch と TCP の製品の経路 | 段 2 に残す | — | 9.6 節の表（試験の名前と段） | — |
| 書き足し：1:1 MBT の再生の粒度、`runIsolation` の交互の再生、別の builder の値 | 段 2 に残す | — | 9.6 節の表 | — |
| 書き足し：異常遷移①〜③ | ①③は段 2 に残す（U11）。②は試作の範囲を 9.5 節に書いた | — | 9.6 節の表 | — |
| 書き足し：`build_parts` の呼び手、試験用の setter | 直した | — | 4.2 節（testkit に interpreter を受ける入口、取り消しの方針は実体化の前の属性） | 足さない |
| 書き足し：#2499 の API（`GraphFragment`・`GraphFlow`・`BidiFlow`）と `BidiFlow::coupled` の属性 | 一部直し | — | 4.2 節（`PartialGraph` の上に作る）。`BidiFlow::coupled` が組み立てのときに読む取り消しの方針は、段を作る口の `cx.inherited` から読む側へ移す。各口の移行は凍結の始めの数え直し（8.3 節）で 1 つずつ当てる | 足さない |
| 書き足し：`Shape` の実装の範囲、`PartialGraph` の `S: Clone` | 直した | — | 4.2 節（`Shape` は `Inlet`・`Outlet`・`FlowShape`・`UniformFanOutShape`・`UniformFanInShape`・`BidiShape` と組に実装する。試作は前の 4 つと `()` だけ。`PartialGraph` の `Clone` に `S: Clone` は要らず、`reindex` で新しい形を作る） | 足さない |
| 書き足し：`from_materializer` の呼ぶ時期の差（fraktor は組み立ての閉包の中、原典は `preStart`） | 残す（既存の差） | — | 3 節の表と 5.4 節の行（変えない）。途中の別の段の実体化の失敗で観察が違い得ることは、段 2 で `FromMaterializationSpec` を移すときに見る | 足さない |
| 軽微：`AtomicU64` と thumbv7em、件数の古さ | 直した | — | 製品の builder の id は pointer 幅の atomic か所有者の同一性で作り、回り切っても別の builder を受け付けない形にする（U13）。件数は 4.5 節に突き合わせの時点の数（計 41）を足した | 足さない |
