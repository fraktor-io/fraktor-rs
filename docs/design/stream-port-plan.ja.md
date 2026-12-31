# stream の移植の計画：crate の構造・中心の設計・検証・順（#1842）

[English](stream-port-plan.md) | 日本語

- 状態：計画。製品のコードは書いていない。実装を始める時期は、準備がそろった時点でオーナーに確認する。オーナーの言葉（2026-12-07）は「準備だけですね。stream」「MBT,Quint,Lean,SRS,EARS,Gherkinそろってからかな。」で、この issue でも段1でも製品のコードの実装は始めない。
- 固定の版：原典 Apache Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）、fraktor-rs main `185e492f4`。原典は `git -C ~/Sources/github.com/j5ik2o/pekko show v2.0.0:<path>` で読んだ。以下の原典の `file:line` は、`stream/src/main/scala/org/apache/pekko/stream/` からの相対で書く（別のモジュールはパスを全部書く）。
- 材料：
  - 棚卸し：[stream-inventory-v2.0.0.ja.md](stream-inventory-v2.0.0.ja.md)（台本 `ledger/tools/stream_inventory.py`、台帳同期は #1915 で main へ取り込み済み）。以下「棚卸し」。
  - actor の分け方：`docs/design/issue-931-crate-split.md`、`docs/design/issue-930-actor-dependency-directions.md`、#1760（`fraktor-actor-domain`）。
  - 検証の鎖の試行：#1826（ブランチ `j5ik2o/gulper-2` の `docs/design/srs-ears-gherkin-pilot.md` と `specs/requirements/death_watch/`。main にはまだ無い）。
  - 試作：§6。作業ツリーの中だけで書いて流し、コミットしていない。

## 結論

1. **crate は actor と同じ形にそろえ、domain の crate を足す。** `fraktor-stream-domain`（判定と値。no_std・依存なし）、`fraktor-stream-port`、`fraktor-stream-kernel`、`fraktor-stream-adaptor-std`、`fraktor-stream-adaptor-tokio`、バンドル `fraktor-stream`、`fraktor-stream-testkit`、`fraktor-stream-typed-kernel` である。依存は一方向で、kernel は adaptor を知らない（§1）。crate は中身が入る段で作り、依存の向きの表は段1で、まだ無い crate の名前も含めて入れる（オーナー判断3）。
2. **中心は「1つの島を1つの actor が単一スレッドで回す」形をそのまま写す。** 島の中の GraphInterpreter は接続と stage を添字で持ち、`Arc` もロックも使わない。`Arc` が要るのは島の外から入る口（非同期の callback、`Sink.asPublisher` の仮の publisher、KillSwitch、Hub、キュー）と、島をまたぐ失敗の値だけで、そこでもロックの中から callback を呼ばない（§2）。
3. **島の境目の要求の規約（Publisher・Subscriber・Subscription の形）は、公開の相互運用と切り離して段1から内部に持つ。** 原典の島の境目（`impl/PhasedFusingActorMaterializer.scala:795-829`）と `TestSource`・`TestSink`（`stream-testkit/.../StreamTestKit.scala:1133-1150`）がこの規約の上にあるからである。Reactive Streams の crate との公開の相互運用は決めずに案だけにする（§3.2）。
4. **段の中の利用者の関数の失敗は、既定は原典と同じ `map(f)` の形で、std では panic を捕まえて decider に渡す。** 失敗を `Result` で返す `try_map` などは、既定を変えない拡張として足す（オーナー判断2、§2.3）。
5. **順方向で起こしても、条件は Pekko 互換と原典の Spec の移植である（オーナー 2026-12-07）。** 各段は、その範囲の原典の Spec を先に RED で移し、実装で通す。段の完了は、そのケースが移植されて通ること（か、オーナーが承認した除外）で決まる。SRS・EARS・Gherkin・Quint は原典のケースに結び、移植の代わりにしない（§4.1、§5）。
6. **最初に通す1本は `SourceSpec` の「Single Source must produce element」（`stream-tests/.../scaladsl/SourceSpec.scala:56-64`）。** `request(1)` の後に1件と完了が届くことを見る（要求の前に届かないことは Quint と MBT で見る、§5.1）。その前に、その範囲の SRS・EARS・Gherkin、Quint、MBT の再生、Lean にかける判定、それらを見る検査をそろえる（§5）。
7. **量。** 原典の Spec・Test は 300 ファイル、棚卸しの台本で拾えたケースは 3,044（[棚卸し §1.1](stream-inventory-v2.0.0.ja.md#11-モジュール別集計)）。段1〜12 に 2,673、決めずに案だけ出す Java の DSL・JVM 固有・Reactive Streams の相互運用・TCK に 371 を割り当てた（§5.2）。既存の台本 `ledger_scala_cases.py` が読めない 148 ファイル（1,754 ケース）は「数え未確認」として段ごとに分けて書いた（#1846 で直す）。起動に要る actor の未移植の機能は 4 件（[棚卸し §3.1](stream-inventory-v2.0.0.ja.md#31-機能群ごとの依存fraktor-rs-状態未移植-actor-機能数)）。

---

## 0. 決まったこと

| 決め | 中身 | 出どころ |
|:---|:---|:---|
| crate の形 | actor と同じ形（port・kernel・adaptor-std・adaptor-tokio・バンドル）にそろえ、Lean で証明する判定と値は依存の無い domain の crate に置く案を出す | オーナー 2026-12-07 |
| 判断1 | 案A：`fraktor-stream-domain` を置く。入れるもの・入れないものは §1.2 の線引き | オーナー |
| 判断2 | 案E2：既定の `map` は原典と同じにし、`try_map` などの `Result` の版を拡張として足す。no_std の穴は前例（#730・#737）と違うので、オーナーへの伺いが要る。伺いは stream の実装の開始を伺うときに一緒に出す。それまでは §2.3 に案を「オーナー未承認」として並べ、`docs/pekko-differences.md` は触らない | オーナー |
| 判断3 | 案T1：crate は中身が入る段で作る。`scripts/check_crate_dependencies.py` の依存の向きの表は段1で、まだ無い crate も含めて入れる | オーナー |
| 判断4 | まず L3（`LockCell` を `fraktor-actor-port` へ移す）を調べ、合わなければ L1。調べた結果は §2.15 で、L1 にした（オーナーが了承） | オーナー |
| 実装の入口 | 段ごとに、SRS・EARS・Gherkin、Quint、MBT の再生、Lean にかける判定、それらを見る検査がそろってから実装する | オーナー 2026-12-07（運用担当） |
| 台帳と Quint の結び | 結びを手で書くのは領域ごとの `specs/requirements/<domain>/links.yaml` だけで、`ledger/nodes.yaml` のノードの id とケースの名前が親。`nodes.yaml` には Quint の欄も要約も足さない。要約（どの `.qnt`、結べたケースの数、穴の数）は検証機がその場で計算して、日次の issue と報告に出す。台帳の行の PR は運用担当が Neon の下書きから出し、この文書の PR は台帳を触らない | オーナー（運用担当）、運用担当 |
| 段0 | ケースの数え方の直しは #1846（別の担当）。段0の入口の条件として引く | 運用担当 |
| 互換と Spec の移植 | 順方向で起こしても、条件は Pekko 互換と原典の Spec の移植。SRS・EARS・Gherkin は原典 v2.0.0 の試験と文書が約束する振る舞いから起こし、原典に無い振る舞いを要求にしない。各 EARS に原典の `file:line` を付ける。互換の上の拡張（`try_map` など）は、既定が原典と同じ根拠を付け、拡張と分かる印を付けて別に書く。Gherkin と Quint は原典の Spec の移植の代わりにならない。段の完了は原典のケースが移植されて通ること（か、オーナーが承認した除外）。見積もりは原典のケースの数で出す | オーナー 2026-12-07（運用担当） |

---

## 1. crate の構造

### 1.1 crate と依存の向き

```text
fraktor-stream (バンドル) ──┬──> fraktor-stream-kernel ──┬──> fraktor-stream-domain
                            │                          ├──> fraktor-stream-port
                            │                          ├──> fraktor-actor-kernel ──> (actor の port・domain)
                            │                          └──> fraktor-actor-port
                            ├──> fraktor-stream-adaptor-std ──> fraktor-stream-port
                            ├──> fraktor-stream-adaptor-tokio ──> fraktor-stream-port   (feature "tokio")
                            └──> fraktor-actor (バンドル)
fraktor-stream-testkit ──> fraktor-stream-kernel, fraktor-testkit
fraktor-stream-typed-kernel ──> fraktor-stream-kernel, fraktor-actor-typed-kernel
```

| crate | 本番の依存（fraktor の中） | 環境 | 作る段 |
|:---|:---|:---|:---|
| `fraktor-stream-domain` | なし（外の crate も無し） | no_std | 段1 |
| `fraktor-stream-port` | なし | no_std | 段10（io）。それまで外と話す出力が無い |
| `fraktor-stream-kernel` | stream-domain、stream-port（段10 から）、actor-kernel、actor-port | no_std（alloc） | 段1 |
| `fraktor-stream-adaptor-std` | stream-port | std | 段10 |
| `fraktor-stream-adaptor-tokio` | stream-port | std / tokio | tokio の実装が要る段（段10 の TCP の案による） |
| `fraktor-stream`（バンドル） | stream-kernel、stream-adaptor-std、stream-adaptor-tokio（feature）、stream-port、`fraktor-actor` | 既定 std | 組み立てが要る最初の段（段10） |
| `fraktor-stream-testkit` | stream-kernel、`fraktor-testkit` | std | 段1 |
| `fraktor-stream-typed-kernel` | stream-kernel、`fraktor-actor-typed-kernel` | no_std | 段12 |

- **actor の決まりをそのまま当てる。** kernel は adaptor を知らない。adaptor は port だけを知る。kernel を駆動するのは kernel で、adaptor は入力の port から入る（`issue-931-crate-split.md` の「守る原則」）。stream の kernel は actor の kernel の上に乗るが、actor の adaptor には依存しない。
- **stream-kernel が actor-kernel に依存してよい理由。** 原典の stream は actor の上の層で、materializer は `ActorSystem` の拡張（`SystemMaterializer.scala:41-65`）、島は actor（`impl/fusing/ActorGraphInterpreter.scala:944`）である。typed の計画（`actor-typed-plan.md` §3 の案 B）と同じく、上の層の kernel が下の層の kernel と port に依存する。
- **testkit が `fraktor-testkit` に依存する理由。** 原典の `TestPublisher`・`TestSubscriber` は actor の `TestProbe` の上に作られている（`stream-testkit/.../StreamTestKit.scala:91`、`:404`）。
- **バンドルは段1では作らない。** 段1で利用者が組み立てるのは `fraktor-actor` の std の系と `fraktor-stream-kernel` だけで、つなぐ物が無い。中身の無い crate を置かない（判断3）。

**原典の Spec の置き場。** kernel はバンドルにも testkit にも dev の依存を持てない（`scripts/check_crate_dependencies.py` の `ALLOWED` と `DEV_ONLY`。actor の kernel と同じ決まり）。だから置き場は2つに分ける。

| 置き場 | 移す Spec | 理由 |
|:---|:---|:---|
| `crates/stream/kernel` の試験 | 系を使わない Spec（段2の interpreter の Spec。原典は `GraphInterpreterSpecKit` で actor も materializer も使わない） | no_std の kernel の公開の面だけで回る |
| `crates/stream-testkit/bundle/tests/` | 系と materializer を使う Spec（段1の `SourceSpec` の1件と testkit の Spec、段3以降の大半） | testkit は `fraktor-testkit` を通して std の系（バンドル `fraktor-actor`）を持つ。typed の Spec を `fraktor-testkit-typed/tests/` 直下に置いた前例（`actor-typed-plan.md` §3.3、#1830）と同じ形 |

どちらに置くかは Spec ごとに段の issue で決め、台帳の `rust.test_file` に書く。

### 1.2 domain の crate（判断1：案A）

`fraktor-stream-domain` は `fraktor-actor-domain`（#1760）と同じ作りにする。no_std、`publish = false`、依存なし、利用者に見せない。kernel は判定を呼ぶ殻で、ロック・時間で変わる状態・並行・入出力は kernel に残す。

| domain に入れる判定と値 | 原典 | 試作 |
|:---|:---|:---|
| ポートの状態のビットと、pull・push・complete・fail・cancel の遷移と、「列に積むか」の判定 | `impl/fusing/GraphInterpreter.scala:46-60`（ビット）、`:884-932`（complete・fail・cancel）、`stage/GraphStage.scala:735-752`（pull）、`:872-893`（push） | §6 の Q1 で写して網羅で確かめた |
| 取り出した接続が何の事象か（push・pull・cancel・complete・fail）の判定 | `impl/fusing/GraphInterpreter.scala:646-700` | Q1 |
| 島の境目の要求の数：要求の束 `max(1, size/2)`、束の残りの数え、`requestMore` の `Long.MaxValue` への飽和と、1 未満の要求の拒否 | `impl/fusing/ActorGraphInterpreter.scala:174`、`:209-222`、`:584-594` | 確かめていない |
| 入力のバッファの大きさの検査（2 のべき、初期 ≦ 最大、0 より大） | `ActorMaterializer.scala:259-265`、`impl/fusing/ActorGraphInterpreter.scala:161-162` | 確かめていない |
| 取り消しの戦略の解決（`CompleteStage`・`FailStage`・`PropagateFailure`・`AfterDelay` から、完了か失敗かを決める） | `stage/GraphStage.scala:932-955` | 確かめていない |
| stage の終わりの判定（全ポートが閉じ、keepGoing でない） | `impl/fusing/GraphInterpreter.scala:253`（`shutdownCounter`）、`:836-858` | 確かめていない |
| 監督の指示の型（`Stop`・`Resume`・`Restart`）。decider そのものは利用者の関数なので入れない | `Supervision.scala:20-90` | — |

| domain に入れないもの | 理由 |
|:---|:---|
| イベントの列、chasing、handler の呼び出し | handler は利用者のコードで、可変の状態を持つ |
| 非同期の callback、KillSwitch、Hub、キュー | 並行（スレッドの境目と原子的な操作） |
| actor、タイマー、materializer | 入出力と時間 |
| Attributes の検索 | 利用者が足す属性を `dyn` で持つので、値の判定にならない（判定の部分だけを切り出せるかは段3で見る） |

Lean にかけるのは上の表の「入れる」の行だけで、Charon・Aeneas で crate 全体を訳す（#1760 と同じ）。

### 1.3 kernel の中のモジュール

責務ごとにまとめ、1階層に並べない。1型1ファイル、モジュール名は snake_case、`syn-check` の allow は使わない。ファイルの置き方は actor の kernel と同じ `src/kernel.rs` と `src/kernel/**` にする。`syn-check` の `cfg-std-forbid` は `kernel` のモジュールのパスで対象を決め（`tools/syn-check/src/rules/cfg_std_forbid.rs:33`）、`kernel/sync.rs` だけを除くので、stream の kernel も `kernel/sync.rs` に自分の `Arc`・`Weak` の別名を持ち、ほかのファイルは `alloc::sync::Arc` を直に使わない。src hygiene の kernel の決まり（`scripts/check_src_hygiene.py`）も同じパスで当たる。

| モジュール | 中身 | 原典 |
|:---|:---|:---|
| `shape` | `Inlet`・`Outlet`・`Shape`・`SourceShape`・`FlowShape`・`SinkShape`・`BidiShape`・`FanInShape`・`FanOutShape`・`ClosedShape` | `Shape.scala`、`FanInShape.scala`、`FanOutShape.scala` |
| `graph` | `Graph`、走査の組み立て（`TraversalBuilder`・`Traversal`）、materialized value の演算、`Keep` | `Graph.scala`、`impl/TraversalBuilder.scala`、`scaladsl/Materialization.scala` |
| `stage` | `GraphStage`、`GraphStageLogic`、`InHandler`・`OutHandler`、`AsyncCallback`、タイマー、`StageActor` | `stage/GraphStage.scala` |
| `interpreter` | `GraphInterpreter`、接続、イベントの列、chasing、`GraphInterpreterShell` | `impl/fusing/GraphInterpreter.scala`、`impl/fusing/ActorGraphInterpreter.scala:681-940` |
| `boundary` | 島の境目の内部の規約（Publisher・Subscriber・Subscription の形）、入出力の境目の stage、島の外の publisher（`VirtualPublisher`）と購読の期限 | `impl/fusing/ActorGraphInterpreter.scala:89-620`、`impl/ReactiveStreamsCompliance.scala`、`impl/StreamLayout.scala:131-536`、`impl/StreamSubscriptionTimeout.scala` |
| `materializer` | `Materializer`、`SystemMaterializer`、島の追跡と phase（graph の stage の島、`SinkModulePhase`・`SourceModulePhase`）、`ActorGraphInterpreter`（島の actor）、`MaterializerGuardian` | `Materializer.scala`、`SystemMaterializer.scala`、`impl/PhasedFusingActorMaterializer.scala`、`impl/MaterializerGuardian.scala` |
| `attributes` | `Attributes`、`ActorAttributes`、必須の属性 | `Attributes.scala` |
| `supervision` | decider と既定の decider | `Supervision.scala` |
| `dsl` | `Source`・`Flow`・`Sink`・`RunnableGraph`・`BidiFlow`・`GraphDSL`・`SubFlow` | `scaladsl/` |
| `operators` | stage の実装。`linear`・`fan_in`・`fan_out`・`async_ops`・`timed`・`substream`・`buffer` に分ける | `impl/fusing/Ops.scala`、`impl/fusing/GraphStages.scala`、`scaladsl/Graph.scala` など |
| `control` | `KillSwitch`・`Hub`・`BoundedSourceQueue`・`QueueOfferResult`・`FlowMonitor` | `KillSwitch.scala`、`scaladsl/Hub.scala`、`impl/BoundedSourceQueue.scala`、`impl/QueueSource.scala` |
| `error` | 原典の例外に当たる型 | `StreamDetachedException.scala` など |
| `sync` | stream の閉区間のロック（§2.15） | — |

### 1.4 no_std にできる範囲

| 範囲 | no_std | 理由 |
|:---|:---|:---|
| domain の crate 全体 | できる | 依存なし |
| shape・graph・stage・interpreter・boundary・materializer・attributes・supervision・dsl・operators・control | できる（alloc） | actor の kernel が no_std なので、その上に乗る |
| 利用者の関数の panic を捕まえて decider に渡すこと | std だけ | port の `execution_host().catch` は no_std の既定では捕まえない（`crates/actor/port/src/host.rs:51`、`actor-typed-plan.md` §5.2 の判断3）。§2.3 |
| ファイル・TCP・TLS・`InputStream` の橋渡し・圧縮 | できない（adaptor-std・adaptor-tokio） | OS の入出力。圧縮は no_std の実装もあるが、まず std の adaptor に置く |
| ブロックする変換（`StreamConverters` の同期の pull） | できない | スレッドを止める待ち |

### 1.5 依存の検査

段1で `scripts/check_crate_dependencies.py` に stream の行を入れる（判断3）。まだ無い crate の名前も表に入れ、作られた時点で検査が当たるようにする。今の検査は、`ALLOWED` にある crate が Cargo metadata に無いと違反にする（`scripts/check_crate_dependencies.py` の `is missing from Cargo metadata`）。だから段1では、まだ作らない crate を「予約」として別に持ち、metadata に無いことを許し、作られた後は同じ表で依存を検査する変更も入れる。予約の crate が作られたのに予約のままなら落とす。この変更の負の対照（予約でない crate が欠けたら落ちる、予約の crate が許さない依存を持ったら落ちる）を `scripts/check_crate_dependencies_test.py` に足す。

| crate | 許す依存（fraktor の中） |
|:---|:---|
| `fraktor-stream-domain` | なし（外の crate も、dev も build も無し） |
| `fraktor-stream-port` | なし |
| `fraktor-stream-kernel` | stream-domain、stream-port、actor-kernel、actor-port |
| `fraktor-stream-adaptor-std`・`-tokio` | stream-port |
| `fraktor-stream` | 上のすべてと `fraktor-actor` |
| `fraktor-stream-testkit` | stream-kernel、`fraktor-testkit` |
| `fraktor-stream-typed-kernel` | stream-kernel、`fraktor-actor-typed-kernel` |

kernel の中のファイル間の向き（#930 の ArchUnitRust の規則）は、`shape`・`attributes`・`error`・`sync` を基盤とし、基盤から実行側（interpreter・materializer・dsl・operators）を参照しないことを段1で足す。

### 1.6 再エクスポート

作らない。crate の中のコードと試験は、型を定義の元の crate のパスで名指しする。利用者向けのまとめはリリースの前の別作業で、オーナーが決める。

---

## 2. 中心の設計

### 2.1 GraphStage と GraphStageLogic

原典：`GraphStageWithMaterializedValue`（`stage/GraphStage.scala:56-70`）は shape と `createLogicAndMaterializedValue` を持つ。`GraphStageLogic`（`:550`）はポートごとに handler を持ち（`setHandler`、`:686-730`）、handler を途中で差し替える（`emit`・`read`・`passAlong`、`:1021-1410`）。ポートの操作は `pull`（`:735`）・`push`（`:872`）・`grab`（`:799`）・`complete`（`:910`）・`fail`（`:919`）・`cancel`（`:768-795`）・`completeStage`（`:925`）・`failStage`（`:957`）・`cancelStage`（`:932`）・`setKeepGoing`（`:904`）、開始と終わりは `preStart`（`:1684`）・`postStop`（`:1690`）。

Rust の形：

```rust
pub trait GraphStage: Send + 'static {
  type Shape: Shape;
  type Mat: Send + 'static;
  fn shape(&self) -> &Self::Shape;
  fn create_logic(&self, attributes: &Attributes) -> (StageLogic, Self::Mat);
}

pub struct StageLogic {             // GraphStageLogic に当たる、型を消した入れ物
  state: Box<dyn Any + Send>,       // 利用者の stage の状態
  in_handlers: Vec<Option<Box<dyn InHandler>>>,   // 走っている handler の枠は None
  out_handlers: Vec<Option<Box<dyn OutHandler>>>,
}

pub trait InHandler: Send {
  fn on_push(&mut self, state: &mut dyn Any, cx: &mut StageContext<'_>) -> Result<(), StreamError>;
  fn on_upstream_finish(&mut self, state: &mut dyn Any, cx: &mut StageContext<'_>) -> Result<(), StreamError>;
  fn on_upstream_failure(&mut self, state: &mut dyn Any, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError>;
}
```

- **所有。** interpreter が stage と接続を `Vec` で持ち、添字で引く。handler を呼ぶときは、その handler を枠から取り出し（`Option::take`）、stage の状態と `StageContext`（接続と列と、その stage の handler の表を借りる）を別々に貸す。構造体の別々のフィールドを借りるので、`RefCell` も `Arc` も要らない（試作 Q2）。
- **handler の差し替え。** `setHandler` は枠にすぐ書く。走っている handler が終わったとき、枠が空のままなら元の handler を戻し、埋まっていれば元の handler を捨てる。同じ呼び出しの中の `getHandler` は新しい handler を見る。原典の `complete`（`:910-914`）が `getHandler(out)` で `Emitting` を見分けるのと同じ振る舞いになる（試作 Q2）。
- **型。** 利用者向けの `Source<Out, Mat>` などは型引数つきで、中の stage は型を消して持つ（§2.7）。要素は `Box<dyn Any + Send>` で接続の枠に入り、`grab` で型に戻す。
- **`Send` の制約。** 島は actor の中で動き、actor は `Send` である（`crates/actor/kernel/src/kernel/actor.rs:188`）。だから stage の状態と要素は `Send + 'static` を要る。島の境目を越える要素は actor のメッセージに入り、メッセージは `Send + Sync` を要る（`crates/actor/kernel/src/kernel/message.rs:138`）。要素に `Sync` まで課すかどうかは段3で決める（§2.16 の未確認）。どちらも型の制約で、原典の観察できる振る舞いは変えない。

### 2.2 ポートの状態と GraphInterpreter

原典：接続は `portState` の整数と `slot` を持つ（`impl/fusing/GraphInterpreter.scala:111-123`）。`execute(eventLimit)`（`:491-581`）は列から接続を取り出し、事象を判じて handler を呼ぶ（`processEvent`、`:646-700`）。push と pull の直後の事象は列を通さず追いかける（chasing、`:520-570`、`ChaseLimit` は 16、fuzzing では 0、`:241`）。handler の例外は `NonFatal` で捕まえて `reportStageError`（`:454-475`）から `failStage` へ回す。全 stage が終わると `isCompleted`（`:349`）。

Rust の形：

- ポートの状態の遷移と事象の判定は domain の関数にする（§1.2）。interpreter は判定の結果（新しい状態と、列に積むか）を使うだけにする。
- chasing は写す。push の直後の complete が列に戻る順（`:884-898`）、fail が chasing を止めて列に戻す順（`:900-918`）は観察できる順序なので、最適化として省かない。`ChasingEventsSpec` と `GraphInterpreterPortsSpec`（chasing あり・なしの両方）が見る。
- `eventLimit` と fuzzing（列の並べ替え、`:730-742`）も写す。fuzzing の乱数は試験で種を与えられる形にする。
- `reportStageError` に当たるのは、handler が返した `Err` と、std で捕まえた panic（§2.3）である。ログの水準は `LogLevels` の属性で決まる（`:456-470`）。

### 2.3 段の中の例外（判断2：案E2）

原典：handler の中の例外は `reportStageError` で stage を失敗させる（`impl/fusing/GraphInterpreter.scala:454-475`）。`map` などは利用者の関数の例外を decider に渡し、`Stop`・`Resume`・`Restart` で振る舞いを変える（`impl/fusing/Ops.scala:69-80`）。

| 場面 | 既定（原典と同じ） | 拡張（使わない利用者からは何も変わらない） |
|:---|:---|:---|
| DSL の関数 | `map(f: Fn(T) -> U)` など、原典と同じ形。`f` の panic は、std では port の `execution_host().catch` で捕まえ、原典の例外として decider と `failStage` に渡す | `try_map(f: Fn(T) -> Result<U, E>)` など。`Err` は原典の例外と同じ道（decider）に入る |
| handler | `Result<(), StreamError>` を返す。`Err` は `reportStageError` と同じ道 | — |
| no_std | 既定の `map` の panic は捕まえられず、島の actor の外へ出る | `try_map` などの `Result` の版は no_std でも原典どおり decider に入る |

- **既定が原典と同じことの根拠。** std では `catch` が `catch_unwind` で捕まえる（`crates/actor/port/src/host.rs:51`、std の host は adaptor-std）。`FlowSupervisionSpec`・`InterpreterSupervisionSpec` の「例外を投げる関数」は、既定の `map` に panic する関数を渡して同じ観察を確かめる。段4の受け入れ条件に入れる。
- **拡張を使わない利用者から何も変わらないことの根拠。** `try_*` は新しい名前の関数で、既定の `map` の型も振る舞いも変えない。
**no_std の穴の扱い（オーナー未承認）。** 前例（#730・#737。no_std の配送の panic を環境の違いとした）とは、次の点で違う。前例は配送の panic（系の fatal の道）だったが、これは利用者の関数の失敗で、no_std の host が panic を捕まえないと decider（`Resume`・`Restart`）がまったく効かない。一方で、`Result` の版を使えば no_std でも原典どおりになる。オーナーもこの見立てに同意し、オーナーへの伺いは stream の実装の開始を伺うときに一緒に出す。それまで `docs/pekko-differences.md` は触らない。並べる案は次の2つで、どちらもオーナー未承認である。

| 案 | 中身 | 互換への影響 | 使わない利用者から変わること |
|:---|:---|:---|:---|
| N1（差異表の行の案） | kernel の DSL に既定の `map` などを置く。panic を捕まえない host（no_std の既定の host）では、`map` の中の panic は decider に渡らず、島の actor の外へ巻き戻る。`try_*` の版と、`catch` を実装した host では原典どおり。差異表の区分は「環境の違い（`no_std`。写していないのではない）」とし、#1767 の行と同じく「no_std の host も `catch` を実装すれば原典どおり」と書く | std では無し。no_std では、既定の `map` に渡した関数の panic で、原典の decider の道（`impl/fusing/Ops.scala:69-80`、`impl/fusing/GraphInterpreter.scala:454-475`）を通らない | std の利用者：無し。no_std の利用者：`try_*` を使わない限り、panic で監督が効かない |
| N2 | panic を捕まえる既定の `map` などは std の crate（バンドル `fraktor-stream`）の拡張 trait にだけ置き、kernel の DSL は `try_*` の版だけにする。no_std には panic で監督が効かない API がそもそも無いので、観察できる振る舞いのずれは生まれない。kernel の中で `#[cfg(feature = "std")]` を使えない（`syn-check` の `cfg-std-forbid`）ので、std の crate に分けて置く形になる | 既定の振る舞いのずれは無い。原典の `map(f)` のケースは、std ではバンドルの `map`、no_std では `try_map` で移す | std の利用者：kernel を直に使うと `map` が見えず、バンドルの拡張 trait を使う。no_std の利用者：`map` が無く、`try_map` を使う（コンパイルの時点で分かる） |

N2 は crate の中の DSL を2か所に分けるので、利用者向けのまとめ（再エクスポートを含む、リリース前の別作業）の決め方とも関わる。どちらの案でも、std での既定の振る舞いは原典と同じである。

**失敗の値 `StreamError`。** 原典の失敗は `Throwable` で、同じ例外の実体が複数の下流へ届き（fan-out の `fail`）、島をまたぎ（`OnError`）、試験は同じ実体かを見る（`expectError(ex)`、`StreamTestKit.scala:624`）。Rust では `StreamError` を、`Arc<dyn core::error::Error + Send + Sync>` を包む値型にする。

- 複数の下流と島の境目へ渡すので `Clone + Send + Sync` にする。`Arc` は島（スレッド）をまたぐ値なので、`Arc` の条件に合う。
- 同じ実体かは `Arc::ptr_eq` で見る。原典の型ごとの例外（`StreamDetachedException`、`AbruptTerminationException` など）は、それぞれ `Error` を実装する型にして包む。
- 利用者の失敗の型は `try_*` の `Err` の値をそのまま包む。
- std で捕まえた panic の中身（`Box<dyn Any + Send>`）は `Sync` でも `Clone` でもないので、文字列の中身を読み出した `Error` の型に写して包む。panic の中身の実体そのものは下流へ渡らない。ただし、中身が `StreamError` のときは `Clone + Send + Sync` なので、同じ実体を下流へ渡す（#3834）。原典の試験で、投げた例外の実体を下流で見るケース（`expectError(ex)`）は、`try_*` の `Err` で移す。

### 2.4 非同期の callback

原典：`getAsyncCallback`（`stage/GraphStage.scala:1433`）が返す callback は、materialize の前に届いた事象をため、開始したら順に流す（callback の状態は `Pending`（空の列が `NoPendingEvents`）と `Initialized` の 2 つ、`:520-530` の `ConcurrentAsyncCallbackState` と `:1462-1530` の `ConcurrentAsyncCallback`）。止まったことは callback の状態ではなくロジックの側で持つ。ロジックの `asyncCallbacksInProgress` を `afterPostStop` で null にし（`:1544`、`:1661`）、それより後の `invokeWithFeedback` を失敗させる。`invoke`（`:1507`）は島の actor に `AsyncInput` を送り（`impl/fusing/ActorGraphInterpreter.scala:624`）、actor の中で `runAsyncInput`（`impl/fusing/GraphInterpreter.scala:583-608`）が handler を呼ぶ。`invokeWithFeedback`（`stage/GraphStage.scala:1483`）は、stage が止まった後は失敗した future を返す。

Rust の形：

- `AsyncCallback<T>`（`kernel::stage`）は、ステージが持つ共有の状態への弱い参照だけを持つ。作るのは `StageLogic::async_callback(handler)` と `StageContext::async_callback(handler)` で、インタプリタが preStart の前に開始し（`beforePreStart`、`:1647-1650`）、postStop の後に止める（`afterPostStop`、`:1654-1667`）。手元の handle が弱いので、ステージ自身の handler が handle を持っても `Arc` の循環にならない。
- 届け先は、インタプリタの持ち手で決まる。`ActorGraphInterpreter` に載っていれば、事象は 1 つずつ `AsyncInput` として島の actor の mailbox に入る（`impl/fusing/ActorGraphInterpreter.scala:624-650,695-703`）。actor に載っていなければ、インタプリタの `AsyncInputQueue` にたまり、持ち手が `GraphInterpreter::run_async_inputs` で流す。どちらでも `AsyncCallback` の公開の口は同じになる。
- 開始のときの順は原典の `onStart`（`stage/GraphStage.scala:1467-1478`）と同じにする。ロックの中でためた事象を取り出して状態を `NoPendingEvents` にし、ロックの外で順に島の actor へ送る。送り終えたら、もう一度ロックを取り、その間に新しくたまった事象が無ければ `Initialized` にし、あれば同じことを繰り返す。`Initialized` になるまで、ほかのスレッドの `invoke` は直接送らずにためるので、ためた事象はいつも後の `invoke` より先に mailbox に入る。handler はいつも島の actor の中で、ロックの外で走る（試作 Q3）。この順は `async_callback.qnt` の不変条件にする（§4.2）。
- `invoke_with_feedback` は `AsyncFeedback`（`kernel::stage`）で返す。`AsyncFeedback` は `Future<Output = Result<(), StreamError>>` を実装する no_std の完了の型で、stream 全体で 1 つの完了の型にする（原典の `Future[Done]` に当たる）。止まった後の失敗は `StreamDetachedError`（原典の `StreamDetachedException`）を包んだ `StreamError` の `Err` で返す。actor の kernel の `AskFuture` は、型の付かない `Message` と `AskError` に結びついていて、無関係なエラーの種類が公開の口に漏れるので使わない（オーナー裁定、2026-12-12）。

### 2.5 タイマー

原典：`TimerGraphStageLogic`（`stage/GraphStage.scala:1952-2102`）は timer の鍵ごとに世代の番号（`timerIdGen`、`:1956`）と `Cancellable` を持ち、materializer の scheduler で予約し、届いた知らせを非同期の callback（`:1958-1963`）で受け、番号が今のものでなければ捨てる（`:1966-1980`）。

Rust の形：actor の kernel の `Scheduler::schedule_once`（`crates/actor/kernel/src/kernel/scheduler/scheduler_trait.rs:37`）で予約し、知らせは §2.4 の callback で島の actor へ届ける。鍵から（番号、`Cancellable`）への表は stage の状態の中に持ち、島の外と共有しない。#1226（ReceiveTimeout と FSM のタイマを scheduler の port で予約する形）が先に入れば、同じ道を使う。

### 2.6 ActorGraphInterpreter と島の境目

原典：1つの島は1つの actor（`ActorGraphInterpreter`、`impl/fusing/ActorGraphInterpreter.scala:944`）で回る。actor は `GraphInterpreterShell`（`:681`）を持ち、境目の事象（`OnNext`・`OnComplete`・`OnError`・`OnSubscribe`・`RequestMore`・`Cancel`・`AsyncInput`・`Abort`、`:89-677`）を受けて `runBatch`（`:838-886`）で `execute` を回し、`SyncProcessingLimit`（既定 1000、`:970`）を使い切ったら自分に `Resume`（`:52`）を送って続きを後に回す。島の入口は `BatchingActorInputBoundary`（`:153-260`）、出口は `ActorOutputBoundary`（`:426-620`）で、どちらも Reactive Streams の `Subscriber`・`Publisher` の形で隣の島とつながる。

Rust の形：

- 島の actor は actor の kernel の `Actor`（`actor.rs:188-232`）を実装する。`receive` で境目の事象を受け、shell の `run_batch` を呼ぶ。`Resume` は自分への `tell` にする。
- 境目の規約（`Publisher::subscribe`、`Subscriber::on_subscribe`・`on_next`・`on_error`・`on_complete`、`Subscription::request`・`cancel`）は、kernel の `boundary` に内部の trait として置く。原典の規則の検査（`impl/ReactiveStreamsCompliance.scala`、要素が null でない、要求が 1 以上）もここに写す。null は `Option::None` に当たり、型で起こり得ない検査は型で済ませる。
- 内部の trait の実装は島の actor への `tell` で、ロックを使わない。
- 段1はこの規約を内部で持つだけで、外の Reactive Streams の crate とは相互運用しない（§3.2）。
- **島の外の publisher と subscriber。** `Sink.asPublisher(false)` は graph の stage ではなく `SinkModule` で（`impl/Sinks.scala:88-109` の `PublisherSink`）、materialize で `VirtualPublisher`（`impl/StreamLayout.scala:473`）を作って利用者に返す。島の出口の publisher は、島がそろったときに `SinkModulePhase.takePublisher`（`impl/PhasedFusingActorMaterializer.scala:931-962`）でこの仮の publisher に登録される。利用者のスレッドの `subscribe` と、島の側の登録は、どちらが先でも同じ結果になる（原典は `AtomicReference` の状態の機械）。さらに `StreamSubscriptionTimeout`（`impl/Sinks.scala:99-103`）で、期限までに購読されなければ打ち切る。`TestSink.probe` も `SinkModule`（`stream-testkit/.../StreamTestKit.scala:1143-1150`）で、同じ phase を通る。だから段1は、graph の stage の島に加えて、module の phase（`SinkModulePhase`、`SourceModulePhase`、`:899-962`）と、スレッドをまたぐ仮の publisher の状態の機械を写す。仮の publisher の状態は `Arc` と stream の閉区間のロックで持ち、登録と購読の知らせはロックの外で送る。

### 2.7 materializer と materialized value

原典：`PhasedFusingActorMaterializer.materialize`（`impl/PhasedFusingActorMaterializer.scala:475-686`）は、グラフの組み立て（`impl/TraversalBuilder.scala:458` の `TraversalBuilder`、`:824` の `LinearTraversalBuilder`）が作った `Traversal`（`:51-203`）を前から読み、島に入る（`EnterIsland`、`:198`）たびに phase を切り替え（`IslandTracking.enterIsland`、`:241-258`）、stage を作ってポートを割り当て（`GraphStageIsland`、`:722-895`）、島が揃ったら shell を actor に渡す（`onIslandReady`、`:829`）。materialized value は `Traversal` の中の演算（`Pop`・`PushNotUsed`・`Transform`・`Compose`、`impl/TraversalBuilder.scala:153-185`）でスタックの上で組み立てる。`Keep.left`・`right`・`both`・`none`（`scaladsl/Materialization.scala:23-32`）はその合成の関数である。

Rust の形：

- 利用者向けの `Source<Out, Mat>`・`Flow<In, Out, Mat>`・`Sink<In, Mat>` は型引数を持ち、`via_mat(flow, combine: fn(L, R) -> M)` などで型のついた合成を受ける。
- 中の `Traversal` は型を消し、materialized value を `Box<dyn Any + Send>` のスタックで運ぶ。`Transform` と `Compose` は、DSL が型を知っている所（`via_mat` などの呼び出し）で、型のついた関数を「消した値を受けて型に戻し、関数を呼び、結果をまた消す」閉包に包んで持つ。たとえば `combine: fn(i32, String) -> usize` は、スタックの2つの値を `i32` と `String` に戻してから呼ばれる。型に戻すのはこの包む閉包の中と、`run` が最後の値を利用者の `Mat` に戻す所だけにする。原典が `Any` のスタックを使うのと同じ形で、戻す型は外の型引数が決めるので、型の誤りは起こり得ない（戻せなければ内部の誤りとして panic にする）。
- `SystemMaterializer` は actor の拡張（`register_extension`、`crates/actor/kernel/src/kernel/actor_system/actor_system_value.rs:595`）で、`MaterializerGuardian` を `system_actor_of`（`actor_system_guardians.rs:103`）で作る。原典はこの guardian を internal dispatcher で動かす（`SystemMaterializer.scala:65-71`）。fraktor に internal dispatcher はまだ無い（#256）。

### 2.8 fusing と非同期の境界

原典：`async` は属性 `AsyncBoundary`（`Attributes.scala:449`）を足すだけで、組み立ての側が `attributes.isAsync`（`:86`）を見て島を切る（`impl/TraversalBuilder.scala:479`、`:857`）。島の中は1つの interpreter に融合され、島どうしは §2.6 の境目でつながる。

Rust の形：同じく、`async` は属性で、組み立てが島を切る。島の中は1つの actor・1つのスレッドで、`Send` の要る所は島の境目と callback だけである。

### 2.9 背圧（要求の数え方）

| 所 | 原典 | 数え方 | Rust |
|:---|:---|:---|:---|
| 島の中の接続 | `stage/GraphStage.scala:735-752`、`:872-893` | 要求は高々1。pull の後にだけ push でき、2度の pull と、pull の前の push は失敗（`IllegalArgumentException`） | domain の遷移の判定。失敗は panic（原典の回復不能な例外に当たる）。試作 Q1 で網羅を確かめた |
| 島の入口 | `impl/fusing/ActorGraphInterpreter.scala:153-300` | バッファは 2 のべき。購読したときにバッファ全体の `size` 件を先に要求し（`:298`）、その後は `max(1, size/2)` 件を取り出すたびに同じ数を補う（`:174`、`:209-222`）。あふれたら `Input buffer overrun` | domain の数え方と、kernel のリングバッファ |
| 島の出口 | `:584-594` | 下流の要求を足し、`Long` があふれたら `Long.MaxValue` で止める（規則 3.17）。1 未満の要求は取り消しと失敗 | domain。`i64` で飽和させる |
| 既定の大きさ | `reference.conf:16-18`（`initial-input-buffer-size = 4`、`max-input-buffer-size = 16`） | 属性 `InputBuffer`（`Attributes.scala:445`） | 同じ既定値 |

### 2.10 Attributes

原典：`Attributes` は属性の列で、`get`（`Attributes.scala:126-153`、いちばん内側の値）と `getFirst`（`:331-344`）と `mandatoryAttribute`（`:153`）で引く。必須の属性（`InputBuffer`・`CancellationStrategy`・`SupervisionStrategy`・`Dispatcher`・`SyncProcessingLimit` など、`:445-978`）は materializer の既定から必ず入る。利用者は自分の属性を足せる。

Rust の形：`Attributes` は `Vec<AttributeEntry>` の値型で、`Clone` で写す。組み込みの属性は列挙型、利用者の属性は `Box<dyn Attribute>`（`Any` で型を引く）にする。decider は複数の島（複数のスレッド）から使うので `Arc<dyn Fn(&StreamError) -> Directive + Send + Sync>` にする。スレッドの境目なので `Arc` の条件に合う。

### 2.11 監督

原典：`Supervision.Directive` は `Stop`・`Resume`・`Restart`（`Supervision.scala:20-90`）、`Decider` は例外から指示への関数で、既定は `stoppingDecider`。属性 `SupervisionStrategy`（`Attributes.scala:831`）で stage ごとに変えられ、stage が自分で decider を読む（`impl/fusing/Ops.scala:69-80` ほか）。

Rust の形：指示の型は domain に置き、decider は §2.10 の `Arc` の関数にする。`Restart` で stage の状態を作り直すのは stage の側の仕事で、原典と同じく stage ごとに書く。

### 2.12 KillSwitch

原典：`UniqueKillSwitch`（`KillSwitch.scala:216-233`）は1つの promise、`SharedKillSwitch`（`:257-321`）は聞き手の一覧を持つ `TerminationSignal`（`:167-210`）で、`shutdown` と `abort` で各 stage に知らせる。stage は `KillableGraphStageLogic`（`:65-81`）で、知らせを非同期の callback で受ける。

Rust の形：switch は `Arc` の共有の状態（スレッドの境目）。`shutdown`・`abort` は、ロックの中で状態を終わりにして聞き手の一覧を取り出し、ロックの外で各聞き手の callback を呼ぶ（`lock-callback` の決まり）。聞き手の登録と外しは stage の `pre_start`・`post_stop` で行う。

### 2.13 Hub

原典：`MergeHub`（`scaladsl/Hub.scala:189`）、`BroadcastHub`（`:540`）、`PartitionHub`（`:1003`）は、原子的な参照の上の状態と、生産者・消費者ごとの非同期の callback で動く。

Rust の形：`BroadcastHub` は Pekko と同じく、非同期の callback をやり取りする 2 種類の stage で作る。車輪（wheel）と先頭の位置はハブの stage だけが持ち、共有するのは登録の一覧とハブの終わり方、消費者が読む環状バッファだけである（`crates/stream/kernel/specs/impl/broadcast_hub_internals_impl.qnt`）。`MergeHub` も同じく 2 種類の stage で作る。登録と要素は 1 つのキューを通り、共有するのはそのキューとハブの終わり方だけである（`crates/stream/kernel/specs/impl/merge_hub_internals_impl.qnt`）。`PartitionHub` は `BroadcastHub` と同じ形で、消費者ごとに 1 つのキューから読む点だけが違う。共有するのは登録の一覧とハブの終わり方、そのキューである（`crates/stream/kernel/specs/impl/partition_hub_impl.qnt`）。

### 2.14 SubFlow

原典：`groupBy`（`impl/fusing/StreamOfStreams.scala:385`）・`splitWhen`・`splitAfter`（`:579-775`）は、子の流れを `SubSource`（`:895`）と `SubSink`（`:806`）でつなぎ、子を同じ actor の中の別の shell として materialize する（`subFusingMaterializer`、`stage/GraphStage.scala:639`、`impl/fusing/ActorGraphInterpreter.scala:980-1001` の `registerShell`）。`SubSink` の状態（`:777-805`）は materialize の前に来た命令をためる。

Rust の形：島の actor は shell の `Vec` を持ち、子の shell は actor の中で足す（`Arc` を使わない）。`SubSink` の materialize の前の命令は、§2.4 の callback と同じ形でためる。

### 2.15 ロック（判断4：L3 を調べて L1）

**L3（`LockCell` を `fraktor-actor-port` へ移し、actor と stream で使う）は採らない。** 理由は2つある。

1.（#1286、ロックの再入を構造で防ぐ）が進行中で、`LockCell` の利用を足す段の PR（#1741・#1838）が開いている。`LockCell` を使うファイルは 49 あり（main `185e492f4`）、定義を移すとそれぞれの段の PR と競合する。
2. port は実行環境の能力の trait と、その契約の型の置き場である（`issue-931-crate-split.md` §1.3）。`LockCell` は不変条件 I16 を持つ kernel の実装で、`syn-check` の `lock-callback` が `RawLock` の `lock`・`try_lock` の本体を外すのも、この I16 と `kernel/sync/lock_cell.rs` を根拠にオーナーが許したものである（`tools/syn-check/notes/lock-callback.md` の「対象外にする本体」）。

**L1 にする。** stream の kernel は `sync` モジュールに自分の閉区間のロックを持つ。土台は actor の port の `LockFactory`・`RawLock`（`crates/actor/port/src/sync.rs`）で、actor の kernel には手を入れない。

`lock-callback` が stream のロックにも当たることは、次の3つで確かめる。

- **型の名前と形を同じにする。** stream のロックの型も `LockCell` という名前にし、区間を閉包で渡す `with` を持たせる。規則は `with` に渡した閉包の本体を区間とみなし（`notes/lock-callback.md` の「`with` の区間の中で呼ぶ引数の閉包」）、`Clone` の判定で `LockCell` を値で持つ入れ物に数える（`tools/syn-check/src/rules/lock_callback/fn_context.rs:123-140`）。名前と形をそろえれば、同じ判定がそのまま当たる。
- **検査の対象に入ることを確かめる。** CI の `syn checker` は `crates/*/` をすべて回る（`.github/workflows/ci.yml` の `for dir in crates/*/`）。`scripts/check_pr.sh` は変えた crate を回す。段1の PR で、新しい crate が両方の一覧に入ることを、検査の出力の行で示す。
- **負の対照。** 段1の PR で、stream の `LockCell::with` の区間の中で引数の閉包を呼ぶ写しを置くと `syn checker` が落ちることを、手元の流しの出力で示してから写しを消す（検証のための PR は作らない）。

### 2.16 試作で確かめた点と、確かめていない点

| 点 | 結果 | 根拠 |
|:---|:---|:---|
| ポートの状態の遷移を純粋な関数に写せること、pull の前の push と2度の pull と閉じたポートへの操作を退けること | 確かめた | §6 の Q1（`domain_rejects_protocol_errors`、`domain_push_needs_pull_exhaustive`） |
| interpreter が stage と接続を添字で持ち、handler に状態と文脈を別々に貸せること（`RefCell`・`Arc` なし） | 確かめた | §6 の Q2 |
| handler が自分の handler を差し替えられ、同じ呼び出しの中で新しい handler が見えること（`emit` の形） | 確かめた | §6 の Q2 |
| 要求の前に何も流れず、最後の要素の後に完了が届く順 | 確かめた（chasing を除いた試作の中で） | §6 の Q2 |
| 非同期の callback がスレッドの境目を越え、handler をロックの外で走らせられること | 確かめた | §6 の Q3 |
| chasing を入れたときの順序が原典と同じこと | 確かめていない | 段2で `ChasingEventsSpec`・`GraphInterpreterPortsSpec` を RED で移して確かめる |
| 要素に `Sync` を課さずに島の境目を越えられるか（actor の `Message` は `Send + Sync`） | 確かめていない | 段3。課さないなら、境目のメッセージに要素を `Send` だけの入れ物で包む形を試す |
| 型を消した materialized value のスタックで、`Keep` の合成と `mapMaterializedValue` が原典の順になること | 確かめていない | 段3の `GraphMatValueSpec`・`TraversalBuilderSpec` |
| std の `catch` で利用者の関数の panic を decider に渡し、`Resume` で次の要素へ進めること | 確かめていない | 段4の `FlowSupervisionSpec` |
| `PartitionHub` の共有のキューで、観察できる順序が原典の CAS と変わらないこと | 知らせのあらゆる順序をモデルにし、run を実際の stage で再生する | `crates/stream/kernel/specs/impl/partition_hub_impl.qnt` |

---

## 3. 判断点

### 3.1 決まった判断

§0 の判断1〜4 のとおり。どれも Pekko v2.0.0 の観察できる振る舞いを変えない（判断2 の no_std の穴は §2.3 のとおりオーナーへ戻している）。

### 3.2 決めずに案だけ出すもの（除外はオーナーへの伺い）

ケースごとの目的・Rust で達成している根拠・代わりの試験は、[棚卸し §4](stream-inventory-v2.0.0.ja.md#4-jvmscala-固有の候補の一覧伺いの材料除外の是非は決めない) の表を元にする。ここでは束ごとの案だけを書く。除外にするかどうかは、オーナー承認経由でオーナーに伺う。この文書と段の issue では外さない。

| 束（ファイル・ケース） | 守る目的 | 案 | Rust での根拠と、穴が残るときの代わり |
|:---|:---|:---|:---|
| Java の DSL の試験（34・314。`stream-tests/src/test/java`、`stream-typed/src/test/java`） | `scaladsl` と同じ意味が Java の API から届くこと | 案J1：「設計で畳む」（actor-testkit-typed の Java の試験の前例。2026-12-06 にオーナーが承認、`ledger/nodes.yaml` の `ActorTestKitApiTest` などの `excluded`）。畳み先は `scaladsl` の同じケース。案J2：Java 固有の型（`CompletionStage`・`Optional`・`japi.function`）の写しを持つケースだけを Rust の型の試験で移す | DSL は1つなので、振る舞いは `scaladsl` のケースが見る。コンパイルだけを見る5ファイル（`@Test` 0）は、型の境界の組み合わせを `trybuild` のコンパイル通過で見る案 |
| Reactive Streams の公開の相互運用（5・8：`PublisherSinkSpec`・`SubscriberSinkSpec`・`SubscriberSourceSpec`・`SourceFromPublisherSpec`・`FlowPublisherSinkSpec`） | 外の `Publisher`・`Subscriber` と流れをつなげること | 案R1：§2.6 の内部の規約を公開の trait にし、`Sink::as_publisher` などを写す（既定は原典と同じ。使わない利用者から何も変わらない）。案R2：公開の相互運用は `futures::Stream`・`Sink` との変換を拡張として足し、原典の5ファイルは R1 の範囲で移す | 段1の `Sink.asPublisher` は内部の規約で足りる。外の crate との相互運用は拡張で、既定を変えない |
| Reactive Streams の TCK（24・0。継承のケースで、静的には 0） | 規則 1.x〜4.x（要求の積算、取り消しの後に送らない、終わりは1回、同期の再入の上限）に従うこと | 案T1：TCK の規則ごとに Quint の不変条件と Rust の試験に写す（§4.2 の `boundary_demand.qnt`）。案T2：外す（目的を Quint と境目の試験で達成している根拠を付けて伺う） | JVM の `reactive-streams-tck` は Rust で流せない。代わりは規則ごとの試験。ケースの数は `reactive-streams-tck` 1.0.4 の版を読んで数える（[棚卸し §5.2 の 1](stream-inventory-v2.0.0.ja.md#52-未確認点)） |
| JVM 固有（8・49：`DslConsistencySpec`・`DslFactoriesConsistencySpec`（反射）、`SinkAsJavaStreamSpec`・`StreamConvertersSpec`（`java.util.stream`）、`SourceLocationAttributeSpec`、`StreamAttributeDocSpec`、`TLSUtilsSpec`、`ForComprehensionsCompileSpec`） | 反射での DSL の網羅、Java の Stream との橋渡し、ラムダの位置、文書の例 | 案X1：目的ごとに Rust の手段（`Iterator` との橋渡し、DSL の網羅は手書きの一覧の試験）で移す。案X2：目的を Rust で達成している根拠を付けて外す | [棚卸し §4](stream-inventory-v2.0.0.ja.md#4-jvmscala-固有の候補の一覧伺いの材料除外の是非は決めない) の行ごとの根拠を使う |
| io（段10の 27・291 のうち TLS 85、TCP 31、ファイル 22、`InputStream`・`OutputStream` 47、圧縮 56） | OS の入出力との橋渡し | 外さずに段10で std・tokio の adaptor に移す案を既定にする。TLS は原典が JDK の `SSLEngine` に強く依存するので、`rustls` などで同じ観察を得られるかを段10の前に試す | `TlsEngineSelectionSpec` の2件（JVM のシステムプロパティ）だけは X1・X2 の扱い |
| `InstrumentationPointsSpec`（1。段2に数えた） | OpenTelemetry の Java agent が `processPush` の名前を見つけられること | 案：`tracing` の span で push の境目を見る試験に置き換える | JVM のバイトコードの計装は Rust に無い |

---

## 4. 検証の方針

### 4.1 鎖と順

オーナーの決め（2026-12-07）で、実装の前に段ごとに次をそろえる。actor はコードから要求へさかのぼったが、stream は原典 v2.0.0 の試験と文書が約束する振る舞いから順方向に起こす。順方向でも、条件は Pekko 互換と原典の Spec の移植である（オーナー 2026-12-07「StreamはSRSから順方向で進めてるとしてもPekko互換であること、PekkoのSpecを移植することが条件」）。

- 要求は原典の試験と文書が約束する振る舞いから起こし、原典に無い振る舞いを要求にしない。各 EARS に原典の `file:line` を付ける。
- 互換の上の拡張（`try_map` など）の要求は、既定が原典と同じ根拠を付け、拡張と分かる印（EARS の `optional` の定型など、試行の決めに合わせる）を付けて別に書く。
- 親は台帳 `ledger/nodes.yaml` の stream の原典のケースの行で、EARS・Gherkin・Quint はそこに結ぶ。Gherkin と Quint は原典の Spec の移植の代わりにならない。

1. **SRS・EARS・Gherkin。** 置き場と書き方は試行（#1826）に合わせる：`specs/requirements/<domain>/` に `srs.yaml`・`ears.yaml`・`scenarios.feature`・`links.yaml`・`pekko-snapshot.json`。領域の名前は `.qnt` の名前と同じにする。EARS は1文1要求に分ける。順方向で起こしたものも、人が原典と照合するまでは未承認として扱う。状態の名前と `reviewed` への切り替え（人だけが行う）は試行の決めに合わせる。
2. **Quint。** `.qnt` は原典のコードと試験だけを読んで書く。不変条件と遷移を、`links.yaml` を通して台帳の原典のケースに結ぶ。
3. **MBT の再生。** `.qnt` と Rust の再生は 1:1。負の対照（壊した版を再生が退ける）を同じ PR に入れる。
4. **Lean。** domain の crate の判定（§1.2 の「入れる」の行）を Charon・Aeneas で訳し、証明する。
5. **そろったことを見る検査。** §4.6。

### 4.2 `.qnt` の割り当てと不変条件の候補

置き場は `crates/stream/kernel/specs/`。

| `.qnt` | 書くこと | 不変条件の候補 | 原典 | 段 |
|:---|:---|:---|:---|:---|
| `port_protocol.qnt` | 1つの接続の pull・push・complete・fail・cancel と、事象の届く順 | pull の前に push が届かない。要求は高々1。cancel の後に push が届かない。complete の前の push は complete より先に届く。fail の前の push は失敗より先に届く（`impl/fusing/GraphInterpreter.scala:683-692`）。終わりの知らせは1回だけ | `impl/fusing/GraphInterpreter.scala:46-60`、`:646-700`、`:884-932`、`stage/GraphStage.scala:735-893` | 段1 |
| `stage_lifecycle.qnt` | stage の `preStart`・`postStop`・`completeStage`・`failStage`・`cancelStage`・keepGoing | `preStart` は1回で最初、`postStop` は1回で最後。全ポートが閉じて keepGoing でなければ止まる。`completeStage` は入力を取り消し出力を完了する | `stage/GraphStage.scala:904-1000`、`impl/fusing/GraphInterpreter.scala:752-866` | 段1（最初の1本の範囲）、段2で広げる |
| `virtual_publisher.qnt` | `Sink.asPublisher` の仮の publisher：利用者の購読と、島の出口の登録の順、購読の期限 | どちらが先でも購読者は1回だけ `on_subscribe` を受ける。2人目の購読者は拒まれる。期限の後の購読は失敗を受ける | `impl/StreamLayout.scala:473-536`、`impl/Sinks.scala:88-109`、`impl/StreamSubscriptionTimeout.scala` | 段1 |
| `boundary_demand.qnt` | 島の境目の要求の数、入力のバッファ、`Long.MaxValue` の飽和 | バッファはあふれない。要求の合計は届いた数とバッファの空きを超えない。飽和の後も要求は減らない。取り消しの後に `on_next` を送らない | `impl/fusing/ActorGraphInterpreter.scala:153-260`、`:426-620`、`impl/ReactiveStreamsCompliance.scala` | 段1 |
| `async_callback.qnt` | materialize の前にためた事象と、開始・止まった後 | 送る順：ためた事象は開始の後に、ためた順で1回ずつ島の actor の mailbox に入り、開始の途中にほかのスレッドが送った事象より先に入る。handler を呼ぶこと：stage が止まった後に処理する事象は handler に届かない（`impl/fusing/GraphInterpreter.scala:584`）。届かなかった事象の `invoke_with_feedback` は `StreamDetachedException` に当たる `Err` で終わる（`stage/GraphStage.scala:1483-1506`） | `stage/GraphStage.scala:1433-1530` | 段6 |
| `stage_timers.qnt` | 世代の番号つきのタイマー | 取り消したタイマーと古い世代の知らせは `onTimer` に届かない | `stage/GraphStage.scala:1952-2102` | 段6 |
| `supervision.qnt` | decider の指示ごとの stage の振る舞い | `Resume` は失敗した要素を捨てて次の要求に進む。`Restart` は状態を作り直す。`Stop` は stage を失敗させる | `impl/fusing/Ops.scala:69-260`、`Supervision.scala` | 段4 |
| `materialization.qnt` | 走査と島の切り方、materialized value の合成 | 島の数は `async` の数で決まる。`Keep` の合成の順が組み立ての順と同じ | `impl/TraversalBuilder.scala`、`impl/PhasedFusingActorMaterializer.scala:175-430` | 段3 |
| `kill_switch.qnt`・`hub.qnt`・`substream.qnt`・`bounded_queue.qnt` | それぞれの段の状態の機械 | 段ごとに起こす | §2.12〜2.14 | 段7・段8 |

`.qnt` の無い振る舞いでも、状態や順序に関わらないもの（演算子の値の計算など）は受け持ちの `.qnt` に書く（オーナー 2026-12-07「Quintにはすべての仕様が記述されていないといけません」）。演算子の束ごとに `linear_operators.qnt` などを段4で起こす。

### 4.3 MBT の再生の形

- 再生は `crates/stream/kernel/tests/<qnt 名>_mbt_test.rs`。actor の kernel と同じく `itf` と `quint-connect` を dev の依存にする。
- 島の中の再生は actor の系を使わず、`GraphInterpreterSpecKit`（`stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:253-460`）に当たる試験の道具で interpreter を `execute` で1歩ずつ回す。原典の interpreter の試験も actor も materializer も使わない（`NoMaterializer`、`:43-84`）。no_std の kernel の公開する面がこれで決まる：stage の組み立て、接続、`execute(event_limit)`、上流と下流の試験用の境目の stage。
- 登録は1件1ファイル（`ledger/mbt-targets/<ID>.json`、`mbt-replays/<再生 ID>.json`、`quint-verify/<qnt 名>.json`）。

### 4.4 台帳への載せ方

- 原典のケースの親は `ledger/nodes.yaml` のノード（原典のファイルのパスが id）とケースの名前である。stream のノードは最初から台帳に載せる（運用担当が Neon の下書きから出す PR。v1.7.1 から作った 290 行に、v2.0.0 で足された 15 行とケースの数の同期を入れる）。
- Quint への結びを手で書くのは、領域ごとの `specs/requirements/<domain>/links.yaml` だけにする（オーナーの決め）。`links.yaml` の `source_cases` が（ノードの id、ケースの名前）で原典のケースを名指しし、シナリオを通して EARS と `.qnt` の不変条件・遷移・run に結ぶ。ケースの名前を requirements の側で書き直さない（試行 §3）。
- `ledger/nodes.yaml` には Quint の欄も要約も足さない。要約（どの `.qnt`、結べたケースの数、穴の数）は検証機が `links.yaml` と `nodes.yaml` からその場で計算して、日次の issue と報告に出す。
- 1つの Spec が複数の `.qnt` にまたがるとき（例：`GraphInterpreterSpec` は `port_protocol.qnt` と `stage_lifecycle.qnt`）は、ケースごとに受け持つ領域の `links.yaml` が結ぶ。ほかの領域が受け持つケースは `other_domain` で指す。
- 数え方はオーナーの決め（2026-12-06）のとおり。原典との差を観測するケースと `#[ignore]` の残るケースは移植済みに数えず、そういうケースのあるノードは green にしない。

### 4.5 Lean にかけるもの・かけないもの

| かける | かけない（理由） |
|:---|:---|
| ポートの状態の遷移と事象の判定（「pull の前に push できない」「cancel の後は push の事象にならない」を定理にする） | interpreter の列と chasing（可変の状態。Quint と MBT で見る） |
| 要求の束と飽和の計算（「飽和の後も要求は減らない」「最初の要求はバッファの大きさ」「補う束の大きさは 1 以上で `max(1, size/2)` 以下」） | 非同期の callback・KillSwitch・Hub（並行。Quint で見る） |
| バッファの大きさの検査、取り消しの戦略の解決、stage の終わりの判定 | actor・タイマー・入出力（時間と外の世界） |

### 4.6 そろったことを見る検査

| 検査 | 検証機・CI | 見ること |
|:---|:---|:---|
| 要求の鎖 | `tools/requirements-trace/requirements_trace.py`（#1826）の `Requirements trace (changed)` と毎日の定時 | EARS の定型、シナリオと EARS と Quint の記号の結び、原典のケースがどれかに結ばれていること、EARS ごとの負の対照 |
| Quint | 必須の `Fraktor CI Gate` の `quint (specs)`（`scripts/quint-check-specs.sh`）と `Quint Verify Gate`（`quint-verify/<qnt 名>.json` の登録） | 型、run、不変条件 |
| MBT | `check` の `cargo test`、`scripts/quint_run_fixtures.py --check` | 再生と負の対照 |
| Lean | `.github/workflows/lean-verify.yml` の job「Lean proofs」（必須ではない。Charon・Aeneas で訳し、`tools/lean/` の証明を `lake build` で流し、失敗と `sorry` の残りで落ちる）。stream の domain の crate を対象に足すのは段1 | domain の crate の定理。Quint の不変条件と Lean の定理の対応表はまだ無い（`docs/design/verification-chain.md` の表） |
| 台帳 | `ledger/tools/ledger_node_check.py`、`report_ledger_1to1.py` | ケースの数と移植の状態 |
| 依存の向き | `scripts/check_crate_dependencies.py`、#930 の ArchUnitRust | §1.5 |

段の入口と完了で見るものを分ける。対象のコードは段の中で初めて書くので、コードに対する再生と証明は入口には置けない。

- **入口**：その段の領域の SRS・EARS・Gherkin、`.qnt`（`quint (specs)` と `Quint Verify Gate` が緑）、`links.yaml` の結び（`requirements_trace.py` の穴が issue つきの GAP だけ）、MBT の再生の形（再生の登録と、どの run をどの Rust の試験で再生するかの表）、Lean にかける判定の一覧と定理の文、移す原典の Spec の一覧がそろっている。
  - 入口で足す再生の登録（`mbt-replays/<再生 ID>.json`）は、Rust の試験がまだ無いので、その段の issue を `selection_tracking_issue` に書いて足す。`scripts/mbt_test_selection.py` はこの行を既知の未充足として報告し、job を落とさない。
  - 試験を書いて CI のコマンドに選ばれるようになったら、同じ PR で `selection_tracking_issue` を外す（`mbt_test_selection.py` が「選ばれたので外せる」と報告する）。外さないまま段を閉じない。
- **完了**：原典の Spec のケースが移植されて通る（か、オーナーが承認した除外）。`selection_tracking_issue` の残る再生の登録が無い。Rust の MBT の再生と負の対照が通る。domain の crate の判定が Lean Verify で証明される。台帳と依存の向きの検査が緑。

### 4.7 stream-testkit を段1に入れる

`TestSource.probe`・`TestSink.probe`（`stream-testkit/.../scaladsl/TestSource.scala:33-35`、`TestSink.scala:34-36`）は `TestPublisher`・`TestSubscriber` の probe を source・sink の module にしたもので（`StreamTestKit.scala:1133-1150`）、内部の規約（§2.6）の上にある。段1は `TestSubscriber.manualProbe`（最初の1本が使う）を含む testkit の Spec（`StreamTestKitSpec` 22、`TestPublisherSubscriberSpec` 3）を移す。

---

## 5. 順

### 5.1 最初に通す1本

`stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSpec.scala:56-64` の「Single Source must produce element」。

```scala
val p = Source.single(1).runWith(Sink.asPublisher(false))
val c = TestSubscriber.manualProbe[Int]()
p.subscribe(c)
val sub = c.expectSubscription()
sub.request(1)
c.expectNext(1)
c.expectComplete()
```

これが通るのに要るもの：`Source.single`、`Sink.asPublisher`（内部の規約の出口）、`SystemMaterializer`（`runWith` が系から materializer を引く）、島の actor、`TestSubscriber.manualProbe`。このケースが原典で確かめるのは、`request(1)` の後に1件と完了が届くことである。`request(1)` の前に `on_next` が届かないことは、このケースの手順では確かめていない（`manualProbe` は要求の無い `on_next` も記録するので、先に届いても `expectNext(1)` は通る）。原典のケースはそのまま移し、手順を足さない。要求の前に届かないことは、`boundary_demand.qnt` の不変条件（要求の合計を超えて届かない）と、その MBT の再生と負の対照（要求の前に送る壊した版を退ける）で確かめる。完了が最後の1件の後に届くことは `port_protocol.qnt` で見る。

### 5.2 段の表

量は原典の Spec のケースの数で見積もる（オーナー 2026-12-07）。ケースの数は棚卸しの台本（`stream_inventory.py specs`、静的に拾えた数）の Spec ごとの数を、この文書の段に振り分けた。振り分けの結果は §6.4。数は原典 v2.0.0 の `9fbd2283b1` のもの。「数え未確認」は、既存の台本 `ledger_scala_cases.py` が読めない（`accounted=False`）148 ファイルで、棚卸しの台本の数を #1846 の直しで確かめるまで未確認とする。ループやヘルパで作るケースと、親の Spec を継ぐケースは静的な数に入らない（[棚卸し §5.2 の 1](stream-inventory-v2.0.0.ja.md#52-未確認点)）。

| 段 | 範囲 | Spec のファイル・ケース | うち数え未確認（ファイル・ケース） | 依存する actor の未移植の機能 | 先に入る段 | issue |
|:---|:---|---:|---:|:---|:---|:---|
| 0 | ケースの数え方の直し（`ledger_scala_cases.py` が Scala 266 のうち 148 を読めない、[棚卸し §1.2](stream-inventory-v2.0.0.ja.md#12-既存台本ledger_scala_casespyの不足点と数え未確認18461924)）と、stream のノードの台帳への同期（#1915 で反映済み） | — | — | 0 | — | #1846（別の担当） |
| 1 | 最初の1本：domain・kernel の核（shape・stage・interpreter・境目の規約・単一の島の materializer・module の phase と仮の publisher）、`Source.single`・`Sink.asPublisher`、stream-testkit | 4・25（testkit）＋1（`SourceSpec` の1件。数は段4に含む） | 1・3 | 1（internal dispatcher、#256） | 0 | #1884 |
| 2 | interpreter（`impl/fusing` の Spec と `GraphStageLogicSpec`） | 11・130 | 9・95 | 0 | 1 | #1886 |
| 3 | materializer・Attributes・materialized value・fusing と非同期の境界 | 19・285 | 10・202 | 2（`ClassicActorSystemProvider`、#256） | 2 | #1888 |
| 4 | 直列の演算子と監督・取り消しの戦略、基本の Source・Sink | 57・543 | 37・358 | 0 | 3 | #1889 |
| 5 | グラフの DSL・合流と分岐（`Graph*`・`Zip`・`Merge`・`Broadcast`・`BidiFlow`） | 42・382 | 32・303 | 0 | 4 | #1891 |
| 6 | 非同期と時間（`mapAsync`・`Future`・`lazy`・`unfold`・タイマー・`throttle`・`delay`・`Restart`・`RetryFlow`・`WithContext`） | 34・543 | 17・290 | 1（BackoffSupervisor・RetrySupport、#1748） | 4 | #1893 |
| 7 | 子の流れ（`groupBy`・`splitWhen`・`flatMapConcat`・`flatMapMerge`・`prefixAndTail`） | 12・163 | 12・163 | 0 | 5・6 | #1895 |
| 8 | 流れの制御（KillSwitch・Hub・キュー・`FlowMonitor`・`watchTermination`） | 8・160 | 2・42 | 0 | 6 | #1896 |
| 9 | actor との相互運用（`Source.actorRef`・`Sink.actorRef`・`ask`・`watch`・`StageActor`・ログ） | 9・81 | 5・45 | 0 | 6 | #1898 |
| 10 | io（framing・圧縮・ファイル・`InputStream`・TCP・TLS）。stream-port・adaptor・バンドルを作る | 27・291 | 13・181 | 2（`IO(Tcp)` #1390、blocking-io dispatcher #256） | 4・6 | #1900 |
| 11 | StreamRefs | 1・27 | 1・27 | 1（`SerializationExtension`、#1185。ほかに remote） | 9 | #1901 |
| 12 | stream-typed（`ActorFlow`・`ActorSource`・`ActorSink`・`PubSub`） | 5・43 | 5・43 | 3（`ClassicActorSystemProvider`、typed と classic の公開の adapter、`extended.ask`。#1776） | 9 | #1903 |
| — | 決めずに案だけ（§3.2）：Java の DSL 34・314、JVM 固有 8・49、Reactive Streams の相互運用 5・8、TCK 24・0 | 71・371 | 4・5（Java は Scala の台本の対象外） | — | — | 伺い |
| 計 | | 300・3,044 | 148・1,754 | | | |

- 未移植の actor の機能は[棚卸し §3.1](stream-inventory-v2.0.0.ja.md#31-機能群ごとの依存fraktor-rs-状態未移植-actor-機能数) の 8 項目を段に割り当てた。段1の #256 は、`SystemMaterializer` の guardian を internal dispatcher で動かす原典の振る舞い（`SystemMaterializer.scala:65-71`）のためである。
- 段1〜段12の各段の入口の条件は、(a) 先に入る段、(b) 依存する actor の機能、(c) §4.1 の鎖のその段の範囲（SRS・EARS・Gherkin、Quint、MBT の形、Lean にかける判定、§4.6 の検査）がそろっていること、の3つである。
- 各段は、その範囲の原典の Spec（台帳の stream の行）を先に RED で移し、実装で通す。Gherkin と Quint は移植の代わりにならない。
- 段の完了の条件は、その範囲の原典の Spec のケースが移植されて通ること、か、オーナーが承認した除外である。原典との差を観測するケースと `#[ignore]` の残るケースは移植済みに数えない。
- 段10の TCP を std と tokio のどちらで作るか、TLS の実装の選び方は、段10の前に試して決める。

### 5.3 actor の側の issue

[棚卸し §3.1](stream-inventory-v2.0.0.ja.md#31-機能群ごとの依存fraktor-rs-状態未移植-actor-機能数) の未移植 8 項目のうち、issue の無い2つを立てた。棚卸しが issue 無しとした `pattern.extended.ask` は、既存の #1776（classic の `ExplicitAsk`。原典 `actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:170` の `ExplicitAskSupport`）が受け持つので、新しくは立てない。

| 機能 | 使う段 | issue | マイルストーン |
|:---|:---|:---|:---|
| `ClassicActorSystemProvider`（classic と typed の系を共通に受ける口。`SystemMaterializer.scala:43`、`Materializer.scala:22`） | 3・12 | #1881 | Classic Actor: Pekko Parity |
| typed と classic の公開の adapter（`to_classic`・`to_typed`。`stream-typed/.../scaladsl/ActorFlow.scala:38-39` ほか） | 12 | #1882 | Typed Actor: Pekko Parity |
| `pattern.extended.ask`（返信先を閉包に渡す ask。`stream-typed/.../scaladsl/ActorFlow.scala:44`） | 12 | #1776（既存） | Classic Actor: Pekko Parity |

ほかの5つは issue がある：#256（dispatcher）、#1748（BackoffSupervisor・RetrySupport）、#1390（`IO(Tcp)`）、#1185（直列化）、#1226（タイマを scheduler の port で予約する形。段6が使う）。

---

## 6. 試作の記録

作業ツリーの中の `proto-stream-core/`（独立の `[workspace]`、約 230 行）で書き、`heavy-queue run -- cargo test` で流した。コミットしていない。PR の前に消した。

### 6.1 何を確かめたか

- **Q1（domain）。** ポートのビット（`impl/fusing/GraphInterpreter.scala:46-60`）と、pull（`stage/GraphStage.scala:735-752`）・push（`:872-893`）・complete・fail・cancel（`impl/fusing/GraphInterpreter.scala:884-932`）・事象の判定（`:646-700`）を、状態を受けて（新しい状態、列に積むか）を返す関数に写した。chasing は入れていない。
- **Q2（所有）。** interpreter が `Vec<Logic>` と `Vec<Conn>` と列を持ち、handler を枠から取り出して、stage の状態と文脈（接続・列・その stage の handler の表）を別々に貸す。`Source.single(1)` → 各要素を2度出す stage（`emit` と同じく出力の handler を差し替える）→ 集める sink をつないだ。
- **Q3（callback）。** 4つのスレッドから `invoke` し、列を取り出したあとロックの外で処理し、処理の中から同じ callback を呼んでも止まらないことを見た。

### 6.2 流したコマンドと出力

```text
$ heavy-queue run -- cargo test --manifest-path proto-stream-core/Cargo.toml
running 5 tests
test domain_fail_after_pending_push_delivers_the_element_first ... ok
test domain_push_needs_pull_exhaustive ... ok
test domain_rejects_protocol_errors ... ok
test nothing_flows_before_demand_and_completion_follows_the_last_element ... ok
test async_callback_crosses_threads_and_runs_outside_the_lock ... ok

test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
```

| 試験 | 見たこと |
|:---|:---|
| `domain_rejects_protocol_errors` | 2度の pull、pull の前の push、閉じた出力への push、取り消した入力への pull を、それぞれの失敗として返す |
| `domain_push_needs_pull_exhaustive` | 6手までのすべての操作の並びで、pull の無い push は起こらず、cancel の後に push の事象にならない |
| `domain_fail_after_pending_push_delivers_the_element_first` | push を待つ接続に fail を重ねると、列には積まず、事象はまず push、その後に fail になる（原典 `impl/fusing/GraphInterpreter.scala:683-692` の順） |
| `nothing_flows_before_demand_and_completion_follows_the_last_element` | 要求の前は何も起こらない。1回目の要求で `twice.onPull`・`source.onPull`・`twice.onPush 1`・`sink.onPush 1`・`twice.onUpstreamFinish` の順になり、2つ目の写しは次の要求まで出ない。2回目の要求で差し替えた handler から `emitting.onPull 1`・`sink.onPush 1`・`sink.onUpstreamFinish`。差し替えの前は走っている handler の枠が空で、差し替えの直後に同じ呼び出しの中で新しい handler が見える |
| `async_callback_crosses_threads_and_runs_outside_the_lock` | 4スレッドから 400 件を積み、取り出した後にロックの外で処理し、処理の中から同じ callback を呼んでも止まらない |

### 6.3 試作から分かったこと

- 構造体の別々のフィールドを借りるだけで、handler に stage の状態と文脈を同時に `&mut` で貸せた。`RefCell`・`Rc`・`Arc` は要らなかった。
- 走っている handler を枠から取り出す形にすると、handler が自分を差し替えても借用が衝突せず、元の handler を戻すかどうかは枠が空かどうかだけで決まる。
- ポートの状態は整数のビットのまま domain の関数に写せ、試験で網羅できる大きさだった。Lean にかける対象として小さい。
- 試作で見ていないもの：chasing、`eventLimit`、失敗の道（`reportStageError`）、actor の上で回すこと、要素の `Sync`。§2.16 の「確かめていない」の行に挙げた。

### 6.4 段の振り分けの台本

段の数は、棚卸しの台本の Spec ごとのケースの数（`uv run --with pyyaml python3 ledger/tools/stream_inventory.py specs --json <出力>`、#1915 で main へ取り込み済み）を、Spec の名前で段に振り分けて足した。合計は台本の合計（300 ファイル、3,044 ケース）と一致する。振り分けの結果は次のとおりで、段の issue はこの一覧をその段の範囲とする。`SourceSpec` は段4に数え、段1はその中の1件だけを移す。

| 段 | Spec（静的に拾えたケースの数） |
|:---|:---|
| 1 | ScriptedTest（0）、StreamSpec（0）、StreamTestKitSpec（22）、TestPublisherSubscriberSpec（3） |
| 2 | ChasingEventsSpec（3）、GraphInterpreterFailureModesSpec（9）、GraphInterpreterPortsSpec（31）、GraphInterpreterSpec（14）、GraphStageLogicSpec（17）、InstrumentationPointsSpec（1）、InterpreterSpec（24）、InterpreterStressSpec（5）、InterpreterSupervisionSpec（9）、KeepGoingStageSpec（4）、LifecycleInterpreterSpec（13） |
| 3 | ActorGraphInterpreterSpec（13）、ActorMaterializerSpec（8）、AttributesSpec（33）、FanoutPublisherBehaviorSpec（14）、FixedBufferSpec（15）、FlowDetacherSpec（3）、FlowDispatcherSpec（2）、FlowSectionSpec（5）、FromMaterializationSpec（27）、FusingSpec（24）、GraphMatValueSpec（17）、LinearTraversalBuilderSpec（58）、MaterializerStateSpec（5）、MaterializerWithAttributesSpec（3）、ResizableMultiReaderRingBufferSpec（8）、RunnableGraphSpec（3）、StreamDispatcherSpec（2）、SystemMaterializerSpec（2）、TraversalBuilderSpec（43） |
| 4 | CancellationStrategySpec（11）、CollectionSinkSpec（5）、FailedSourceSpec（1）、FlowBatchSpec（16）、FlowBatchWeightedSpec（1）、FlowBufferSpec（9）、FlowCollectFirstSpec（5）、FlowCollectSpec（2）、FlowCollectTypeSpec（2）、FlowCollectWhileSpec（5）、FlowCompileSpec（16）、FlowConflateSpec（11）、FlowDoOnCancelSpec（5）、FlowDoOnFirstSpec（7）、FlowDropRepeatedSpec（4）、FlowDropSpec（2）、FlowDropWhileSpec（4）、FlowExpandSpec（16）、FlowExtrapolateSpec（11）、FlowFilterSpec（6）、FlowFoldSpec（10）、FlowFoldWhileSpec（3）、FlowForeachSpec（4）、FlowGroupedAdjacentByWeightedSpec（14）、FlowGroupedSpec（2）、FlowGroupedWeightedSpec（9）、FlowIntersperseSpec（8）、FlowIteratorSpec（10）、FlowLimitSpec（5）、FlowLimitWeightedSpec（5）、FlowMapConcatSpec（5）、FlowMapErrorSpec（5）、FlowMapSpec（2）、FlowOnCompleteSpec（5）、FlowOnErrorCompleteSpec（5）、FlowOnErrorContinueSpec（5）、FlowRecoverSpec（5）、FlowRecoverWithSpec（42）、FlowReduceSpec（12）、FlowScanSpec（8）、FlowSlidingSpec（4）、FlowSpec（37）、FlowStatefulMapConcatSpec（4）、FlowStatefulMapSpec（24）、FlowSupervisionSpec（5）、FlowTakeSpec（3）、FlowTakeWhileSpec（5）、FlowWireTapSpec（4）、HeadSinkSpec（9）、LastSinkSpec（6）、MaybeSourceSpec（7）、NeverSourceSpec（1）、SeqSinkSpec（3）、SinkFoldSpec（1）、SinkSpec（46）、SourceSpec（75）、TakeLastSinkSpec（6） |
| 5 | BidiFlowSpec（10）、CoupledTerminationFlowSpec（5）、FlowAlsoToAllSpec（2）、FlowAlsoToSpec（11）、FlowAppendSpec（4）、FlowConcatSpec（39）、FlowInterleaveAllSpec（7）、FlowInterleaveSpec（14）、FlowJoinSpec（6）、FlowMergeSpec（12）、FlowOrElseSpec（12）、FlowPrependSpec（2）、FlowZipAllSpec（3）、FlowZipSpec（6）、FlowZipWithIndexSpec（3）、FlowZipWithSpec（11）、GraphBackedFlowSpec（15）、GraphBalanceSpec（13）、GraphBroadcastSpec（13）、GraphConcatSpec（7）、GraphDSLCompileSpec（19）、GraphMergeLatestSpec（4）、GraphMergePreferredSpec（4）、GraphMergePrioritizedNSpec（5）、GraphMergePrioritizedSpec（4）、GraphMergeSequenceSpec（6）、GraphMergeSortedSpec（1）、GraphMergeSpec（8）、GraphOpsIntegrationSpec（8）、GraphPartialSpec（4）、GraphPartitionSpec（15）、GraphUnzipSpec（7）、GraphUnzipWithSpec（9）、GraphWireTapSpec（4）、GraphZipLatestSpec（14）、GraphZipLatestWithSpec（10）、GraphZipNSpec（10）、GraphZipSpec（10）、GraphZipWithNSpec（12）、GraphZipWithSpec（8）、ReverseArrowSpec（19）、SourceSinkSpec（6） |
| 6 | AggregateWithBoundarySpec（12）、AsyncCallbackSpec（9）、EagerFutureSinkSpec（15）、FlowDelaySpec（26）、FlowDropWithinSpec（2）、FlowFoldAsyncSpec（21）、FlowFromFutureSpec（7）、FlowFutureFlowSpec（24）、FlowGroupedWithinSpec（20）、FlowIdleInjectSpec（11）、FlowInitialDelaySpec（3）、FlowMapAsyncPartitionedSpec（24）、FlowMapAsyncSpec（30）、FlowMapAsyncUnorderedSpec（22）、FlowMapWithResourceSpec（23）、FlowScanAsyncSpec（19）、FlowTakeWithinSpec（2）、FlowThrottleSpec（28）、FlowWithContextLogSpec（6）、FlowWithContextSpec（11）、FlowWithContextThrottleSpec（10）、GraphStageTimersSpec（6）、LazyFlowSpec（15）、LazySinkSpec（1）、LazySourceSpec（33）、RestartSpec（36）、RetryFlowSpec（27）、SinkForeachAsyncSpec（7）、SourceWithContextSpec（18）、TickSourceSpec（8）、TimeoutsSpec（30）、UnfoldResourceAsyncSourceSpec（21）、UnfoldResourceSourceSpec（11）、WithContextUsageSpec（5） |
| 7 | FlowConcatAllLazySpec（6）、FlowConcatAllSpec（9）、FlowFlatMapConcatParallelismSpec（9）、FlowFlatMapPrefixSpec（35）、FlowFlattenMergeSpec（26）、FlowGroupBySpec（23）、FlowMergeAllSpec（4）、FlowPrefixAndTailSpec（16）、FlowSplitAfterSpec（11）、FlowSplitWhenSpec（13）、SubInletOutletSpec（8）、SubstreamSubscriptionTimeoutSpec（3） |
| 8 | BoundedSourceQueueSpec（12）、FlowKillSwitchSpec（18）、FlowMonitorSpec（7）、FlowSwitchSpec（16）、FlowWatchTerminationSpec（6）、HubSpec（55）、QueueSinkSpec（16）、QueueSourceSpec（30） |
| 9 | ActorRefBackpressureSinkSpec（10）、ActorRefBackpressureSourceSpec（5）、ActorRefSinkSpec（3）、ActorRefSourceSpec（18）、FlowAskSpec（11）、FlowLogSpec（10）、FlowLogWithMarkerSpec（10）、FlowWatchSpec（3）、StageActorRefSpec（11） |
| 10 | ByteStringParserSpec（5）、CoderSpec（18）、CompressionSpec（3）、CompressionWithoutZstdSpec（1）、DeflateAutoFlushSpec（0）、DeflateSpec（1）、FileSinkSpec（10）、FileSourceSpec（12）、FramingSpec（16）、GzipAutoFlushSpec（0）、GzipSpec（5）、GzipWithCustomCompressionLevelSpec（4）、InputStreamSinkSpec（20）、InputStreamSourceSpec（9）、JsonFramingSpec（37）、OutputStreamSinkSpec（8）、OutputStreamSourceSpec（10）、TcpSpec（28）、TlsEngineSelectionSpec（2）、TlsGraphStageCancellationSpec（3）、TlsGraphStageEdgeCasesSpec（14）、TlsGraphStageIsolatedSpec（36）、TlsSpec（8）、TlsTransportBackpressureSpec（1）、TlsTransportOutputCancelSpec（16）、ZstdAutoFlushSpec（0）、ZstdSpec（24） |
| 11 | StreamRefsSpec（27） |
| 12 | ActorFlowSpec（9）、ActorSourceSinkSpec（6）、MapAsyncPartitionedSpec（22）、MaterializerForTypedSpec（4）、PubSubSpec（2） |
| Java の DSL | ActorFlowCompileTest（0）、ActorSourceSinkCompileTest（0）、AttributesTest（6）、CustomGuardianAndMaterializerTest（3）、FlowLogWithMarkerTest（0）、FlowTest（98）、FlowThrottleTest（1）、FlowUnfoldAsyncTest（1）、FlowWithContextTest（4）、FlowWithContextThrottleTest（1）、FramingTest（1）、GraphDslTest（11）、InputStreamSinkTest（1）、JavaFlowSupportCompileTest（1）、JsonFramingTest（1）、KillSwitchTest（3）、LazyAndFutureFlowTest（3）、LazyAndFutureSourcesTest（6）、OutputStreamSinkTest（1）、OutputStreamSourceTest（1）、RetryFlowTest（4）、RunnableGraphTest（2）、SetupTest（3）、SinkAsJavaSourceTest（1）、SinkTest（25）、SourceRunWithTest（0）、SourceTest（127）、SourceUnfoldTest（0）、SourceWithContextTest（3）、SourceWithContextThrottleTest（1）、StageTest（1）、StreamAttributeDocTest（1）、StreamTest（0）、TcpTest（3） |
| JVM 固有 | DslConsistencySpec（2）、DslFactoriesConsistencySpec（1）、ForComprehensionsCompileSpec（7）、SinkAsJavaStreamSpec（7）、SourceLocationAttributeSpec（1）、StreamAttributeDocSpec（1）、StreamConvertersSpec（25）、TLSUtilsSpec（5） |
| Reactive Streams の相互運用 | FlowPublisherSinkSpec（2）、PublisherSinkSpec（3）、SourceFromPublisherSpec（1）、SubscriberSinkSpec（1）、SubscriberSourceSpec（1） |
| TCK | CancelledSinkSubscriberTest（0）、ConcatTest（0）、EmptyPublisherTest（0）、FanoutPublisherTest（0）、FilePublisherTest（0）、FlatMapConcatDoubleSubscriberTest（0）、FlatMapPrefixTest（0）、FlattenTest（0）、FoldSinkSubscriberTest（0）、ForeachSinkSubscriberTest（0）、FusableProcessorTest（0）、FuturePublisherTest（0）、GroupByTest（0）、InputStreamSourceTest（0）、IterablePublisherTest（0）、IterablePublisherViaJavaFlowPublisherTest（0）、MapTest（0）、MaybeSourceTest（0）、PrefixAndTailTest（0）、SingleElementSourceTest（0）、SinkholeSubscriberTest（0）、SplitWhenTest（0）、TransformProcessorTest（0）、VirtualPublisherTest（0） |
