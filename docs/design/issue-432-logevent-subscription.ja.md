# #432 LogEvent を一度購読して全レベルを受け取る

[English](./issue-432-logevent-subscription.md) | 日本語

fraktor-rs の設計時の基点は main の `0eee37bec12d220454ab077a2b077204d85b09e9`、Apache Pekko の原典は v2.0.0 の `9fbd2283b1cf701c90a1223bf621942c191db61f`。購読と配送の観測は試験コミット `3e9e14bb8537f766980ccab588993262842a51b7` に固定した。

## 固定原典が観測するもの

システムのイベントストリームへ、一つのプローブが `LogEvent.class` を一度登録する。ロガーが送った値は元のレベル、本文、MDC、指定した原因を保って届く。4ケースのうち購読を使うのは次の3ケースで、各ケースの入力は異なる。[固定原典 LoggingAdapterTest.java](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/java/org/apache/pekko/event/LoggingAdapterTest.java)・[GitHub #432](https://github.com/fraktor-io/fraktor-rs/issues/432)

| 原典 / Rust のケース | 現行 Rust の購読 | 後続テストで維持する観測 |
|---|---|---|
| mustFormatMessage / `must_format_message` | 4具体型を購読 | Error、原因付きError、Warning、Info、Debug の順。書式展開と空MDC、原因の同一性（Rust は `Arc::ptr_eq`） |
| mustCallMdcForEveryLog / `must_call_mdc_for_every_log` | 4具体型を購読 | Error、Warning、Info、Debug、Debug の順。MDC の messageLength は順に 8、9、9、空、29（Rust の値は文字列） |
| mustSupportMdcNull / `must_support_mdc_null` | Info だけを購読 | 入力「Null MDC」に対して Info、同じ本文、空のMDC |
| mustBeAbleToCreateLogEventsWithOldConstructor / `must_be_able_to_create_log_events_with_old_constructor` | 購読なし | 既存コンストラクタの対照 |

移植先は `crates/fraktor-actor/tests/logging_adapter_test.rs`。最初の3ケースは個別購読だけで通るため、親から子への配送が欠けても検出できない。基点では `EventClass::of::<dyn LogEvent>()` が E0277 でコンパイルに失敗する。基点の `ledger/nodes.yaml` では LoggingAdapterTest は `unported`、triage は `pending`、total/ported/passing は 4/1/1。`cases.excluded` は空で、上の3件は `rust.tests_not_counted` の `deferred`、計上済みの1件は旧コンストラクタである。`docs/pekko-differences.md` には #432 が一時差として載っている。

## 既存の配送表に4本の親子関係を登録する

`kernel::actor::Logging` の公開 trait `LogEvent` を Error、Warning、Info、Debug が実装している。`EventClass::of<T: 'static>()` は型の TypeId をキーにし、型名は表示に使う。ここには暗黙の Sized 制約がある。`EventStream::declare_subclass<Child, Parent>()` も両型を Sized とし、バスの `declare_subclass(child, parent)` にキーの組を渡す。ActorSystem は生成時に DeadLetter、SuppressedDeadLetter、Dropped、UnhandledMessage を AllDeadLetters に登録する。ログ4型には対応する宣言がない。

`LogPublisher::new` はストリームのバスの弱参照を保持する。`log` はレベル別の具体値に MDC を載せ、`error` は原因付き Error を作り、同じバスへ渡す。`LogMarkerAdapter` も具体値を `EventStream::publish` へ渡す。最終的に `EventStreamBus::publish_through` が具体型（既存 Message を再送した場合はペイロードの型）からチャネルを選び、宛先ごとに Message を渡す。デフォルトロガーのレベル変更は各レベルの具体型チャネルの購読・解除を使う。

提案する変更は2ファイルに収まる。

1. `kernel/event/event_class.rs` で公開シグネチャを `EventClass::of<T: ?Sized + 'static>()` とする。TypeId と type_name はこの境界で使える。公開されている trait をそのまま使い、購読者は `stream.subscribe(Some(probe.ref_handle()), EventClass::of::<dyn LogEvent>())` を1回呼ぶ。
2. `kernel/event/event_stream.rs` の公開 `declare_subclass` は Parent だけに `?Sized` を許し、Child の境界を維持する。`EventStream::new` で組み立てたストリームに `declare_subclass::<Error, dyn LogEvent>()` を呼び、Warning、Info、Debug にも各1回宣言してから返す。システム所有と直接生成の両方がこの入口を通る。クローンは登録済みの表を共有する。DeadLetter の登録場所と単体の EventStreamBus の生成契約は維持する。

親キーは `dyn LogEvent + 'static` に統一する。ボックス化した型や追加の auto trait を付けた型は別のキーになり得る。親キーが表すのは購読チャネルであり、プローブはこれまでどおり受信値を具体型で取り出す。公開 API の変更は型パラメータの制約緩和だけで、送出値、既存の Sized 呼び出し、no_std の依存関係を保つ。利用者が独自のイベント型を追加する場合は、そのストリームで親を明示する。trait 実装の自動探索、新しい親マーカー、配送用 enum、親への再 publish は不要である。

#382 が照合するのは Error の内側の原因の上位型で、#432 が分類するのは外側のイベントの TypeId である。両者で共有できる設計原則は親子関係の明示登録まで。購読者を保持する BusState に原因の分類を持ち込む必要はなく、#432 は #382 の設計確定・実装・閉鎖に依存しない。[GitHub #382](https://github.com/fraktor-io/fraktor-rs/issues/382)

## 後続の赤と合格条件

既存3ケースは購読部分だけを上記の1回に替える。テスト側で親子関係を登録すると、製品の起動時登録が抜けても通るため、登録はシステムに任せる。基準 SHA の最初の赤は `of::<dyn LogEvent>()` の E0277。制約だけ緩めた段階の赤は、親プローブに最初の Error が届かないこと。旧コンストラクタは独立して通る対照である。

追加候補 `log_event_subscription_routes_only_matching_concrete_events` は debug 通知を無効にしたシステムの同一ストリームで、A は親だけ、B は Error だけ、C は親と Error、D は any を購読する。C の親登録は true、続けて同じ親および継承済みの Error を登録した戻り値は false。送出前に初期化を完了し、ロガーから Error「E」、Warning「W」、Info「I」、Debug「D」をこの順に各1件、最後にストリームから独自の具体値 Other(7) を1件送る。各送出後に run_until_idle で配送を完了させる。

| プローブ | 読み切る具体値（順序・件数とも一致） |
|---|---|
| A、C（各々） | Error(E)、Warning(W)、Info(I)、Debug(D) |
| B | Error(E) |
| D | 上記4件と Other(7) |

各キューで期待列の直後に `expect_no_message` を確認する。D は無関係イベントも実際に送出されたことの対照になる。次の解除も送出と排出を区切って観測する。

- A が Error を解除すると true。直後の Error は A に届かず、Warning は届く。A が親を解除すると残るログも止まり、同じ解除を繰り返すと false。別プローブ B の Error 購読は有効なまま。
- C が親を解除すると継承された4チャネルからも外れる。同じ宛先への親子登録を独立した参照カウントにしない。D の全解除後はログも Other も届かない。
- 全件購読、AllDeadLetters とその4子、独自の多重親・推移関係・別経路からの復元、停止時の購読解除、デフォルトロガーのレベル変更は既存対照とする。ログと dead letter の親の間には辺を足さない。

後続担当の実行案（新規ケースは logging_adapter_test 内に置く想定）。

```sh
cargo test -p fraktor-actor --test logging_adapter_test must_format_message -- --exact
cargo test -p fraktor-actor --test logging_adapter_test
cargo test -p fraktor-actor --test event_stream_spec
cargo test -p fraktor-actor --test dead_letter_supression_spec
cargo check -p fraktor-actor --no-default-features
```

独立レビューでは、親キーの同一性、4辺の向き、各 EventStream への初回登録、送出1回あたりの配送数、原因とMDCの保持を確認する。購読・解除の戻り値と別経路からの復元は現行 BusState の規則に照らす。実装規模は小（型境界2か所と組み込み4辺）。検証はそれより広く、既存3ケースの原典照合と購読の重なり・解除の対照まで含む。状態に関わる変更はストリーム生成時の初期分類表だけで、購読・解除・監視の遷移規則と `event_stream_unsubscriber.qnt` の仕様変更は不要と判断する。赤の採取、実装後の対照試験、独立レビュー、計測除外の再判定は後続作業である。
