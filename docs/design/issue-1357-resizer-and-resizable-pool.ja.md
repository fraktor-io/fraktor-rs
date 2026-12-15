# 設計メモ：#1357 `Resizer`・`DefaultResizer` の評価・resizer を持つ Pool

[English](./issue-1357-resizer-and-resizable-pool.md) | 日本語

- 対象：[#1357](https://github.com/fraktor-io/fraktor-rs/issues/1357)（`ResizerSpec` の残り 11 件と `RoutingSpec` の resizer の 2 件。前提 #1217）
- 最初の版：Neon（設計と試験の下書き）。実装に合わせて claude / claude-opus-5-5 が書き直した。
- 原典（Pekko v2.0.0）：`routing/Resizer.scala`、`routing/RoutedActorCell.scala:114-128`、`routing/RouterConfig.scala:249`、`actor-tests/.../routing/ResizerSpec.scala`、`actor-tests/.../routing/RoutingSpec.scala:90-145`

## 1. 型

| 原典 | fraktor | 場所 |
|:---|:---|:---|
| `trait Resizer`（`isTimeForResize`・`resize`・`clamp`） | `pub trait Resizer: Any + Send + Sync`。`clamp` の既定は `max(1, n)` | `kernel/routing/resizer.rs` |
| `DefaultResizer` の `capacity`・`pressure`・`filter`・`rampup`・`backoff`・`clamp` | 同名のメソッドと `impl Resizer`。式と丸め（`math.ceil(..).toInt`・`math.floor(..).toInt`）は原典どおり。`no_std` に `ceil` が無いので、JVM の変換（`NaN` は 0、範囲外は端）を写した補助で丸める | `kernel/actor/deploy/default_resizer.rs` |
| `Pool.resizer: Option[Resizer]`・`withResizer` | `RouterConfig::with_resizer(impl Resizer)`・`resizer() -> Option<&dyn Resizer>`（`FromConfig` も同じ）。等しさは原典の case class どおり：`DefaultResizer` は値で、ほかの resizer は自分自身とだけ | `kernel/actor/router_config.rs`・`from_config.rs` |
| `case r: DefaultResizer` | `<dyn Resizer>::downcast_ref::<DefaultResizer>()` | `kernel/routing/resizer.rs` |
| `ResizablePoolCell` の `resizeInProgress`・`resizeCounter` | `ResizablePool`（`RoutedEndpoint` が持つ） | `kernel/routing/resizable_pool.rs` |
| `ResizablePoolActor.Resize` | `pub(crate) struct Resize`（管理メッセージ） | `kernel/routing/resize.rs` |
| `ResizerInitializationException` | `DeployError::ResizerInitialization` | `kernel/actor/deploy/deploy_error.rs` |

## 2. 振る舞い

1. **初期の resize**（`preSuperStart`）：`ResizablePool::new` が counter 0 で `is_time_for_resize` を聞き、counter を 1 にする。Pool の最初の routee を置いたあと、routing を開く前に（`start_pool_routees` の終わり）、resize の結果だけ routee を足すか末尾から引く。原典の `start()` は初期の resize を終えてから送信を受けるので、fraktor でも始まる前に送られたメッセージが counter 0 を取らないよう、counter は生成の時点で取る。
2. **送り側**（`sendMessage`）：管理メッセージでない送信だけが counter を1つ取り、`is_time_for_resize` が真で、`resize_in_progress` を false から true にできたときに、`Resize` を head へ送ってからメッセージを route する。head がまだ始まらず送信をためている間は、ためたメッセージを head が route するときに counter を取る（原典の未起動のセルのキューが、差し替えのときに `ResizablePoolCell.sendMessage` を通るのと同じ）。
3. **`Resize`**：進行中のときだけ `resize` を呼び、足すか末尾から引いて（`removeRoutees(abandon, stopChild = true)`）、終わりに（panic でも）フラグを戻す。
4. **`AdjustPoolSize`**：resizer があれば `clamp(今の数 + change)` との差だけ足し引きする。resizer が無ければ従来どおり 1 未満にしない。
5. **空でも止まらない**：`RemoveRoutee`・`Terminated` で routee が尽きても、resizer を持つ Pool の head は止まらない（`stopRouterWhenAllRouteesRemoved = resizer.isEmpty`）。

## 3. 試験

| 原典 | fraktor | 移し方 |
|:---|:---|:---|
| `ResizerSpec` L76 load MetricsBasedResizer | `resizer_spec.rs` | `#[ignore]`（#1693：`DefaultOptimalSizeExploringResizer` が無い） |
| L85 throws exception when both | 同 | 両方 enabled の節を `Deployer` が `ResizerInitialization` で拒む |
| L106・L118・L126 capacity・rampUp・backoff | 同 | 原典の値のまま |
| L138・L154 define programmatically・in configuration | 同 | 3通の latch を受け、routee が 2 のまま |
| L168 grow as needed under pressure | 同 | 原典は routee を sleep で忙しくするが、手で回す系では送ったメッセージが次の `run_until_idle` まで待つ間を忙しいとみなす。FIFO の executor では `Resize` が先に送られた head が routee より先に走る。原典の `loop` を「まとめて送って1回回す」に置き換え、上限 5 まで育つことを見る |
| L215 backoff | 同 | 同じ置き換えで育ったあと、1通ずつ送って回すと小さくなる |
| L252・L268 clamp AdjustPoolSize | 同 | 原典の値のまま |
| `RoutingSpec` L90・L128 | `routing_spec.rs` | 匿名の `Resizer` は試験の中の実装、`expectNoMessage` は probe が `Terminated` を受けないこと |

## 4. Quint と MBT

`crates/fraktor-actor/specs/resizable_pool.qnt` が counter・進行中のフラグ・待っている `Resize`・routee の数・head の生死を持つ。resizer は 2 通に1回、下限 2 まで、上限 4 まで1つずつ育てる。正の run 5 本、壊した mode（管理メッセージも counter を取る・フラグを戻さない・clamp しない・空で止まる・初期の resize をしない）の run 5 本が `quint test` で通る。`resizable_pool_mbt_test.rs` が正の run を本物の Pool で再生し、5 つの変異の fixture を routee の数か head の生死の食い違いで退ける。

## 5. 外したこと

- `DefaultOptimalSizeExploringResizer` と `MetricsBasedResizerSpec`（#1693）。それまでの間、`optimal-size-exploring-resizer` だけを有効にした節は `DeployError::UnsupportedOptimalSizeExploringResizer` で拒む（`docs/pekko-differences/` の一時的な行）。
- 原典の `stopIfChild` が `PoisonPill` を 100ms 遅らせる点は既存の振る舞いのまま（この issue の範囲外）。
