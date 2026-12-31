# メールボックスを executor に直接渡し、数を数えずにシステムを終える

[English](issue-2480-direct-mailbox-handoff.md) | 日本語

このページは、実装の前にレビューするための設計です。コードは変更しません。
[#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) に残っている作業と、着手の前にオーナーが
決めることをまとめます。

基準は `main` の `558b2fd1b5` です。`kernel/` で始まるパスは
`crates/actor/kernel/src/kernel/` の略です。Apache Pekko の参照先は v2.0.0
（`9fbd2283b1cf701c90a1223bf621942c191db61f`）で、パスは
`actor/src/main/scala/org/apache/pekko` からの相対パスです。

主張には根拠を付けます。**確認済み**は、基準のコードを読んで確かめたことです。**報告値**は、プルリクエストに
書かれた値です。**推測**は、まだ誰も測っていないことです。

## 1. #2480 に残っていること

issue の本文は、executor がチケットと実行番号を受け取る状態を前提にしています。今の `main` はもう
そうなっていません。受け渡しそのものは終わっていて、Pekko との差は一つだけ残っています。

| #2480 の受け入れ条件 | 基準での状態 | 根拠 |
| --- | --- | --- |
| 実装の前に設計をレビューする | 未了 | このページ |
| executor がメールボックスそのものを受け取り、チケットと実行番号がない | 完了 | `Runnable`（PR #2648）、`Mailbox::into_task`（PR #2913）、番号とチケットの削除（PR #3064） |
| 待機中のアクターへの 1 通で `Arc` の複製が 3 回以下、操作が 4 回以下。バッチは従来より増えない | 完了 | 3 回と 3 回。バッチでは 1.2 回と 1.2 回（PR #3111）。[3 章](#3-1-通あたりの複製と操作)を参照 |
| スクリプトがプールのテストを測り、複製 4 回・操作 5 回の行がない | 完了 | `scripts/condition_one_coverage.py` が `pooled_a_send_that_wins_the_reservation_hands_its_mailbox_over` を経路 `Pooled` と照合する |
| 2 回拒否されたら待機状態に戻り、エラーを公開し、次のメッセージで再びスケジュールする | 完了 | `kernel/dispatch/pool/executor_link.rs` の `hand_over_again` |
| システムの終了がすべての実行を待ち、クローズでメッセージを失わない | 完了。ただし**数を数えて実現している** | `ReservationTracker` |
| `docs/pekko-differences/` の項目がない | **未了** | `2480-count-of-live-work.yaml` |

表について 2 点補足します。

- 受け入れ条件には経路 `Wins` と書かれています。`Wins` は今、呼び出し側が動かすシステムの経路で、複製 2 回と
  upgrade 1 回です。プール用には `Pooled` が追加され、`Wins` の役目を引き継ぎました。
- `2480-runnable-one-run.yaml` は残作業ではありません。ポートの型 `Runnable` が JVM の `Runnable` に
  どう対応するかの記録なので、そのまま残します。

つまり、#2480 に残っているのは「動いている仕事の数」です。`ReservationTracker` は、システムにある全メールボックスの
実行を 1 回ずつ数えます。Pekko にこのような数はありません。

## 2. 今の受け渡しと Pekko の比較

| 段階 | Pekko | 基準の fraktor（確認済み） |
| --- | --- | --- |
| 実行する仕事があるかを調べる | `canBeScheduledForExecution`（`dispatch/Dispatcher.scala:150`） | `has_run_to_make`、`kernel/dispatch/mailbox.rs:609` |
| スケジュール済みビットを取る | `setAsScheduled`（`dispatch/Mailbox.scala:216-225`） | `set_as_scheduled`、`mailbox.rs:615` |
| 渡す | `executorService.execute(mbox)`（`Dispatcher.scala:153`） | `ExecutorLink::hand_over` の `executor.execute(task)` |
| 1 回だけ再試行する | もう一度 `execute(mbox)`（`:157-158`） | `hand_over_again` が同じタスクで 2 回目の `execute` を呼ぶ |
| あきらめる | `setAsIdle`、報告、throw（`:161-166`） | タスクを破棄し、`set_as_idle`、`finish_refusal` |
| 実行する | `if (!isClosed) { processAllSystemMessages(); processMailbox() }` のあと `setAsIdle` と `registerForExecution`（`Mailbox.scala:262-272`） | `Mailbox::enter_slot`、`MailboxRun::handle`、`leave_idle` |

Pekko に対応するものがない処理が 2 つあります。送信側はビットを立てる前に数を 1 つ増やし（`mailbox.rs:612`）、
実行は破棄されるときに数を 1 つ減らします（`kernel/dispatch/mailbox/run.rs:327-331` の `Drop for MailboxRun`）。

### 2.1 所有権の移り方

`Runnable` はメールボックスへの参照を 1 つ所有します。中身はアドレスと、`run` と `drop` の 2 つの関数の表です。
`Mailbox::into_task` は `Arc::into_raw` で `Arc` を `Runnable` に変えるので、この移動では参照カウントが動きません。

```rust
fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure>;

pub enum ExecutionFailure {
  Rejected(RejectedExecution), // 同じタスクを返す
  NoThread(NoThread),          // タスクは executor が持ち続けるが、動かすスレッドがない
}
```

シグネチャは変えません。拒否されるとタスクが値で戻るので、呼び出し側は手元にあった 1 つの参照のまま再試行できます。
予備のハンドルを複製する必要はありません。`ExecutorLink` はメールボックスへの `Weak` を持ち、拒否されたときの
まれな経路だけがそれを upgrade します。

### 2.2 メールボックスをキューのノードにしない

Pekko は `Mailbox.scala:62-78` で、メールボックスを `ForkJoinTask` にしてはならないと警告しています。メールボックスは
同じオブジェクトが何度も投入されます。プールがそのオブジェクト自体をキューにつなぐと、過去の投入の影響でキューが
壊れることがあります。

ポートの契約も同じことを禁じています。タスクのアドレスは識別子ではなく、`execute` のたびに executor が自分の
エントリを作ります。メールボックスを直接つなぐ侵入型キューにすれば、数ワードの移動を 1 回減らせます。しかし、
まさにこの危険を持ち込むので採りません。

### 2.3 すべての executor

| 実装 | タスクが待つ場所 | タスクを返して拒否する条件 | 未実行のタスクを破棄する条件 |
| --- | --- | --- | --- |
| `ForkJoinExecutor`（`adaptor-std`） | `TaskQueues` の、固有のスタンプを持つエントリ | 停止済み。またはスレッドが起動せず、生きているワーカーもない（`withdraw(stamp)`） | キューの破棄 |
| `ThreadPoolExecutor`（`adaptor-std`） | キューのエントリ | 停止済み。キューが満杯のときは拒否せず、呼び出し側で実行する | キューの破棄 |
| `AffinityPoolExecutor`（`adaptor-std`） | アフィニティキーで選んだキューのエントリ | 停止済み、またはキューが満杯。扱いは拒否ハンドラーが決める | キューの破棄 |
| `TokioDispatcherExecutor`（`adaptor-tokio`） | `RunQueue` のエントリ | キューが閉じている、またはワーカーが 1 つも起動しなかった。原因も返す | キューの破棄 |
| `ExecutionContextExecutor`（kernel） | コンテキストに渡すクロージャ、または呼び出し側ごとの一覧 | コンテキストがクロージャを拒否した | 待っていたタスクが 2 回拒否された。このときは報告する |
| `CallerExecutor`（kernel） | 待たない。すぐに実行する | なし | なし |

`LazyDispatcherExecutor` は executor ではなく Pekko の `Dispatcher` に当たるので、表に入れていません。
`dispatch/AbstractDispatcher.scala:158-172` と同じく、所属するアクターを `inhabitants` として数えます。`ExecutorLink` は
これを経由せず、executor を直接呼びます。`ManualExecutor` は、呼び出し側が動かすシステムの一覧です。受け取るのは
`Runnable` ではなく `MailboxRun` です。Embassy と Wasm のアダプターは `DispatcherExecutor` を定義していないので、
これらのシステムはこの一覧を使います。

**この設計で変更する実装はありません。** ポートの契約もシグネチャもそのままです。

### 2.4 関連する経路

| 経路 | 今（確認済み） | この設計のあと |
| --- | --- | --- |
| 通常の実行 | 数を増やす、ビットを取る、渡す、実行する、待機状態に戻す、数を減らす | 数の増減がなくなる。ほかは同じ |
| 1 回拒否 | 同じタスクを、ディスパッチャーがその時点で持つ executor に渡す | 変更なし |
| 2 回拒否 | `set_as_idle` の**前に**タスクを破棄し、エラーを公開して送信側に返す。次のメッセージで再びスケジュールする | [6.2](#62-待機中の実行を表すワード) まではこの順序を保つ |
| スレッドがないまま保持（`NoThread`） | 報告する。メールボックスはスケジュール済みのまま | 変更なし |
| executor が未実行のタスクを破棄 | 実行をあきらめる。メールボックスは Pekko と同じくスケジュール済みのまま | 変更なし。減らす数がなくなる |
| タスクが待つ間にクローズ | クローズが実行と数を引き取る。タスクは何も見つけない | タスクはメールボックスが閉じているのを見て終わる。Pekko の `run` と同じ |
| 実行中にアクターが panic | ビットを下ろし、もう一度予約し、panic を伝える | 変更なし |
| シャットダウン | 数がゼロになるまで終了を待つ | [5.2](#52-誰が何を待つか) |
| システムの drop | 同上 | [5.2](#52-誰が何を待つか) |
| 強制解放 | 完了が数を待つ | [5.3](#53-強制解放) |

## 3. 1 通あたりの複製と操作

ゲートは、`Arc` の複製を操作 1 回、`Weak` の upgrade を操作 1 回と数えます。drop は数えません。これは
[executor の設計](issue-234-multithread-executor.ja.md)の 11.11.7 にある条件 1 の定義です。

**プールで待機中のアクターへの 1 通は、複製 3 回、upgrade 0 回、操作 3 回です。**

| 番号 | 複製するもの | 場所 |
| --- | --- | --- |
| 1 | 送信者。封筒に入れる | `kernel/actor/actor_ref/actor_ref_impl.rs` の `impl Clone for ActorRef` |
| 2 | メールボックス。実行のために複製し、この参照がそのままタスクになる | `kernel/dispatch/mailbox.rs:616` |
| 3 | executor へのリンク。送信側が使う | `kernel/dispatch/mailbox/run.rs:282` |

メールボックスを実行するスレッドは何も複製しません。`Arc::from_raw` で参照を受け取り、`link.acquire` でリンクを
スロットから取り出して、最後に戻します。

**バッチでは、スループット 5 のとき 1 通あたり 1.2 回です。** 送信者は 1 通ごとに複製します。加えて 5 通に 1 回、
メッセージを残して終わる実行が、次の受け渡しのためにリンクを複製します
（`kernel/dispatch/mailbox/execution/task.rs:101` または `run.rs:282`）。メールボックスの参照は同じものを使い回します。

CI のゲートは等しいかどうかを比べるので、複製が 4 回に増えれば失敗します。複製を数えるステップは、`main` の
`263ef662b8` で成功しています（ジョブ `kernel-no-std`、2026-12-29）。表の 3 か所は基準でも同じです（確認済み）。
このページのためにスクリプトを実行し直してはいません。

**この設計で上の値は変わりません。** 数は `Arc` ではないので、条件 1 には現れません。各 `Mailbox` が持つ
`Arc<ForcedEnd>`（[5.3](#53-強制解放)）はメールボックス作成時に 1 回だけ複製され、通常の実行では複製も参照も
しません。なくなるのは、実行 1 回につき compare-and-exchange 1 回と `fetch_sub` 1 回です。どちらも、システムの
全アクターが共有する 1 本のキャッシュラインに対する操作です。ビットを取れなかった送信側も両方を払っています。
どれだけ速くなるかは推測の段階で、スライス 4 で測ります。

## 4. 数がある理由

数の用途は 7 つあります（確認済み）。数をなくすには、それぞれに代わりが要ります。

| 番号 | 用途 | 場所 | 代わり |
| --- | --- | --- | --- |
| 1 | 動いている仕事がないときだけ、終了したとみなす | `end_wait.rs:214` の `EndWait::is_over` | `end_is_over()` と `forced_shares_out == 0`。[5.1](#51-親に停止を伝える前にアクターの値を破棄する) と [5.2](#52-誰が何を待つか) |
| 2 | ほかのスレッドが働いている間、呼び出し側が眠る | `PoolDrainInput.live_work` | `PoolDrainDecision::decide` の中で計算する `others_may_run`。[5.2](#52-誰が何を待つか) |
| 3 | 最後にシステムを出るコンテキストが、眠っている呼び出し側を起こす | `executor_value.rs:6751` の `WakeWaiters::drop` | [5.2](#52-誰が何を待つか) の起こす規則と `SeqCst` の受け渡し |
| 4 | 強制解放のとき、最後の実行のあとで `when_terminated` を完了する | `arm_completion` | `ForcedEnd` と [5.3](#53-強制解放) の `CellSlot` 状態機械 |
| 5 | 強制解放のあと、新しい実行を受け付けない | `try_acquire` が `false` を返す | 作成中のアクターや遅れて孤立した子も含め、すべてのメールボックスを強制終了バリアの解放前に閉じる。閉じた一覧はタスクを受け取らない（[5.3](#53-強制解放)） |
| 6 | 呼び出し側スレッドで動く送信側が、強制解放のあとでループをやめる | `mailbox.rs:522` の `is_closed` | `mailbox.is_closed() \|\| mailbox.forced_end_is_closed()`。[5.3](#53-強制解放) |
| 7 | 一覧のタスクと終了コールバックが数に入る | `WorkShare`、`CountedTask`、`TerminationTask` | 一覧、他コンテキストの駆動、コールバック駆動と後始末のガード（[5.2](#52-誰が何を待つか)） |

`ReservationTracker` は、眠っている呼び出し側のシグナルも管理しています。これは `kernel/executor/end/` の小さな
型 `EndSleepers` として残します（[5.4](#54-プラットフォームとモジュール配置)）。`Mailbox` も `ExecutorLink` も通常の
実行では `EndSleepers` を呼びません。各 `Mailbox` が持つのは `Option<Arc<ForcedEnd>>` だけで、これはスロットが
閉じていたときのまれな経路と、呼び出し側スレッドの競合ループだけで触ります（[5.3](#53-強制解放)）。

### 4.1 用途 1 から 3 の背景

アクターが停止するとき、fraktor は先に親へ伝え、アクターの値はあとで破棄します。破棄するのは実行の最後、閉じた
スロットにセルを戻そうとしたときです。その間に、停止は木全体を通り抜けることがあります。最初の子がまだソケットや
ファイルを持っているのに、`/` が終わり、`when_terminated` が完了します。`drop` と `terminate_and_run` の呼び出し側
からこれが見えないのは、数があるからです。

一方、親からは見えます。`Terminated` を受け取った親が新しい子を起動したとき、古い値がまだポートを開いている
ことがあります。Pekko の利用者は、こうした資源を `postStop` で解放します。`postStop` は、親に停止が伝わるより前に
動きます（`actor/dungeon/FaultHandling.scala:247-276`）。Rust の利用者は `Drop` で解放することがよくあります。

## 5. 設計

### 5.1 親に停止を伝える前にアクターの値を破棄する

`finish_terminate` は、`post_stop` の直後、メールボックスを閉じて親に伝える前にアクターの値を破棄します。

```text
post_stop -> clear_for_termination（CellFrame 内・failure_catcher 下で利用者由来の 5 フィールドを破棄）
          -> 関数参照を停止 -> メールボックスを閉じる -> 親に伝える
          -> 監視者に伝える -> 監視をやめる -> デバッグログ
```

こうすると、木の終わりが値の破棄から順に導かれます。親は、すべての子から停止を伝えられるまで終わりません。
したがって `/` が終わったときには、木にあった値はすべて破棄済みです。誰も数える必要がありません。

**配置と破棄するフィールド。** この破棄を `CellLocalState::reset_incarnation()`（`actor_cell.rs:94`）に置いては
**なりません**。`reset_incarnation` は `create_now`（`executor_value.rs:3335, 3362, 3368, 3374`）、`fault_create`
（`6023`）、`finish_recreate`（`6166`）でも呼ばれており、そこでは `props` と古い `behavior` を残す必要があります。
代わりに専用の `ActorCell::clear_for_termination()` を追加し、`run_post_stop`（`executor_value.rs:3989-4012`）
**だけ**から呼びます。

`ActorCell` と `CellLocalState` で利用者の値を持つフィールドは次の 5 つです。

1. `cell.behavior`（`Option<Box<dyn Actor>>`）
2. `cell.stack`（`BehaviorStack`。今の `run_post_stop` は `executor_value.rs:3994` で新しい `BehaviorStack::new()`
   を渡すため、`cell.stack` を空にしていません）
3. `cell.local.props`（`Props` とそれが捕まえた利用者のクロージャ。今の `CellLocalState::take_local_state`
   （`actor_cell.rs:395`）は `cell.local` に残す仮の `empty` に `self.local.props` を複製するため、`props` は
   `Option<Props>` として持つか、`restore_local_state` のあとに複製を残さず取り出します）
4. `cell.local.stash`（`Vec<(u64, Envelope)>`。今は `executor_value.rs:4006` で `failure_catcher` の外で空にしています）
5. `cell.failed_message`（`Option<FailedMessage>`。今は `executor_value.rs:4009` で `failure_catcher` の外で消しています）

フックが動いている間は、仮の `empty` に `props` の複製を残します。catcher がないホストでフックが巻き戻ると、貸し出した
状態は一緒に失われますが、システムは開いたままで、次の再起動はこの複製からアクターを作るためです。

アクターが子について記録した失敗は、Pekko ではアクターの値の一部です（`ActorAdapter.scala:83`）。こちらでは #3421 から
`cell.local.child_failures` にあるため、同じ場所で、同じ `failure_catcher` の中で最初に破棄します。その外で 1 つが
panic すると、メールボックスの実行の外まで巻き戻り、スレッドプールではプロセスが終了するためです。

`restore_local_state(local)` のあと、この 5 つをすべて `cell` から取り出し、入れ子の `settle_unwind` を付けて
**`failure_catcher` の中で**順に破棄します。これにより次が成り立ちます。

- **すべての破棄は、`post_stop` と同じ 1 つの `CellFrame` の中で動く**（`executor_value.rs:4010` の `drop(frame)` より
  前）。デストラクターが最後の `ActorSystem` ハンドルを drop したり `terminate_and_run()` を呼んだりしても、
  `is_context_inside_actor()`（`executor_value.rs:2143`）が `true` を返すため、自分の `finish_terminate` が親に伝えるのを
  待ってデッドロックすることがありません。別のスレッドから尋ねても答えは同じです。デストラクターが動いている間は、
  強制終了でメールボックスが閉じられても、アクターは生きています。このフレームのあとでアクターのフレームに入ることは
  ないため、停止したアクターが再び生きていると答えることはありません（`dispatch/Mailbox.scala:199-210`）。
- **デストラクターの panic** は `post_stop` の失敗と同じ扱いになります。catcher があるホストではエラーを公開し
  （`FaultHandling.scala:254-257`）、残りのフィールドも破棄して停止を続けます。catcher がないホストでも
  `settle_unwind` が残りのフィールドを破棄してから `FinishTerminateCleanup` に巻き戻ります。
- **関連する後始末の経路も同じスライスでそろえる。**
  - `run_post_stop` のガードは、`post_stop` がどう終わっても、フレームの中で `cell.clear_for_termination()` を
    呼びます。catcher がないホストで `post_stop` 自体が panic したときは、5 つすべてがまだ `cell` に残っているため、
    `FinishTerminateCleanup::drop`（`executor_value.rs:3758-3810`）がメールボックスを閉じて親に伝える前に、ここで
    破棄されます。5 つのうち 1 つのデストラクターが panic した場合は、すでに取り出したフィールドが `None` または空
    なので、二重に破棄しません。`post_stop` の巻き戻し中にデストラクターも panic した場合、その panic はガードの中で
    止まり、呼び出し側には `post_stop` の panic が届きます。
  - `abort_rejected_router_head`（`executor_value.rs:2828-2836`）は、今 `drop(cell)` の**前に**
    `child_ended_under(&parent, head)` で子の名前を解放しています。順序を入れ替え、`drop(cell)`（`Props` の破棄）を
    終えてから名前を再利用できるようにします。`abort_unstarted_child`（`executor_value.rs:2934`）も同様に点検します。
  - ルーターの作成（`try_spawn_router`）は、この後始末より前に名前を解放してはいけません。自分が持つ `Props` は
    ヘッドを登録する前に破棄し、親がまだ予約しただけの名前は後始末に渡します。後始末が親に `Supervise` を送るのは、
    名前を解放したあとです。親は、名前が予約されている子を自分の子として受け取ってしまうためです
    （`dungeon/Children.scala:169-179`）。Pekko の親は、ここで未登録の子として報告します（`ActorCell.scala:712-727`）。
- **あとの処理はこの 5 フィールドを読まない。** `tell_watchers_we_died`、`unwatch_watched_actors`、
  `flush_deferred_replies`、`handle_invoke_failure` が使うのは監視の状態、返信、アクター参照だけです（確認済み）。
  `Props` を読むのは作成と再起動のときだけです（確認済み）。セル自体は `RunGuard::drop` まで残ります。
- **遅いデストラクター**は、遅い `postStop` と同じく親への通知を遅らせます。

**木の外で停止するアクターもあります。** 起動を取りやめたルーターの子と、親が終わったときに残っていた子には親が
いません（`executor_value.rs:444` の `orphaned_stopping`）。誰にも伝えないので `/` のほうが先に終わることが
あります。通常の終了時に `close_tables_and_boundary` がこれらを閉じるとき、[5.3](#53-強制解放) の `ForcedEnd` の
持ち分を使い、`drop` と `terminate_and_run` はその持ち分が返るまで待ちます。`when_terminated` は今と同じく待ちません。

**再起動の順序は変えません。** 再起動では古い値が残っている間にレシピが新しい値を作ります。Pekko の `newActor`
（`actor/ActorCell.scala:641-652`）と同じです。レシピが throw すると古いインスタンスが残り、停止時にその `postStop`
が動きます（`FaultHandling.scala:254`、`:278-302`）。

**Pekko との整合の考え方。** Pekko（`FaultHandling.scala:254-275`、`ActorCell.scala:737-745`）では、274 行目の
`clearFieldsForTermination()` は JVM の GC のために参照を null にするだけで、**257 行目のあとで利用者のコードは一切
動きません**。Rust では `Drop` が利用者のコードを動かします。親と監視者に伝えたあと（274 行目の位置）で `Drop` を
動かすと、`Terminated` や `ActorSystem::drop` が戻ったあとに利用者の後始末が動き、さらに 254 行目の
`catch -> publish(Error)` の外で動いてしまいます。`post_stop` の直後に `Drop` を動かすほうが、Pekko の 254–257 行目
（利用者の後始末と例外捕捉の段階）によりよく合います。代わりに、オーナー承認の `Environment` 項目を
`docs/pekko-differences/` に追加し、対応する interface の `.qnt` 仕様に `CAUTION` 注記を入れます
（[決定 1](#8-オーナーが決めること)）。

### 5.2 誰が何を待つか

#### システムの実行方式の分類（`has_background_threads`）

fraktor-rs ではディスパッチャーをアクター単位で設定できるため、実際の構成は 4 種類に分かれます。

1. **完全プール非同期システム**: ガーディアンも既定ディスパッチャーもバックグラウンドのスレッドプール上で動く
   （`default_execution_context == None` の標準スレッドプール、または 1 回限りのプローブが `Async` と判定した
   `BootstrapSetup` の `ExecutionContextExecutor`）。
2. **純粋な呼び出し側駆動システム**: `no_std`、Embassy、`wasm32`、プール／ピン留めアクターを持たない `Manual` 既定
   ディスパッチャー、あるいは `internal_dispatcher_executor_factory` のみを持つ `ChannelBoundary`（`internal_slot` の
   タスクはすでに `InternalTaskExecutor::in_flight` と `deferred_completions` で追跡されている）。
3. **`InlineTaskExecutor` を渡した `BootstrapSetup`**（`execution_context_executor.rs:51-55` の
   `ExecutionContextExecutor`）: `pool.has_default_executor()` は `true` だがバックグラウンドスレッドは 0 本
   （`internal_task_executor.rs:300-355` の 1 回限りの `runs_drop_off_thread()` プローブが `ran_inline == true` を検出し
   `Inline` としてキャッシュする）。
4. **ハイブリッドシステム**: 既定ディスパッチャーが `Manual`（そのためガーディアンは `ManualExecutor` で動き
   `is_fully_pooled()` は `false`）で、1 つ以上の子アクターが `ThreadPoolExecutor`、`ForkJoinExecutor`、
   `AffinityPoolExecutor`、`TokioDispatcherExecutor`、または `PinnedDispatcher` 上で動く。

そこで、**単一の統一述語** `SharedTables::has_background_threads(&self) -> bool` を定義します。ホットパスで
`uses_async_pool_for_drop()` を毎回動的に呼んでは**なりません**（`pool_drain_decision` / `drive_until_idle` /
`run_one` / `CallingThreadRunner::run` のたびに `internal_task_executor.rs:315-355` の `dispatch_probe(None)` を
走らせると、呼び出しごとにヒープ確保と実プローブタスク投入が発生し、さらにシャットダウン中や拒否する executor
の上で `true` から `false` へ反転するためです）。

- `DispatcherPool` の各スロットは作成時に分類します。
  - `internal_slot`（内部タスク専用）は**除外**します（`InternalTaskExecutor` がすでに追跡しているため）。
  - 標準のプールスロット（`ForkJoin`、`ThreadPool`、`AffinityPool`、`Tokio`、`Pinned`。`dispatcher_pool.rs:94-99` の
    `DispatcherPool::default_execution_context` が `None`）はバックグラウンドのアクタースロットであり、**プローブは一切
    不要**です。
  - `ExecutionContextExecutor` のスロット（`default_execution_context == Some(_)`、`BootstrapSetup::default_execution_context`
    由来）は、プール設定時またはシャットダウン前の初回確認時に `runs_drop_off_thread()` を**1 回だけ**実行し、結果を
    `AtomicU8`（`Unknown | Inline | Async`）にキャッシュします。キャッシュが `Async` のとき**だけ**バックグラウンドスレッド
    として数えます（`InlineTaskExecutor` を除外し、シャットダウン中や拒否プールでの反転を防ぎます）。
- `DispatcherPool` は単調な `AtomicBool`（`any_background_actor_attached`）を持ち、メールボックスが `PoolAttachment`
  経由で標準のバックグラウンドアクタースロット（または `Async` とキャッシュされた `BootstrapSetup` スロット）に所属した
  ときに `Ordering::Release` で `true` にします。設定だけあってアクターを 1 つも起動していない未使用カスタムプールでは
  `false` のまま、完全プールシステムでは起動時にガーディアンが所属するため即座に `true` になります。
- `has_background_threads()` は `any_background_actor_attached` を 1 回の `Ordering::Acquire` ロードで読みます
  （`default_execution_context` が `Some(_)` のときだけキャッシュ済み `AtomicU8` も参照します）。

この 1 つの述語を `PoolDrainInput` と `terminate_and_run` の**両方**で使います。

- **`has_background_threads()` が `true` のとき**（完全プール非同期システム**および**ハイブリッドシステム）:
  - `terminate_and_run` は必ず**上限付き**の `EndWait::run_bounded(self.close_limit())` を使います（Pekko の
    `close-actor-system-timeout`、`ActorSystem.scala:1137-1141`、既定 60 秒）。上限なしの `EndWait::run` には決して
    入らないため、ハイブリッドシステムが `WaitForWorkers` で永久にデッドロックすることはありません。
  - ハイブリッドシステムでの `ActorSystem::drop`（`end_on_drop.rs:70-73`）は引き続き
    `SystemRunner::Caller -> DriveHere { waits: true } -> run_bounded(limit)` を通ります。呼び出し側が手動の
    ガーディアンを駆動し、プール上の子が `receive()` を実行中の間（`work_waits == false`）は `has_threads == true` により
    `others_may_run == true` となるため、いきなり `force_release()` を呼ばず、`limit` の範囲で眠って子の完了と親への
    通知を待ちます。
- **`has_background_threads()` が `false` のとき**（純粋な手動、`no_std`、Embassy、`wasm32`、プールアクターなしの
  `ChannelBoundary`、`InlineTaskExecutor` の `BootstrapSetup`）:
  - `terminate_and_run` は `EndWait::run` を使い、ローカルの仕事と他コンテキストの駆動がなくなればすぐ戻ります。
    `InlineTaskExecutor` や手動システムで未応答の終了フックがあっても 60 秒止まることはありません。

#### コンテキスト対応の `active_drives`（入れ子駆動の自己デッドロック防止）

スレッドを持たないシステム（`!has_background_threads()`）では、別のコンテキストが同じシステムを同時に駆動することが
あります。単純な `usize` カウンターでは、外側の `run_until_idle()` / `run_one()` / `step_while_waiting()` の中から動く
`FunctionRef`、`EventStream` 購読者、カスタム `MessageQueue`、メッセージの `Drop`（アクターの `CellFrame` の外なので
`inside_own_work == false`）が `terminate_and_run()` を呼んだり `ActorSystem` を drop したりすると、自分自身の外側の
駆動を待って自己デッドロックします。

そのため、`ManualExecutor` は既存のリストロックの中に `active_drives: Vec<Option<usize>>` を持ちます。
`InternalTaskState::in_flight: Vec<Option<usize>>`（`internal_task_executor.rs:54-74`）と同じ方式です。

- `drives_of_others` は `*entry != Some(current_context)` を満たす要素数を数えます（`context_id()` が `None` の単一
  コンテキスト `no_std` ホストでは `0` を返します）。
- 巻き戻り安全な `DriveGuard` が開始時に呼び出し元のコンテキスト ID を追加し、drop 時に一致する 1 件を取り除き、
  眠っている呼び出し側があればロックの外で `EndSleepers` を起こします。
- **対象となる入口**: `drive_until_idle`（`run_end_until_idle` / `run_until_idle`）、`run_one`
  （`run_one_manual_ready`）、`drain_manual_system_work`、`drive_at_most`、`run_system_work_until_started`、
  `WeakActorSystem::step_while_waiting`、`CallingThreadRunner::run`（`calling_thread/manual_executor.rs:219-227`）、
  `receive_directly_in_run`。
- **オーバーヘッドの限定**: `has_background_threads()` が `true` のときは `active_drives` の更新を一切行いません。
  プール上のシステムにいる `CallingThreadDispatcher` アクターはロックのコストを**ゼロ**に保てます。呼び出し側駆動
  （`!has_background_threads()`）のシステムでは、`CallingThreadRunner::run` が 1 回の呼び出し側ディスパッチにつき
  リストロックを 2 回（開始と終了）取得します。

#### `PoolDrainInput` と `PoolDrainDecision::decide`（Aeneas の単一抽出）

`tools/lean/targets/PoolDrain.json:20` は
`crate::executor::pool_drain_decision::PoolDrainDecision::decide` を起点に抽出するため、`live_work: usize` を次の 4 つの
入力に置き換えて `PoolDrainInput` に直接渡し、Aeneas が 1 つのターゲットで判定全体と証明を抽出できるようにします。

```rust
pub struct PoolDrainInput {
  pub work_waits: bool,
  pub inside_own_work: bool,
  pub end_is_over: bool,          // 下の 3 つと合わせて live_work を置き換える
  pub forced_shares_out: usize,   // 残っている ForcedEnd の持ち分（5.3）
  pub has_threads: bool,          // SharedTables::has_background_threads()
  pub drives_of_others: usize,    // count_other(&active_drives, current_context)
  // in_flight_workers, deferred_completions, end_held, end_left, end_due, completed_since_drive は変更なし
}
```

`PoolDrainDecision::decide` の中で次を計算します。

```rust
let others_may_run =
  input.forced_shares_out > 0
    || (!input.end_is_over && (input.has_threads || input.drives_of_others > 0));
```

`forced_shares_out > 0` を `!end_is_over` の外に置いている理由が重要です。`end_is_over()` が `true` になったあとでも
（たとえば `force_release()` の直後や、`/` が終わったあとで `orphaned_stopping` のアクターがまだ動いているとき）、
`forced_shares_out > 0` であれば別のスレッドがセルを実行中であり、その持ち分がゼロになるときに眠っている側を起こします。
判定順序は今と同じく `inside_own_work` が先なので、アクターの中の呼び出し側が自分を待つことはありません。

| 呼び出し | 今 | このあと |
| --- | --- | --- |
| 完全プール非同期システムの `drop` | 終了し、数がゼロになるまで。上限あり | `end_is_over()` かつ `forced_shares_out == 0` まで。上限あり |
| ハイブリッドシステム（手動既定＋プール／ピン留め子）の `drop` | 数を使った `DriveHere`。上限あり | `DriveHere`（`run_bounded`）。`has_threads == true` でプールの子を上限まで待ってから `settle` |
| 純粋な呼び出し側駆動／`InlineTaskExecutor` の `drop` | 終了し、数がゼロになるまで。上限あり | `end_is_over()` かつ `forced_shares_out == 0` まで。上限あり |
| 完全プール非同期またはハイブリッドシステムの `terminate_and_run` | 動かすものがなくなるまで。上限なし | `run_bounded`。`end_is_over()` かつ `forced_shares_out == 0` まで。**上限は `close` と同じ** |
| 純粋な呼び出し側駆動／`InlineTaskExecutor` の `terminate_and_run` | 動かすものがなくなるまで | 変更なし（未応答フックで 60 秒止まらない） |
| アクターの中での `terminate_and_run` | 待たない | 変更なし |

**ルートガーディアン失敗（`!abandoned`）と `callbacks_rejected`。**

- Pekko（`ActorRefProvider.scala:455-494`、`system_termination_contract.qnt:374`）では、`/` が失敗してもシステムは
  開いたまま、`when_terminated` も未完了のままです。今の fraktor では `s.abandoned == false` のとき
  `release_abandoned_dead_end()`（`executor_value.rs:2263-2271`）が何もしないため、`routes_closed` も `end_is_over()`
  （`executor_value.rs:2091-2095`）も `false` のままです。数をなくしたままだと、プール上で `/` に `Kill` を送ったあとの
  `terminate_and_run()` が 60 秒止まってしまいます。
- **修正**: `end_is_over()` は次のいずれかで `true` を返します。
  1. `self.termination.is_completed()`
  2. `self.end_flags.callbacks_rejected()`
  3. `self.bubble_walker.has_failed() && (self.end_flags.routes_closed() || self.all_guardians_inactive())`
     （`EndFlags` に `SeqCst` のフラグ `root_failed_settled` を置き、`bubble_walker.has_failed()` と
     `all_guardians_inactive()` が両方そろった瞬間に立て、`!abandoned` のときも眠っている側を起こします）。
  `ActorSystem::drop` は引き続き `s.abandoned = true` を立てて `release_abandoned_dead_end()` / `EndWait::settle` から
  `force_release()` を呼ぶため、drop 時のルート閉鎖は変わりません。
- **`callbacks_rejected` が起きたとき**: `callbacks_rejected` は `cleanup_tables_and_boundary` より前に `SeqCst` で
  立てられます（`executor_value.rs:2212`）。`ActorSystem::drop` では `wait_for_pooled_drop` が `true` を返し、
  `EndWait::settle`（`end_wait.rs:202-215`）が `force_release()` を呼びます。`force_release()` のあと、`EndWait::settle`
  は残っている `forced_shares_out`（まだ動いている `orphaned_stopping` アクターの分）がゼロになるまで、`limit` の残り
  時間の範囲で待ちます（上限超過済みまたは時計なしのホストではすぐ戻ります）。`terminate_and_run` は `settle` を呼ばず、
  Pekko と同じく未完了の future を返します（`ActorSystem.scala:1335-1342`、`Dispatcher.scala:103-118`）。

**待つ範囲に入らないもの。** 最後のタスクを終えたスレッドは、そのあとメールボックスを離れ、システムへの参照を
返します。これは `drop` が戻ったあとになることがあります。そこで `post_stop` が動くことも、アクターの値が破棄される
こともありません。Pekko も同じで、`whenTerminated` はディスパッチャーのスレッド上で完了し、そのスレッドはその後も
動き続けます。受け入れ条件 6 は、すべての `post_stop`、すべてのアクターの値、すべての終了コールバック、そして強制解放
や木の外で動いているセル（`CellSlot` + `ForcedEnd`）を待つ、と読みます（[決定 3](#8-オーナーが決めること)）。

**誰が起こすか、およびメモリ順序。** 呼び出し側はシグナルを登録し（`SettleAttention::set_sleepers(true)` を
`Ordering::SeqCst` で書く）、そのあと `look()` で各条件を読みます。`look()` が読むすべての状態変更は、次のどちらかを
守ります。

- ロックなしのフラグは書き込み側・読み込み側ともに `Ordering::SeqCst` を使う（`EndFlags` の `callbacks_rejected`・
  `routes_closed`・`root_failed_settled`、`ForcedEnd::shares`、`boundary_poll_owner`、`SettleAttention::sleepers`）。
- ロックで守られた状態変更（`inner`、`ManualExecutor::tasks`、`TerminationSlot`、`InternalTaskState`）は、ロック解放後の
  `EndSleepers::wake()` の先頭で `fence(Ordering::SeqCst)` を挟んでから `has_sleepers()`（`Ordering::SeqCst`）を読む。
  これにより、C++11/Rust メモリモデルおよび Loom 上で、ロック解放と `has_sleepers()` の順序逆転による取りこぼしを防ぎます。

| `look()` が読む対象 | 変更のあとで起こす役（ロックの外） |
| --- | --- |
| 一覧のタスク | 追加した側（今もある） |
| 内部タスク（`queued`、`in_flight`、`deferred`） | `InternalTaskExecutor`（今もある） |
| `end_is_over()`（`termination`、`callbacks_rejected`、`routes_closed`、`root_failed_settled`） | 完了させた側（今もある）。**追加**: `callbacks_rejected` の `SeqCst` 書き込み、`force_release` の閉鎖、および `bubble_walker.has_failed() && all_guardians_inactive()` が成り立ったときの `BubbleWalker` の `DeathWatchNotification(/)` とガーディアンの `finalize_actor_node`（`!abandoned` でも起こす） |
| `drives_of_others`（`ManualExecutor::active_drives`） | **追加**: 駆動を抜けるときの `DriveGuard::drop`（眠っている側がいるとき） |
| `boundary_poll_owner` | **追加**: `0` を `SeqCst` で書いた直後の `BoundaryPollGuard::drop` |
| `driving_termination_callbacks` | **追加**: `drive_termination_callbacks` の**通常終了**（`executor_value.rs:4216, 4231` で `driver.armed` を下ろす経路）と `TerminationCallbackDriver::drop`（`6764-6774`）の巻き戻り終了の**両方** |
| `deferred_completion_contexts` | **追加**: `DeferredCompletionContextGuard::drop`（`executor_value.rs:6777-6793`）。`force_release()`（`2278`）と `execute_termination_callbacks_and_complete()`（`2231`）では `close_forcibly()` / `CompleteTerminationOnDrop` の**あと**に drop される |
| `forced_shares_out`（`ForcedEnd`） | **追加**: `route_rest` と `drop(seat)` のあとで `ForcedEnd` の持ち分をゼロにした側 |
| 次のタイマー | より早いタイマーを入れたコンテキスト（今もある） |

今は `WakeWaiters` が予約数ゼロの時点で起こすので、追加行の取りこぼしが隠れています。数がなくなったあとは各行が
自分の起床処理を持ち、Quint モデルにそれぞれ対応する壊した版を用意します。

### 5.3 強制解放

強制解放は、時間内に終わらなかったシステムを閉じます。その時点で、スレッドがアクターの中にいることがあります。
今の `when_terminated` は、そのスレッドがセルを破棄してから完了します。これは
`force_release_closes_routes_and_drops_active_cell_once_delivery_returns`（`executor_value_test.rs:10164`）が固定している
動作です。全実行の数をなくしても、この動作を保ちます。

#### 1. `ForcedEnd` の所有権（`Weak` の upgrade 失敗なし・循環参照なし）

`ForcedEnd` は `kernel/executor/end/forced_end.rs` に置き、次を所有します。

- `shares: AtomicUsize`（すべてのアクセスが `Ordering::SeqCst`）
- `closed: AtomicBool`（`cleanup_tables_and_boundary` 開始時に `Ordering::SeqCst` で立てる）
- `pending: LockCell<Option<(TerminationFuture, Terminated)>>`（強制終了の完了予約）
- `sleepers: Arc<EndSleepers>`

`ForcedEnd` は `SharedTables`、`ManualExecutor`、`Mailbox` のいずれへの参照も持たないため、循環参照は生じません。
各 `Mailbox` は `forced_end: Option<Arc<ForcedEnd>>` を持ちます。メールボックス作成時に 1 回だけ複製され、開いている
メールボックスの通常実行では一切触りません。`Mailbox` が強い参照 `Arc<ForcedEnd>` を持つため、`ActorSystem` が drop
されて `ForceReleaseOnDrop::drop`（`executor_value.rs:6948`）が `clear_self_keep_alive()` を呼んだあとでも、最後に残った
セルの保持者が確実に `shares` を減らし、利用者が握っている `TerminationFuture` を完了させ、`EndSleepers` を起こせます。

#### 2. 7 状態の `CellSlot` 状態機械（自己クローズ・再利用・巻き戻りの競合を解消）

`CellSlot<C>`（`kernel/dispatch/mailbox/cell_slot.rs`）は、1 つの `AtomicPtr<C>` に互いに排他的な 7 状態を表現します。
非 null の 6 つの番兵 static（`UNINSTALLED_MARK`、`BORROWED_MARK`、`ZST_PRESENT_MARK`、`CLOSED_OUT`、
`CLOSED_WITH_SHARE`、`CLOSED_DONE`）には、`cell_slot.rs:34-40` のように同じ `0u8` を並べるのではなく、互いに異なる値
（`1u8..=6u8`）または `AtomicU8` static を使い、LTO や 32 ビット `thumbv7em` で LLVM の定数マージ／ICF により 2 つの
番兵アドレスが統合されるのを防ぎます。

| 状態 | 意味 |
| --- | --- |
| `UNINSTALLED_MARK` | `Mailbox::install_cell` が呼ばれる前の `Mailbox::cell` の初期状態（`CellSlot::uninstalled()`）。`lent` と `link` は今までどおり `CellSlot::new(None)`（初期値 `empty_ptr()`）で `release()` を直接呼ぶ |
| `Present(ptr)`（または `ZST_PRESENT_MARK`） | セルが開いたスロットに収まっている |
| `empty_ptr`（`null`） | セルが実行に持ち出されている（または `lent` / `link` の空の開いたスロット） |
| `BORROWED_MARK` | `with_cell_mut` がセルを短時間借りている |
| `CLOSED_OUT` | 実行または借用がセルを持ち出している間に、メールボックスが自己クローズした（`Mailbox::close()`）。`ForcedEnd` の持ち分はまだ付いていない |
| `CLOSED_WITH_SHARE` | 実行または借用がセルを持ち出している間に閉じられ、ちょうど 1 つの `ForcedEnd` 持ち分がその保持者に割り当てられている |
| `CLOSED_DONE` | 終端状態。スロットは永久に閉じており、セルを持ち出している保持者はいない |

遷移は次のとおりです。

1. **`Mailbox::install_cell`** は `self.cell.install(seat)`（CAS `UNINSTALLED_MARK -> raw`）を呼びます。すでに閉じていた
   （`CLOSED_DONE`）場合は `Some(seat)` が返るので、`ForcedEnd` の持ち分には触れず `route_rest` と `drop(seat)` を行います。
2. **自己クローズ（`Mailbox::close()` -> `CellSlot::close()`）**:
   - `Present(ptr)` -> `CLOSED_DONE`（`Some(cell)` を返す）。
   - `UNINSTALLED_MARK` -> `CLOSED_DONE`（`None` を返す）。
   - `empty_ptr` | `BORROWED_MARK` -> `CLOSED_OUT`（`None` を返す。保持者がまだセルを持っている）。
   - `CLOSED_OUT` | `CLOSED_WITH_SHARE` | `CLOSED_DONE` -> **何もしない**（`CLOSED_WITH_SHARE` を上書きしない）。
3. **強制／表クローズ（`Mailbox::close_for_forced_end()` -> `CellSlot::close_with_share()`）**:
   - `close_tables_and_boundary`（および `close_left_behind_end`）はまず `self.status.become_closed()` を呼んで、勝った
     場合だけキュー／システムメッセージ／チーム／リンクの 1 回限りの排出を行い、**`become_closed()` の成否にかかわらず
     無条件で** `self.cell.close_with_share()` を呼びます（自己停止中のアクターが `queued_to_dead_letters`、
     `tell_watchers_we_died`、`unwatch_watched_actors`、`run_termination_callbacks`、カスタムキューの `Drop` を実行している
     途中でも取り逃しません）。
   - CAS ループの前に、クローズ側が `ForcedEnd` の持ち分を `+1`（`Ordering::SeqCst`）します。
   - `Present(ptr)` -> `CLOSED_DONE`: 持ち分を `-1` して戻し、`Some(cell)` を返す。
   - `UNINSTALLED_MARK` -> `CLOSED_DONE`: 持ち分を `-1` して戻し、`None` を返す。
   - `CLOSED_DONE` | `CLOSED_WITH_SHARE`: 持ち分を `-1` して戻し、`None` を返す。
   - `empty_ptr` | `BORROWED_MARK` | `CLOSED_OUT` -> `CLOSED_WITH_SHARE`: **`+1` の持ち分を維持する**。
4. **セルの返却（`Mailbox::release_cell` と `with_cell_mut` の `ReturnBorrowed::drop`）**:
   - 高速経路（開いたスロット）: CAS `empty_ptr -> raw`（または `BORROWED_MARK -> raw`）。成功すれば終了し、通常実行では
     `ForcedEnd` に一切触りません。
   - 低速経路（スロットが `CLOSED_OUT` または `CLOSED_WITH_SHARE`）:
     - 外側の `Drop` ガード `FinishClosedCellGuard { slot, forced_end }` を張る。
     - スロットを `CLOSED_OUT` / `CLOSED_WITH_SHARE` から遷移させる**前に**、`self.route_rest(&mut seat)` と `drop(seat)` を
       実行する。
     - `FinishClosedCellGuard::drop` の中（`drop(seat)` が panic しても必ず動く）で、`slot` をアトミックに `CLOSED_DONE` へ
       swap する（`Ordering::SeqCst`）。前の状態が `CLOSED_WITH_SHARE` なら `forced_end.release_share()` を呼ぶ。
   - `swap(CLOSED_DONE)` が `drop(seat)` の**あと**に動くため、`close_with_share()` が自己停止中アクターの `drop(seat)` と
     競合しても、`CLOSED_OUT -> CLOSED_WITH_SHARE` に格上げして `drop(seat)` 完了まで待つか、`drop(seat)` 完了後の
     `CLOSED_DONE` を観測するかのどちらかしか起きません。
   - すべてのセル返却箇所（`run.rs:366` の `RunGuard::drop`、`cell_slot.rs:195` の `ReturnBorrowed::drop`、
     `executor_value.rs:2503, 2533` の `receive_taken`、`2580, 2586` の `read_failed_directly`、`2482` の
     `take_suspended_cell`、`3441` の `run_calling_thread_child_stops`）が `Mailbox::release_cell` または
     `Mailbox::with_cell_in_slot` を通るため、全箇所が同じ巻き戻り安全な「drop してから持ち分を返す」順序を守ります。
5. **番兵の持ち分**: `close_tables_and_boundary` は自分用の番兵持ち分 1 つから始め（強制クローズ時は `ForcedEnd::pending`
   も設定し）、最後にその番兵持ち分を返します。`ForcedEnd::shares` をゼロにした側が、すべてのロックの外で `pending` を公開
   （`when_terminated` を完了）し、`EndSleepers` を起こします。

#### 3. 未登録メールボックスと遅れて孤立する子の漏れをすべて塞ぐ

通常のアクター作成でシステム全体のロックを取らない原則（`children.rs:22`、`spawn.rs:593`）を守ったまま、
`close_tables_and_boundary` からの漏れをすべて塞ぎます。

1. **親の `ChildrenHub` での `make_queue` 前・プールルーター作成中の追跡**:
   - `ChildStats::Reserved`（`children/child_stats.rs:27-32`）を拡張し、未確定の名前予約が作成中ハンドル
     （`Spawning(ActorRef)`）を持てるようにします。`child()` / `children()` / `installed_children` からは見えないままで、
     `ReservedName::drop` での名前解放も変わりません。
   - 親自身の `ChildrenHub` ロックの中で（システム全体のロックは取らずに）、`finish_new_ref` が `mailbox.make_queue(&self_ref)`
     を呼ぶ**前**（`spawn.rs:435-445`、`actor_queue.rs:51-52`）、`queue_create` / `install_actor` の**前**（`spawn.rs:607-625`）、
     および `attach_pool_head` / `start_pool_routees_holding` の**前**（`routing.rs:688-735`、`attached_actor.rs:64-90`）に
     `Spawning(self_ref)` を記録します。親の `ChildrenHub` がすでに `terminated` か `self.is_terminated()` なら即座に拒否し、
     カスタムキュー工場やルーティーが動き出す前にメールボックスを閉じます。
   - `ChildrenHub::clear_on_terminate()`（`children/hub.rs:442-458`、内部は `container.rs:407-420` の
     `ChildrenState::clear_on_terminate`）は `terminated = true` を立て、`ReservedName::drop` 用の未確定予約枠を保った
     まま `(children, spawning, fn_refs, deferred)` を分けて返します。`spawning` を登録済みの `children` から分けることで、
     `drain_trees` は `children` と `spawning` の**両方**をたどり（作成中の全アクター、作成中のプールヘッド、そのヘッドの
     `ChildrenHub` に付いた全ルーティーを `close_with_share()` で閉じる）、通常のアクター停止（`finalize_actor_node`、
     `abort_rejected_router_head`、`abort_unstarted_child`）は登録済みの `children` だけを後始末します。これにより、
     `Mailbox::started` の既定値が `true`（`mailbox.rs:265`）である未接続の作成中アクターに対して `mark_left_parent()` や
     `stop()` を誤って呼ぶのを防ぎつつ、`note_actor` 側が `state.terminated == true` で作成中アクターを安全に拒否・中断
     します。排出済みのプールヘッドの下に新しく登録しようとするルーティーも `terminated = true` を見て起動前に中断します。
   - 親の `ChildrenHub` を持たない `install_unparented_test_actor`（`spawn.rs:633`）は、`make_queue` / 起動の前に `inner`
     ロック下で `s.tables_closed` を確認して登録します。
2. **`orphaned_stopping` と `close_left_behind_end` の受け渡し競合を塞ぐ
   （`executor_value.rs:2873-2881`、`2979-3006`、`5121`）**:
   - `ExecutorState`（`inner` ロック内）に `tables_closed: bool` と、終了時のまれな経路専用の `active_orphan_handoffs` を
     追加します。
   - `OrphanHandoffGuard` が `clear_on_terminate()` / `remove_child()` から `release_leftover_children`（および
     `leave_started_router_head` / `abort_rejected_router_head` / `abort_unstarted_child`）までの狭い区間を囲みます。通常の
     アクター作成はこれに一切触りません。
   - `close_tables_and_boundary` が（番兵の `ForcedEnd` 持ち分を持ったまま）`inner` ロックを取ったとき、不可分に
     `s.tables_closed = true` を立て、`s.orphaned_stopping` を取り出し、進行中の各 `OrphanHandoffGuard` に `ForcedEnd` の
     持ち分を 1 つずつ付けます（そのガードの drop 時に返却します）。
   - `OrphanHandoffGuard::enter` が `inner` ロック下で `s.tables_closed == true` を観測したとき
     （`executor_value.rs:5120` の `s.tables_closed = true` から `5125` の `drain_tree_for_stop_all` が親の `ChildrenHub` を
     たどるまでの区間、たとえば `FinishClosedCellGuard` を持たない外部スレッドの `routing.rs:733` `leave_started_router_head`
     との競合を塞ぐため）、`forced_end.try_add_share_while_nonzero()`（CAS `shares > 0 -> shares + 1`、`Ordering::SeqCst`）を
     呼びます。
     - `Ok` の場合: `OrphanHandoffGuard` が `close_left_behind_end` を終えて drop される（その 1 持ち分を返す）まで
       `ForcedEnd::shares` は `>= 1` に保たれます。
     - `Err`（`shares == 0`）の場合: `close_tables_and_boundary` が番兵の持ち分を返し終えており（木全体の全 `ChildrenHub`
       に対する `drain_tree_for_stop_all` の完了と happens-after にある）、`head` とそのルーティーはすでに閉じられています。
   - `s.tables_closed == true` のあとでは、`leave_started_router_head` と `release_leftover_children` は
     `s.orphaned_stopping` への新規挿入を拒否して直ちに `close_left_behind_end` を呼び、対象アクターをすべて
     `Mailbox::close_for_forced_end()`（`ForcedEnd` 持ち分付き）で閉じます。ガード（または親アクター自身の
     `FinishClosedCellGuard`）が自分の持ち分を返す**前に**子の持ち分が足されるため、遅れたルーティーや残った子が
     動いている間に `ForcedEnd::shares` がゼロになることはありません。
3. **呼び出し側スレッドの競合ループ（`mailbox.rs:522`）**:
   - `dispatch_calling_thread` は `mailbox.is_closed() || mailbox.forced_end_is_closed()` を調べます。低速な競合ループ上で
     `ForcedEnd::closed`（`Ordering::SeqCst`）を読むため、強制解放時に空回りしている送信側がすぐ抜けます。

すぐに `when_terminated` を完了させるほうが簡単です。オーナーが承認した `2778-drop-of-a-system.yaml` の文面も待つことは
約束していません。ただし、アクターがまだ `receive()` を処理しているのに `when_terminated` が完了することになるため、
このページでは `CellSlot` + `ForcedEnd` で待ち続けることを勧めます（[決定 4](#8-オーナーが決めること)）。

### 5.4 プラットフォームとモジュール配置

| 対象 | 影響 |
| --- | --- |
| `no_std`、`thumbv7em` | 実行 1 回あたりのアトミック操作が 1 対減る。`active_drives` は既存の一覧ロック内の `Vec<Option<usize>>`（単一コンテキストホストでは要素 0、プールシステムでは更新しない）。新しいクレート依存はない |
| Embassy | 呼び出し側駆動（`has_background_threads() == false`）。今の規則のまま |
| `wasm32` | 同上。ブロックできないホストでは今と同じくすぐ戻る |
| スレッドはあるが時計がないホスト | 上限を守れないので、今の `drop` と同じく `run_bounded` がすぐ戻る |

**モジュール配置と `syn-check`（`package-cohesion`、`type-per-file`、`module-wiring`、`hand-over-order`）。**
`kernel/dispatch/mailbox/` と `kernel/executor/` は、どちらも今ちょうど `package-cohesion` の上限 20 リーフモジュールに
達しています（`tools/syn-check/cohesion.lock` は空）。`reservation_tracker.rs` が残っている段階でどちらかのディレクトリに
直接リーフファイルを追加すると `package-cohesion` に違反します。

そのため、新しい終了調整の型はディレクトリ付きサブモジュール `kernel/executor/end/` に置きます（`kernel/executor/end.rs`
はブランチモジュールなので `kernel/executor/` のリーフ数は増えません）。

- `kernel/executor/end.rs`（`module-wiring` に従い `mod x; pub(crate) use x::X;` で子のリーフを配線）
- `kernel/executor/end/forced_end.rs`（`ForcedEnd`、スライス 2 で追加）
- `kernel/executor/end/end_sleepers.rs`（`EndSleepers`、スライス 3 で追加）
- `kernel/executor/end/end_flags.rs`（`EndFlags`、スライス 3 で追加）

`settle_attention.rs` は `kernel/executor/` に残します（ベース側チェッカーでの移動エラーを避け、
`executor_value.rs:927, 943, 5089` と `fatal_run_end_mbt_test.rs:276` が使い続ける `raise_end` / `is_end_raised` を
維持します）。`kernel/executor/` は一貫して 20 リーフのまま、`kernel/dispatch/mailbox/` はスライス 1–3 で 20 リーフ、
スライス 4 で `reservation_tracker.rs` を削除して 19 リーフになり、`kernel/dispatch/calling_thread/` も `work_share.rs` と
`counted_task.rs` の削除で 2 つ減ります。`EndSleepers` はポートの `LockFactory` からロックを取り、新しい依存も
`kernel` からアダプターへの参照も増えません。

**`hand_over_order.rs` の `syn checker at the base` 対策。**
`tools/syn-check/src/rules/hand_over_order.rs:28-31` は `reservation_tracker.rs`（`release`、`live`）を固定で監視しており、
ファイルまたは関数が消えると失敗します。CI の必須ジョブ `syn checker at the base`（`.github/workflows/ci.yml:630-650`、
`scripts/syn_check_at_base.sh:32`）は**ベースコミットの** `syn-check` を PR の作業ツリーに走らせるため、同じ PR で
`reservation_tracker.rs` の削除と `hand_over_order.rs` の編集を同時に行うと必ず CI が失敗します。

スライス順でこれを確実に解消します。

- **スライス 2**: `kernel/executor/end/forced_end.rs` を `hand_over_order.rs` の `GUARDED` に追加します
  （`tools/syn-check/tests/hand_over_order.rs`、`notes/hand-over-order.md`、`README.md` も更新）。`reservation_tracker.rs`
  はそのまま残します。
- **スライス 3**: `end_flags.rs`、`end_sleepers.rs`、`SettleAttention::{set_sleepers, has_sleepers}`（`set_sleepers` を
  `Ordering::SeqCst` に統一）を `GUARDED` に追加し、**`reservation_tracker.rs` をディスク上に残したまま `GUARDED` から外します**
  （`tests/hand_over_order.rs`、`notes/hand-over-order.md`、`README.md` も更新）。ベース側のチェッカーもスライス 3 側の
  チェッカーも両方通ります。
- **スライス 4**（スライス 3 が入った `main` を基準にする）: `reservation_tracker.rs`、`reservation_tracker_test.rs`、
  `work_share.rs`、`counted_task.rs` を削除し、`tools/kernel-loom-tests/src/wake_up.rs:36` と `end_waits.rs:39` の
  `WATCHED` から `mailbox/reservation_tracker.rs` を外します。ベースとなるスライス 3 の `hand_over_order.rs` はすでに
  `reservation_tracker.rs` を監視していないため、`syn checker at the base` が通ります。

## 6. そのあとにできること

次の 2 つは、#2480 を閉じるためには必要ありません。それぞれ別のプルリクエストにします。

### 6.1 一覧のチケット

プールのメールボックスは、もう一覧を通りません。一覧のチケットが残っているのは、境界から来る封筒のためです。#2446 の
スライス B の後半が、この封筒をなくします。これは **`main` に入っていません**。2026-12-31 の時点で、開いている
プルリクエストもありませんでした。取り込まれると、次のものは使われなくなります。`SlotRunner::run_ticket`、
`Queued::Ticket`、`Handed`、`ParkUnlessTaken`、`park_ticket`、`hand_parked_tickets_over`、`has_parked_tickets`、
`DispatcherPool` の `parked` の表です。

スライス 1 から 4 は、このブランチに依存しません。取り込まれるまでは、一覧にある封筒は待っているタスクとして扱い、
取り出された封筒はその駆動に属するものとします。宛先が処理中で待たされている封筒は、宛先を動かしている
コンテキストに属します。

### 6.2 待機中の実行を表すワード

`WaitingRunWord` は、タスクが外に出ていることをメールボックスに記録します。役目は、数を 1 回だけ減らすようにする
ことです。数がなくなると、プールの実行では守るものがなくなり、タスクは Pekko の `run` と同じ動作にできます。
メールボックスが閉じていれば終わる、という動作です。2 回目の拒否にある落とし穴もなくなります。今は、`set_as_idle`
より前にタスクを破棄しないと、次の送信側の実行を取ってしまいます。

ただし、読む側が 1 つ残っているので、計画には入れず候補とします。`has_queued_run_for` はこのワードを見て、呼び出し側
スレッドで動くメールボックスの実行が、もう向かっているかどうかを調べます（`mailbox.rs:548`）。そこで空回りしている
送信側には、先に別の答えが要ります。ビット `IN_TABLE` についても、メールボックスを作る場所をすべて確認する必要が
あります。ワードをなくすときは、`WaitingRun.lean`、domain の型、モデルの該当部分も同じプルリクエストで削除します。

## 7. スライス

数を読む側を先に減らし、書く側を最後に消します。これで、どのスライスのあとでも `main` は動きます。互換用の
仮のコードは要りません。ポイントはコード、Quint `0.2.0` の移行・分離、Lean、Loom 検証を含めた見積もりです。

| 番号 | プルリクエスト | ポイント | 終わったあとの `main` |
| --- | --- | --- | --- |
| 1 | 親に停止を伝える前にアクターの値を破棄する（`clear_for_termination`、`CellFrame`＋`failure_catcher`、関連後始末、新規 `0.2.0` 仕様、必要に応じ `pekko-differences`＋`CAUTION`） | 5 | 数は残るが、値のためにはもう要らない |
| 2 | `CellSlot`＋`ForcedEnd` による強制解放と作成中／孤立引き継ぎの網羅（`kernel/executor/end/forced_end.rs`、7 状態 `CellSlot`、`ChildStats::Reserved(Spawning)`、`OrphanHandoffGuard`、新規 `0.2.0` 仕様、Loom 4 モデル） | 8 | 数は `when_terminated` の完了にも、実行の拒否にも使われない（用途 4、5、6） |
| 3 | 数を使わずに待つ（`has_background_threads`、コンテキスト対応 `active_drives`、`EndSleepers`/`EndFlags`、全起床修正、ルート失敗の `end_is_over`、`PoolDrain` Lean＋カバレッジ、`pool_drain_idle` 分離＋`0.2.0` 移行、`hand_over_order.rs` 準備、`issue-2480-end-waits-for-work.{md,ja.md}` 書き直し） | 13 | 数を読む側がなくなる（用途 1、2、3、7）。`hand_over_order.rs` は `reservation_tracker.rs` を監視しない |
| 4 | `ReservationTracker`、`WorkShare`、`CountedTask`、`2480-count-of-live-work.yaml` の削除。`dispatcher_direct_run*` 3 仕様の `0.2.0` 移行＋`direct_run_rules`・`direct_run_mbt_test.rs` 更新。`2778-drop-of-a-system.yaml` 更新。ベンチマーク | 8 | `2480-count-of-live-work.yaml` を削除する |
| 後日 | 一覧のチケット（[6.1](#61-一覧のチケット)） | 8 | #2446 のあと |
| 後日 | 待機中の実行を表すワード（[6.2](#62-待機中の実行を表すワード)） | 5 | スライス 4 のあと |

スライス 4 では `2778-drop-of-a-system.yaml` も更新します。システムの drop の動作はオーナーが承認しているため項目自体は
残りますが、現在は #2480 を挙げて数の残作業を書いています。スライス 4 では変更の前後で送信レイテンシも比べ、待機中の
アクター 1 つの場合と複数アクターが競合する場合の数値を報告します。

### 7.1 スライスごとの検証

| スライス | Quint・ロックファイル・リプレイ（`mode: "quint-connect"`） | Lean | loom | 実際の経路でのテスト |
| --- | --- | --- | --- | --- |
| 1 | 専用の新しい `0.2.0` 仕様 `crates/actor/kernel/specs/impl/actor_value_drop_impl.qnt` を interface 契約と組で追加（1,727 行のレガシー `actor_termination_impl.qnt` には触らない）。決定 1A 承認時は `docs/pekko-differences/` 項目と interface `.qnt` の双方向 `CAUTION` 注記を追加。壊した版: `valueGoesAfterTheParent`、`cleanupDropsTwice`、`unwindTellsTheParentFirst`、`panicOfTheValueStopsTheEnd`、`abortedHeadFreesNameBeforeDrop`、`unnotedHeadFreesNameBeforeDrop`、`parentIsToldBeforeTheNameIsFree`、`unwindingAbortKeepsTheName` | なし（純粋な判定を含まない） | なし | std の 2 種類のプールで、監視者が `Terminated` を受け取ったとき値が破棄済みであること。catcher あり／なしホストでのデストラクター panic（catcher ありでは、記録した子の失敗の値も）。`CellFrame` 内のデストラクターから `terminate_and_run` / `ActorSystem` drop を呼ぶケース。catcher なしホストでの `post_stop` panic。`abort_rejected_router_head` で名前再利用前に `Props` が破棄されること（executor がヘッドまたはルーティーを拒んだとき、resizer が失敗したとき）。catcher なしホストでフックが巻き戻ったあとの再起動。新しい子が古い子のポートを使えること |
| 2 | 専用の新しい `0.2.0` 仕様 `crates/actor/kernel/specs/impl/cell_slot_force_release_impl.qnt` を `system_termination_contract.qnt` と組で追加。壊した版: `closerAddsAfterTheExchange`、`ownStopGivesBack`、`emptySlotCountsAsOut`、`borrowerKeepsItsShare`、`selfCloseOverwritesClosedWithShare`、`shareReleasedBeforeCellDrop`、`unfiledActorEscapesForcedClose`、`orphanHandoffAfterTablesClosed` | なし | 強制クローズ対 `release_cell`、対 `with_cell_mut`（`ReturnBorrowed`）、対 `install_cell`、対自己 `close()`（`CLOSED_OUT` -> `CLOSED_WITH_SHARE`） | 動作中セルの強制解放テストを維持。強制クローズ中のアクター／プールルーター作成。`note_actor` 前にカスタムキュー工場が `self_ref` を公開するケース。`s.tables_closed = true` と `drain_tree_for_stop_all` の間で競合する遅れた `orphaned_stopping` 引き継ぎ。`ActorSystem::drop` が `self_keep_alive` を消したあとの `TerminationFuture` 完了 |
| 3 | `pool_drain_idle_impl.qnt` を分離（`spec-separation.lock:137`）し、`pool_drain_idle_impl.qnt`（`spec-version-legacy.lock:205`）と `system_end_waits_impl.qnt`（`spec-version-legacy.lock:220`）の両方を `0.2.0` へ移行。`system_end_waits_rules`（`system_termination_contract.qnt:1027-1057`）、`hookWaitsAndReturnsTest`（`system_end_waits_impl.qnt:400-409`）、`system_end_waits_mbt_test.rs` を更新。壊した版: 起床表の追加行ごとに 1 つ（`deferredCompletionContextGuardIsSilent`、`normalCallbackDriverExitIsSilent`、`rootFailureWhileNotAbandonedHangs` を含む）と `quietPoolCountsAsOver`、`actorOutsideTheTreeIsForgotten` | `PoolDrain`（`tools/lean/targets/PoolDrain.json`）を `PoolDrainDecision::decide` から抽出（`PoolDrainInput` に `end_is_over`、`forced_shares_out`、`has_threads`、`drives_of_others` を配置）。`PoolDrain/Spec.lean`、`PoolDrain/Proofs.lean`、`public-api-coverage.tsv`、`public-api-evidence.json` を更新 | `end_waits`: 登録（`SeqCst`）、確認、ロックなし／ロック付き変更＋`SeqCst` フェンス、起床（`DeferredCompletionContextGuard`、`drive_termination_callbacks` 通常終了、`callbacks_rejected`、ルート失敗を含む） | std の 2 種類のプールで `system_end_wait_test.rs`。未応答フック＋短い上限。ハイブリッドシステム（手動既定＋プール／ピン留め子）の `drop` と `terminate_and_run`。`InlineTaskExecutor` の `BootstrapSetup`。`/` に `Kill` 後の `terminate_and_run`（60 秒止まらず即座に戻る）。入れ子駆動から `terminate_and_run`。2 コンテキスト駆動。`/` 終了後も動く親なしルーティー。`callbacks_rejected`＋動作中孤立アクター |
| 4 | `direct_run_rules`（`system_termination_contract.qnt:992-1024`）から `sharesOk` を削除。`dispatcher_direct_run_impl.qnt` と兄弟の帰納ファイル `dispatcher_direct_run_refusal_impl.qnt`、`dispatcher_direct_run_turn_impl.qnt` から `shares` / `sharesBalanced` を削除し、3 つすべてを `spec-version-legacy.lock:179-181` から `0.2.0` へ移行。`direct_run_mbt_test.rs` を更新 | なし（数に触れる定理はない） | `wake_up`、`linked_mailbox`、`close_during_hand_over` から数を除く。`wake_up.rs:36` と `end_waits.rs:39` の `WATCHED` を更新。リンクがスロットから出ている間に送信側と実行終了が重なる欠落モデルを追加 | 条件 1 のゲートが複製 3 回・操作 3 回のままであること。前後での送信レイテンシ計測 |

どのスライスにも共通する規則です。

- すべての仕様は `crates/actor/kernel/specs/{interface,boundary,impl}/` の配置に従い、新規追加または変更した仕様は
  `spec-version: 0.2.0`（`xtask qnt-spec-lint`）に適合させます。
- 壊した版はそれぞれ固有の乖離理由で失敗させ、リプレイは `"mode": "quint-connect"` で実プールの kernel を動かします。
- `WaitingRunWord` の定理はスライス 1 から 4 では変わりません（ワード自体は [6.2](#62-待機中の実行を表すワード) まで不変）。
- `condition_one_clones_impl.qnt` と `condition_one_clones_sections.json` は変更しません。
- `settle_attention.rs` は `hand_over_order.rs` に残します（`raise_end` / `is_end_raised` は `executor_value.rs:927, 943, 5089`
  および `fatal_run_end_mbt_test.rs:276` で使い続けます）。
- スライス 3 の最初のコミットで、`crates/actor/` にある全 **55 ファイル・240 か所の `terminate_and_run` 呼び出し**
  （`guardian_failure_test.rs`、`system_termination_test.rs`、`dispatcher_pool_test.rs`、
  `guardian_mailbox_acceptance_test.rs`、`system_end_waits_mbt_test.rs`、`default_executor_context_mbt_test.rs` を含む）を
  棚卸しし、プール／ハイブリッドシステム上で終了を未完了のまま残すテスト（未応答フックや停止した `CoordinatedShutdown`
  フェーズ）をすべて洗い出します。
- スライス 3 で `docs/design/issue-2480-end-waits-for-work.md` を書き直す際、日本語版
  `docs/design/issue-2480-end-waits-for-work.ja.md` も合わせて追加し相互リンクします。

## 8. オーナーが決めること

以下の 5 件はすべて 2026-12-31 にオーナーの承認を得ました（`#2480`）。

1. **アクターの値をいつ破棄するか。— A を承認（2026-12-31, #2480）。**
   - **A（承認済み）:** `post_stop` の直後、メールボックス閉鎖と親への通知の前（`ActorCell::clear_for_termination()`、
     `CellFrame` 内・`failure_catcher` 下）。`Terminated` と `ActorSystem::drop` の返却時点で確定的な RAII 解放が保証され、
     Pekko の利用者後始末・例外捕捉フェーズ（`FaultHandling.scala:254-257`）にもよく合います。一時項目
     `2480-count-of-live-work.yaml` を、範囲の明確な `Environment` 項目（`docs/pekko-differences/`）と interface `.qnt` の
     `CAUTION` 注記に置き換えます。
   - **B:** Pekko の `clearFieldsForTermination()` の位置（親と監視者に伝えたあと、`FaultHandling.scala:274`）。
     **Pekko との差がゼロではありません。** Pekko の 274 行目では利用者コードが一切動かない（JVM GC 用に参照を null に
     するだけ）のに対し、Rust では `Terminated` や `ActorSystem::drop` 返却のあとに利用者の `Drop` が動き（スコープ離脱時の
     RAII 保証が崩れ）、しかも 254 行目の `catch -> publish(Error)` の外になります。終了直後に値を見るテストは明示的な
     同期が必要になります。
2. **プールまたはハイブリッドシステムでの `terminate_and_run`。— A を承認（2026-12-31, #2480）。** Pekko に対応するものはありません。
   - **A（承認済み。統一述語 `has_background_threads()` とルート失敗の `end_is_over()` 修正を含む）:** Pekko の
     `close` と同じく、`close-actor-system-timeout`（既定 60 秒）を上限に待つ。純粋な手動システムと `BootstrapSetup` の
     `InlineTaskExecutor` は待機せず即座に戻り、ルートガーディアン失敗も全ガーディアン停止後にすぐ戻る。短い上限が
     必要になるのは、未応答フックや停止した `CoordinatedShutdown` フェーズを持つプール／ハイブリッドのテストだけ（55 ファイル
     240 か所を棚卸し）。
   - **B（代替案）:** `terminate_and_run` をスレッドを持たないシステム専用に限定し、プール／ハイブリッドシステムでは
     `close()` / `when_terminated()` を使う。Pekko との整合がより明快で、フックや `CoordinatedShutdown` に対する
     `terminate_and_run` の意味を再定義せずに済む一方、55 ファイル 240 か所のうちプールを使うテストの移行が必要になる。
   - **C（却下）:** 静かなプールで戻る今の規則を保つため `ReservationTracker` を残す。#2480 と
     `2480-count-of-live-work.yaml` が開いたままになる。
3. **「すべての実行を待つ」の意味。— 承認済み（2026-12-31, #2480）。** すべての `post_stop`、すべてのアクターの値、
   すべての終了コールバック、そして強制解放や木の外で動作中のセル（`CellSlot`＋`ForcedEnd` 経由）を待つことと読み、
   アイドル復帰後にスレッドが抜ける際の最後の巻き戻しや `Arc` の drop は含めない（`whenTerminated` がディスパッチャー
   スレッド上で完了し、そのスレッドが後から抜ける Pekko と同じ）。
4. **強制解放が動作中のアクターを待つかどうか。— 承認済み（2026-12-31, #2480）。** 7 状態 `CellSlot`＋`ForcedEnd`＋
   `make_queue` 前／孤立引き継ぎの追跡により待ち続ける（[5.3](#53-強制解放)）。
   `force_release_closes_routes_and_drops_active_cell_once_delivery_returns` を保てる。すぐ完了させる簡易案では、
   アクターがまだ `receive()` を実行中なのに `when_terminated` が完了し得る。
5. **ハイブリッドシステム（手動既定ディスパッチャー＋プール／ピン留め子ディスパッチャー）と `BootstrapSetup` の
   `InlineTaskExecutor` の分類。— 承認済み（2026-12-31, #2480）。** 単一の統一述語 `has_background_threads()`
   （[5.2](#52-誰が何を待つか)）で分類し、ハイブリッドシステムはスレッドありとして扱う（`drop` も `terminate_and_run` も
   `run_bounded(limit)` を使い、生存中のプール子への早すぎる `force_release` と上限なし `WaitForWorkers` のデッドロックを
   両方防ぐ）。一方、`InlineTaskExecutor` の `BootstrapSetup` とプールアクターなしの `ChannelBoundary` はスレッドなしとして
   扱い、60 秒停止を起こさない。

## 9. 検討して採らなかった方法

| 方法 | 採らない理由 |
| --- | --- |
| ディスパッチャーやスレッドごとに数え、最後に合計する | 速くはなるが、実行を数えることに変わりはない。Pekko との差が残る |
| 誰かが待っている間だけ数える | それより前に始まった実行を見落とす |
| Pekko の `inhabitants` で静かになったことを判断する | アクターは、親に伝える前にディスパッチャーを離れる（`FaultHandling.scala:261-264`）。その間は、数がゼロでも終了はまだ進んでいる |
| 木をたどり、動いているアクターがいるかを調べる | たどり終えたアクターに、ほかの実行が仕事を送ることがある |
| `is_fully_pooled()` や `manual.pool().is_some()` をそのまま `has_threads` に使う | `is_fully_pooled()` はハイブリッドシステムを壊す（`drop` で早すぎる `force_release`）。`manual.pool().is_some()` は `InlineTaskExecutor` の `BootstrapSetup` や `internal_slot` のみの `ChannelBoundary` を誤分類する |
| 単純な `usize` の `active_drives` カウンター | 外側の駆動の中で動く `FunctionRef`、`EventStream` 購読者、カスタムキュー、メッセージの `Drop` が `terminate_and_run()` や `ActorSystem` の drop を呼ぶと自己デッドロックする |
| 強制クローズ追跡のために全アクター作成でシステム全体の `inner` ロックを取る | 親ごとの `ChildrenHub` ロック境界（`children.rs:22`、`spawn.rs:593`）を壊す。`ChildStats::Reserved` に `Spawning(ActorRef)` を置けば親のロックだけで解決できる |
| 拒否に備えてハンドルを複製しておく | 拒否はタスクを返すので、複製する意味がない |
| メールボックスを executor のキューに直接つなぐ | [2.2](#22-メールボックスをキューのノードにしない) |

## 10. リスク

| リスク | 見つける手段 |
| --- | --- |
| 起こし忘れや `SeqCst` より弱い順序があり、呼び出し側が上限まで眠る | スライス 3 の壊した版、`syn-check` の `hand-over-order`、`end_waits` の Loom モデル、時間切れの眠りを数えるテスト |
| 強制解放の完了が早すぎる（`drop(seat)` の前、あるいは未登録のルーティーや孤立子の実行中）、または永久に完了しない | スライス 2 の 8 つの壊した版、4 つの `CellSlot` Loom モデル、強制クローズ競合テスト |
| 静かなプールで戻ることを当てにしたプール／ハイブリッドのテストが 60 秒かかるようになる | スライス 3 の最初のコミットで行う 55 ファイル 240 か所の全数棚卸し |
| デストラクターの中の利用者コードが `tell`、`stop`、`terminate_and_run`、または `ActorSystem` の drop を呼ぶ | `CellFrame` の中、`failure_catcher` の下、すべてのロックの外で動かす。スライス 1 の専用テストで確認 |
| `syn checker at the base` が `reservation_tracker.rs` の削除を拒否する | スライス 3 でファイルを残したまま `hand_over_order.rs` から外し、スライス 3 が `main` に入ったあとのスライス 4 でファイルを削除する |
| 渡された実行コンテキストが呼び出し側でしかタスクを動かさない（`InlineTaskExecutor`）、またはシャットダウン中にプローブを拒否する | 1 回限りの `runs_drop_off_thread()` キャッシュ（`AtomicU8`: `Unknown \| Inline \| Async`）でホットパスのプローブ投入や拒否プールでの反転を防ぎつつ `InlineTaskExecutor` を `has_background_threads() == false` に分類する |

## 関連ページ

- [直接の受け渡し（#105 の設計、英語）](issue-105-direct-hand-over.md)
- [呼び出し側がシステムの終了を待つ方法（英語）](issue-2480-end-waits-for-work.md)。スライス 3 で書き直し、日本語版も追加します
- [マルチスレッド executor](issue-234-multithread-executor.ja.md)
- [ガーディアンをアクターにする](issue-2446-guardians-as-actors.ja.md)
