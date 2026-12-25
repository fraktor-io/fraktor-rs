# 設計：#1223 段 5b の BlockingBoundedQueue（既定 bounded の pushTimeOut > 0 の待ち）

[English](./issue-1223-blocking-bounded-queue.md) | 日本語

対象は [#1223](https://github.com/fraktor-io/fraktor-rs/issues/1223) です。#234 の段 5（[#256](https://github.com/fraktor-io/fraktor-rs/issues/256)）を 5a・5b・5c に分けたうちの 5b にあたります。分け方は [`issue-234-multithread-executor.ja.md`](issue-234-multithread-executor.ja.md) の §11.14.3 にあります（#256 のブランチ）。前提とする設計は同じ文書の §3.2（閉じる門）と §11.8 の L2 です。

## 1. 原典（Pekko v2.0.0）

| 所 | 中身 |
|:---|:---|
| `dispatch/Mailbox.scala:581-595` | `BoundedQueueBasedMessageQueue.enqueue`。`pushTimeOut >= 0` なら `queue.offer(handle, pushTimeOut)`、偽なら送り手のスレッドで `deadLetters.tell(DeadLetter(msg, sender, receiver), sender)`。負なら `queue.put`（無期限に待つ） |
| `dispatch/Mailbox.scala:628-653` | `BoundedDequeBasedMessageQueue`。`enqueue` と `enqueueFirst` が同じ形で待つ |
| `dispatch/Mailbox.scala:729-750` | `BoundedMailbox(capacity, pushTimeOut)`。列は `LinkedBlockingQueue(capacity)`。設定からは `mailbox-capacity` と `mailbox-push-timeout-time` を読む |
| `dispatch/Mailboxes.scala:220-226` | `bounded` は設定から、`bounded-capacity:N` は `Duration.Zero`（待たない） |
| `reference.conf:689-694` | `mailbox-push-timeout-time = 10s` |

`LinkedBlockingQueue.offer(e, timeout)` は、満杯の間 `notFull` の条件で待ち、起きるたびに空きを見て、空きがあれば積みます。時間が切れていても、空きを先に見ます。`poll` が 1 件取るたびに `notFull` が鳴ります。

## 2. 今の fraktor（main `2824b00e7`）

- bounded の列はどれも待ちません（`BoundedQueue`、`pushTimeOut = 0` に当たる）。満杯なら `Mailbox::enqueue` が封筒を返し、送り手のスレッドで dead letters へ流します（#246、#286）。
- 閉じたかどうかは列ではなく mailbox の門が持ちます。送り手は門の中で「閉じたか」を見てから積み、閉じる側は門の中で閉じて残りを流します（§3.2、`LateEnqueue` の負の対照）。
- 列を作るのは kernel（`executor_value.rs` の `build_mailbox_with_capacities`）で、`MailboxDefinition` は押し込みの待ち時間を持ちません。
- mailbox を回すのは `ManualExecutor` だけです。プールのスレッドはありません（5a で足す）。

## 3. 形

### 3.1 kernel：門の外で待ち、門の中で見直す（§11.8 L2）

`Mailbox::enqueue` を、1 回の申し出（`offer`）と、門の外の待ちを繰り返す形にします。

```text
spent = 0
loop
  門の中で：閉じていれば Closed、空きがあれば積んで Accepted、満杯なら Full
  Accepted → Ok
  Closed   → Err（dead letters へ）
  Full     → 門の外で queue.wait_for_room(&mut spent)
             偽（時間切れ）なら Err（dead letters へ）、真ならもう一度申し出る
             （起こされても、1 回の眠りが切れても、門に戻って申し出る）
```

- 待つのは門の外です。門を持ったまま待つと、閉じる側も取り出す側も止まります（§3.2）。
- 起きた送り手は、門の中で「閉じたか」と「空きがあるか」を両方見直します。空きを別の送り手に取られていれば、残りの時間でもう一度待ちます。
- 閉じる側は、門の中で閉じて列を `drain` し、門を出てから `MessageQueue::wake_waiting_senders` で待っている送り手を全員起こします。待っている送り手の signal を門の中で鳴らさないためです（AGENTS.md の「ロック保持中にコールバックを実行しない」）。起きた送り手は門で閉じたことを見て、dead letters へ流します。`drain` のあとは列が空なので、起こす前に待ちに入ろうとした送り手は空きを見つけて門に戻り、閉じたことを見ます。
- 列を共有する Balancing の mailbox は、今と同じく門を通らずに列へ積みます。

公開の trait `MessageQueue` に、既定の実装を持つ `wait_for_room(&self, spent: &mut Duration) -> bool` を足します。原典に一対一の関数はありません。原典の待ちは `BlockingQueue.offer(handle, timeout)` の中にあります。fraktor では門の外で待つ口が要るので、別の口にします。既定の実装は待たずに `false` を返します（待ち時間 0）。利用者の列も、原典の `BoundedMessageQueueSemantics` のように待てます。同じ理由で、閉じたあと門の外で待ちを起こす `wake_waiting_senders(&self)`（既定は何もしない）も足します。原典では `drain` が `notFull` を鳴らします。既存のシグネチャは変えません（運用承認、2026-12-05）。

### 3.2 kernel の `BlockingBoundedQueue` と、待ちの port

§3.2 の表は `BlockingBoundedQueue` を adaptor に置いていました。その後 #931 で crate を分け、adaptor-std は port にしか依存できなくなりました（`scripts/check_crate_dependencies.py`）。adaptor-std からは kernel の `MessageQueue` を実装できません。そこで次の形にします。

| 置き場所 | 型 | 中身 |
|:---|:---|:---|
| kernel `dispatch` | `BlockingBoundedQueue`（公開） | 原典の `BoundedMailbox.MessageQueue`。`VecDeque` と容量と押し込みの待ち時間。待っている送り手の signal の一覧を、列と同じ `LockCell` で守る |
| port（既存） | `ExecutionHost::wait_time`、`ExecutionHost::new_wait_signal` | 待つ送り手ごとに 1 つ signal を作り、壁の時計で待った時間を測る |
| adaptor-std（既存） | `StdExecutionHost` | `Instant` と Condvar の signal |

新しい port の trait は足しません。待つ送り手が自分の signal を列の待ち一覧に入れ、取り出し（`dequeue` が 1 件取ったとき）と `wake_waiting_senders` が一覧を全部取り出して鳴らします。これが原典の `notFull` の `signalAll` に当たります。送り手ごとに signal が別なので、1 つの旗を 1 人が取って残りが寝過ごすことはありません（`WakeSignal` の旗は、待った 1 人が下ろします）。鳴らす前の旗は残るので、一覧に入ってから眠るまでの間に鳴っても失いません。

`wait_for_room` の順序は `LinkedBlockingQueue.offer` に合わせます。

1. 空きがあれば `true`（時間が切れていても、空きを先に見る）
2. `spent` が待ち時間に届いていれば `false`
3. host に時計か signal が無ければ `false`（待てない host では、待ち時間 0 と同じ）
4. 列のロックの中で、まだ満杯なら signal を一覧に入れる。空きがあれば `true`
5. 残りの時間（1 回の眠りは最長 1 秒。`WaitDeadline` と同じ理由）だけ眠り、一覧から外し、待った時間を `spent` に足して `true`

kernel はスレッドを止めません。止まるのは host の signal です。ロックの中では値を動かすだけで、signal の `notify` と、外した signal の `drop` はロックの外で行います（I16）。

### 3.3 選ばなかった形

| 形 | 選ばなかった理由 |
|:---|:---|
| adaptor-std に `BlockingBoundedQueue` を置く | #931 の依存の向きに反する |
| port に新しい trait（世代の数を待つ signal）を足す | 既存の `new_wait_signal` を送り手ごとに使えば表せる（運用担当の指示、2026-12-05） |
| 既存の `WakeSignal` を列ごとに 1 つだけ持つ | 旗を 1 人が下ろすので、2 人目以降が起きない |
| 門の中で待つ | 閉じる側と取り出す側が止まる（§3.2） |

## 4. 5a との境目

この PR（前半、Refs #1223）は 5a（#256）に依存しません。後半（Closes #1223）は 5a のマージの後に出します。

| 部分 | いつ | 理由 |
|:---|:---|:---|
| 門の待ちの手順、`MessageQueue::wait_for_room`、`BlockingBoundedQueue`、`bounded_push_wait.qnt` と Rust の再生と負の対照 | 前半（この PR） | kernel の中で閉じる。待ちは試験の host の signal で、別のスレッドから確かめられる |
| `MailboxDefinition` に押し込みの待ち時間を持たせ、`bounded` と `bounded-queue-based` の既定を 10 秒にし、待ち時間が正なら `BlockingBoundedQueue` を作る配線 | 後半 | プールのスレッドが無い今は、満杯の `tell` が待ち時間いっぱい止まってから dead letters へ行く。既存の試験（`bounded_mailbox_overflow_test.rs` など）を壊す |
| 負の待ち時間（原典の `queue.put`、無期限） | 後半 | 設定の値として入るので、配線と一緒に入れる |
| bounded deque の `enqueue` と `enqueueFirst` の待ち、起動中の router の積み（`send_after_routing_check`）の待ち | 後半 | 配線と一緒に入れる。それまでは今の「待たない」のまま |
| 満杯で断られた封筒が送り手のスレッドで dead letters へ流れる、アクターのレベルの試験（#256 のコメント、#286） | 後半 | 送り手が待つ間に、別のスレッドが mailbox を回す必要がある |
| `actor_with_bounded_stash_spec.rs` の `test_dead_letters` を原典どおり 500ms の待ちに戻す | 後半 | 同上 |
| `docs/pekko-differences.md` の pushTimeOut の行を消す | 後半 | 振る舞いが原典どおりになるのは配線の後 |

後半で 5a（と 5c）に確かめてもらうことが 1 つあります。permit を持ったスレッド（`receive` の中の `tell` など）が満杯の列で待つと、5a ではその mailbox を回すスレッドも permit を待つので、待ち時間いっぱい止まってから dead letters へ流れます。原典では別のスレッドが mailbox を回すので、空きができれば積めます。待ち時間は有限なので止まりきりにはなりません（§11.14.4 の W1 は permit の待ちの決まりで、列の待ちには当たりません）。負の待ち時間（無期限）では止まりきりになります。この差は後半の PR で `docs/pekko-differences.md` に一時的な差として載せ、5c（#1224）で消します。

## 5. Quint と MBT

仕様は新しい [`bounded_push_wait.qnt`](../../crates/actor/kernel/specs/impl/bounded_push_wait_impl.qnt) です。`mailbox_scheduling.qnt` は予約の bit の仕様で、列の中身と送り手の待ちを持たないので、足さずに分けました。`bounded_stash.qnt` は stash の容量の仕様です。

| 項目 | 中身 |
|:---|:---|
| 状態 | 列（容量 1）、閉じたか、起こした回数 `epoch`、送り手 3 人の段（`Idle`、`Gap`（門を出て待ちに入る前）、`Blocked`、`Retrying`、`Done`）と眠ったときの `epoch`、届いたもの、dead letters |
| 手 | `offer`（門の中）、`enterWait`（列のロックの中で空きを見るか眠る）、`wake`（起こされた送り手が門に戻る）、`sleepEnds`（1 回の眠りが切れて門に戻る）、`timeOut`（門の外で空きが無く時間が切れた送り手を dead letters へ。空きが時間切れより先）、`dequeue`（全員を起こす）、`close`（閉じて流し、全員を起こす。Rust では門を出てから起こすが、模型では 1 手にまとめる） |
| 不変条件 | `withinCapacity`、`noLateEnqueue`（閉じたら列は空）、`noLossNoDuplication`、`closeWakesWaiters`（閉じたら眠っている送り手は全員起こされている）、`roomWakesWaiters`（空きがあれば同じ） |
| 負の対照 | `LateEnqueue`（起きた送り手が閉じたかを見ずに積む。`noLateEnqueue` が破れる）、`CloseNoWake`（閉じても起こさない。`closeWakesWaiters` が破れる）。どちらも `run` で破れを確かめる |

Rust の再生は `crates/actor/kernel/src/kernel/dispatch/bounded_push_wait_mbt_test.rs` です。本物の `Mailbox` の門（`offer`、`close`）と本物の `BlockingBoundedQueue`（`wait_on`、`dequeue`、`drain`）を使います。host の signal の代わりに、鳴ったかを記録する signal を渡します。模型の `epoch` は、眠っている送り手ごとの「眠ってから起こされたか」に直して比べます。負の対照は、仕様の `init` を `initWith(LateEnqueue)` と `initWith(CloseNoWake)` に替えた変異の跡を、Rust の再生が退けることで確かめます（`bounded_push_wait_rejects_each_mutant`）。

本物の待ち（試験の host の Condvar の signal と時計）は、別のスレッドで送り手を待たせて確かめます（`blocking_bounded_queue_test.rs` と、再生の試験のファイルの mailbox の試験）。

## 6. 動かしたコマンドと結果（2026-12-05、quint 0.32.0）

| コマンド | 結果 |
|:---|:---|
| `quint test crates/actor/kernel/specs/impl/bounded_push_wait_impl.qnt` | 6 件通る |
| `quint run --invariant=invariant --max-steps=20 --max-samples=10000 crates/actor/kernel/specs/impl/bounded_push_wait_impl.qnt` | 違反なし |
| `quint run --init=initLateEnqueue --invariant=invariant --max-steps=20 --max-samples=10000 crates/actor/kernel/specs/impl/bounded_push_wait_impl.qnt`（`--init=initCloseNoWake` も同じ） | どちらも違反を見つける |

Rust の試験は、ローカルの Rust のビルドが止まっている間はブランチの CI で確かめます。結果は PR に書きます。
