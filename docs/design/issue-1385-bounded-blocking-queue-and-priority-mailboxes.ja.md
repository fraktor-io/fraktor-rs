# 設計メモ：#1385 `BoundedBlockingQueue`・`BoundedPriorityMailbox`・`BoundedStablePriorityMailbox`

[English](./issue-1385-bounded-blocking-queue-and-priority-mailboxes.md) | 日本語

- **対象 Issue**: [#1385](https://github.com/fraktor-io/fraktor-rs/issues/1385)
- **原典（Pekko `v2.0.0`）**:
  - `actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala`（全 299 行）
  - `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:780-846`（`BoundedPriorityMailbox`・`BoundedStablePriorityMailbox`）
  - `actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala`（62 件。既移植 21 件、残り 41 件）
- **PR の分け方**: PR 1 はキューの本体と Spec の 41 件（Refs #1385）。PR 2 は優先度つきの 2 つのメールボックス（Closes #1385）。

最初の版（Neon が原典だけから書いた版）からの変更点は、§6 にまとめた。

## 1. 結論

原典の `BoundedBlockingQueue` を kernel の `kernel::bounded_blocking_queue` に写した。背後のキューを外から受け取る形にしたので、区分 B の 8 件も除外せずに移せた。Spec の 62 件は、すべて `BoundedBlockingQueue` に対して `#[ignore]` なしで通る。既移植の 21 件は、これまでどおりメールボックスのキュー（`BoundedQueue`・`BlockingBoundedQueue`）に対しても流す。

| 論点（#1385） | 決めたこと | 移せるようになったケース |
|---|---|---|
| 背後のキューを受け取るか | 受け取る。`new(max_capacity, backing: Option<B>, locks, conditions)`。`B: BackingQueue<E>` | `Constructor` L50・L56・L74、`drainTo` L544・L551 |
| 反復子の取り消し | 型では防がない。`BoundedBlockingQueueIterator::remove` は、直前の `next` が無ければ panic する | `iterator` L652・L663 |
| `null` の置き換え | 背後のキューと排出先を `Option` で受け、`None` は原典の `null` と同じく拒否（panic）する。要素の `null` は、`E = Option<T>` を入れられることで示す（`poll` は `Option<Option<T>>` を返し、空の印と要素は混ざらない） | `Constructor` L50、`drainTo` L537、`put` L93・`offer` L247 |

## 2. 型と置き場所

| 場所 | 型 | 原典 |
|---|---|---|
| `fraktor-actor-port/src/queue_condition.rs` | `QueueCondition`（trait） | `java.util.concurrent.locks.Condition` |
| `fraktor-actor-port/src/queue_condition_factory.rs` | `QueueConditionFactory`（trait） | `lock.newCondition()` |
| `fraktor-actor-port/src/condition_ticket.rs` | `ConditionTicket` | （待ち手の名札。下の §3.2） |
| `fraktor-actor-adaptor-std/src/condvar/queue_condition.rs` | `CondvarQueueCondition` | `ReentrantLock` の condition（`std::sync::Condvar` で実装） |
| `fraktor-actor-adaptor-std/src/condvar/queue_condition_factory.rs` | `CondvarQueueConditionFactory` | 同上 |
| `fraktor-actor-kernel/src/kernel/bounded_blocking_queue/blocking_queue.rs` | `BoundedBlockingQueue<E, B>` | `BoundedBlockingQueue` |
| `…/bounded_blocking_queue/backing_queue.rs` | `BackingQueue<E>`（trait。`VecDeque<E>` に実装） | `backing: java.util.Queue` |
| `…/bounded_blocking_queue/drain_target.rs` | `DrainTarget<E>`（trait。`Vec`・`VecDeque`・`&BoundedBlockingQueue` に実装） | `drainTo` の `Collection` |
| `…/bounded_blocking_queue/snapshot_iterator.rs` | `BoundedBlockingQueueIterator` | `iterator()` の無名クラス |
| `…/bounded_blocking_queue/tagged.rs` | `Tagged<E>`（背後のキューが持つ要素。挿入の通し番号つき） | 原典の要素の参照（`eq` で比べる同一性） |

kernel は `QueueCondition` の port にだけ依存し、`Condvar` は adaptor-std に置いた。kernel の `no_std` は崩れない。1 ファイルに公開の型は 1 つで、syn-check の抑制は使っていない。

公開の操作は原典の名前を Rust の書き方に直したもの：`put`・`take`・`offer`（`Result<(), E>`。満杯なら要素を返す。原典の `false`）・`offer_timeout`・`poll`・`poll_timeout`（`None` が原典の `null`）・`remove`・`contains`・`clear`・`remaining_capacity`・`len`・`is_empty`・`peek`・`drain_to`・`drain_to_max`・`contains_all`・`remove_all`・`retain_all`・`to_vec`（`toArray`）・`iterator`。

## 3. ロックと待ち

### 3.1 再入できるロック（#1767）

原典は、背後のキューの呼び出しと要素の等しさ（`equals`）を、`ReentrantLock` を持ったまま行う。ロックを持つ呼び手は、同じキューをもう一度呼べる（たとえば `drainTo` の排出先の `add` が、元のキューの `size()` を読む）。fraktor の kernel では、`LockCell::with` の閉包の中で利用者のコードを走らせない（`docs/design/issue-234-multithread-executor.md` の I16。例外なし）。

そこで、再入できるロック `kernel::sync::ReentrantCell` を足した（オーナーの決め、2026-12-07。オーナーの 11/26 の決め「Rust で同じにできるなら写す」による）。

- 中の `LockCell` には、誰が持つか（呼び手の文脈）と何段持つかだけを入れる。`with` の中では、この 2 つの数を動かすだけで、I16 を例外なしで守る。
- 値（背後のキュー）は `UnsafeCell` に置き、ロックを持つ呼び手が `Entered::borrow` で 1 回の呼び出しのあいだだけ借りる。借用中の旗があり、借用が生きているうちにもう一度借りると panic する。
- 呼び手は `ExecutionHost::unique_context_id` で見分ける。これは `unsafe` のコードだけが作れる証明である。#3866 までは `ExecutionHost::context_id` だったが、安全なコードの host でも 2 つのスレッドに同じ名前を返せるので、両方が背後のキューを借りられた。同じ呼び手なら段を足してすぐ入り、ほかの呼び手は空くまで待つ（空回り）。
- `Condition.await` と同じく、待つ前に全部の段を手放し（`suspend`）、起きたら同じ段を取り戻す（`resume`）。待ちが巻き戻るときも、外側の呼び出しの段は取り戻す。
- `unsafe`（`UnsafeCell` の参照と `Send`・`Sync` の実装）は、このモジュールの 3 か所だけで、それぞれに SAFETY を書いた。kernel のほかの所には足していない。

この形で、原典と同じく次のことができる。

- 排出先の `add` から元のキューの `len()`・`offer()` などを呼ぶ（`bounded_blocking_queue_reentry_test.rs`）。
- 別のスレッドは、`drainTo` が終わるまで待つ（原典のロックと同じ。同じ試験）。
- 背後のキュー・要素の等しさ・2 つの condition は、原典がロックの下で呼ぶのと同じ順で呼ぶ。Spec が記録する呼び出しの順（`getSize`・`offer`・`poll`・`signal`・`await`）は原典と同じになる。

原典と違う所は 2 つあり、どちらも `docs/pekko-differences/` に載せた。

- **背後のキューの 1 回の呼び出しの中からの再入。** 背後のキュー自身の処理や要素の `equals` から同じキューを呼ぶと、借用の旗で panic する。原典では、背後のキューを反復している呼び出し（`removeAll`・`retainAll`・反復子の `remove`）の中で同じキューを変えると、`java.util` の反復子が `ConcurrentModificationException` を投げ得る。Rust では同じ背後のキューへの可変の参照を 2 つ同時に持てない。
- **呼び手を見分けない host。** `unique_context_id` が `None` の host（std を外したバンドルの `NoopExecutionHost`、`EmbassyExecutionHost`、名前だけを返す host。#3866）では、同じ呼び手かを判定できず、再び入ると自分を待って戻らない。オーナーの決めで「環境の違い」とした（2026-12-07、オーナー承認。前例 #730・#737）。no_std の host も `unique_context_id` を返せば原典どおりになる。

確かめたこと：`reentrant_cell_test.rs` の 6 件（同じ呼び手の再入、借用中の旗、別のスレッドの待ち、全部の段を手放す待ちと取り戻し、巻き戻りでの段の取り戻し、見分けない文脈）と `blocking_queue_test.rs` の 2 件（排出先からの再入、2 スレッドの交互の操作）を Miri（`-Zmiri-many-seeds=0..8`）で流し、未定義動作は出なかった。loom は使っていない。loom はその原子型とスレッドで書いた型しか探索できず、`ReentrantCell` が載る `LockCell` の `RawLock`（port の spin）と `portable_atomic` を loom のものに替える口が無いためである。

### 3.2 `Condition.await` を 2 つに分けた理由

Java の `await` は、ロックを離すことと待ち始めることを 1 手で行う。kernel のロックは閉じた区間を渡す形なので、区間の途中でロックを離せない。そこで `QueueCondition` は待ちを 2 つに分ける。

1. キューのロックを持ったまま `enroll` で待ち手に加わり、名札（`ConditionTicket`）を受け取る。
2. ロックを全部の段で手放してから、名札で `await_signal`（`await`）か `await_signal_for`（`awaitNanos`。残り時間を返す）で待つ。

`signal` と `signal_all` も、ロックを持ったまま呼ぶ（原典がロックの下で呼ぶのと同じ）。1 と 2 のあいだに来た通知は、加わっている名札に届き、2 はすぐに戻る。通知は失われない。`CondvarQueueCondition` の単体試験 `a_signal_between_enroll_and_await_is_not_lost` がこれを確かめる。通知は、先に加わった待ち手から届く（Java の `ReentrantLock` の condition と同じ）。期限の切れた待ち手は待ち手から抜け、後の通知は次の待ち手に届く。

時計は condition が持つ。`await_signal_for` は原典の `awaitNanos` と同じく残り時間を返す。原典の `awaitNanos` はロックを取り戻すまでの時間も数えるので、kernel はロックを取り戻すあいだの時間だけを host の待ちの時計（`ExecutionHost::wait_time`）で測って残りから引く。Spec の `manualTimeControl`・`advanceTime` は、試験の condition が自分の時計で答える形で写せた。

## 4. 例外の写し方

共通の決まり（回復できない例外は panic）に従い、原典が `IllegalArgumentException`・`NullPointerException`・`IllegalStateException`・`require` の失敗を投げる所では panic する。試験は `#[should_panic(expected = …)]` で見る。

| 原典 | Rust |
|---|---|
| `new(_, null)`（L32） | `backing` が `None` で panic「Backing Queue may not be null」 |
| `require(maxCapacity > 0)`・`require(b.size() == 0)`・`require(b.remainingCapacity >= maxCapacity)`（L34-39。背後が `BlockingQueue` かどうかで順が違うのも写した） | panic（`requirement failed: …`）。`BackingQueue::remaining_capacity` が `Some` なら `BlockingQueue` の側の順 |
| `drainTo(null)`・`drainTo(this)`・`drainTo(backing)`（L192-194） | panic。自分と背後のキューは、記憶域のアドレス（`storage_address`）で見分ける（原典の `eq`） |
| 反復子の `remove()` を `next()` の前に、または続けて 2 回（L262） | panic「IllegalStateException: …」 |
| `put(null)`・`offer(null)` | 型で起こらない。要素は値で受け、`E = Option<T>` なら `None` も要素として入る（§1） |

原典の `offer` の `false` は、満杯で投入しなかったことを伝える回復できる結果なので、`Err(element)` に写した（要素を呼び手に返す）。

## 5. 試験

### 5.1 Spec の 62 件

`crates/actor/bundle/tests/bounded_queue_spec.rs` の `mod bounded_blocking_queue` に、原典の `QueueSetupHelper` を写した。

- `TestBackingQueue`：原典の `TestBackingQueue`。`poll`・`offer`・`size` を記録する。ハンドルは記憶域を共有するので、試験は原典の `backingQueue.offer` のように直接入れられる。`is_empty` は `BackingQueue` の既定のとおり `size` を呼ぶ（Java の `LinkedList.isEmpty` と同じ）ので、`take` の `getSize` も記録される。
- `TestCondition`：原典の `TestCondition`。`signal` と待ち（`enroll` の時点）を記録し、`signalAll` は記録しない。`manual_time_control` と `advance_time` も原典どおり。
- `Pending`：原典の `Future`（スレッドを 1 本ずつ起こす `DefaultExecutionContext`）と `mustBlockFor`。

区分 B・C の 41 件と、既移植の 21 件の両方を、原典の本文どおりに書いた（要素・容量・期待値・記録の順の確かめを含む）。

### 5.2 Quint と MBT

`crates/actor/kernel/specs/interface/bounded_blocking_queue_contract.qnt` は、待ち手と 2 つの condition の状態を写す。状態は「どの呼び手も、戻ったか condition で待っている」所で取り、通知で起きた呼び手が確かめ直す手を `wakePutter`・`wakeTaker` として分けた。

- invariant：`bounded`（容量を超えない）、`noLostWakeup`（落ち着いた所で、待っている putter は満杯を、taker は空を見ている）、`oneWokenAtATime`。
- 負の対照：`bugSignalDroppedTest`（`take` が notFull を通知しない）、`bugPollNoSignalTest`、`bugPutNoSignalTest`、`bugNoRecheckTest`（起きた putter が大きさを確かめ直さない）。
- 再生：`crates/actor/bundle/tests/bounded_blocking_queue_mbt_test.rs` が、正の run 10 本を本物のキューとスレッドで再生し、変異 4 つの run を状態の食い違いとして退ける。登録は `mbt-replays/bounded-blocking-queue*.json`、`quint-verify/bounded_blocking_queue_contract.json`、`ledger/mbt-targets/test-1385.json`。

`clear` は待っている putter が 1 つ以下のときだけ取る。2 つを同時に起こすと、どちらが先にキューを借りるかはスケジューラが決め、再生の順が決まらないからである。

## 6. 最初の版からの変更

| 最初の版 | 変えたこと | 理由 |
|---|---|---|
| 失敗を `Result<_, BoundedBlockingQueueError>` で返す | panic にした | 共通の決まり（回復できない例外は panic） |
| `QueueCondition::wait_unbounded(&mut spin::MutexGuard)` | `enroll` と `await_signal`・`await_signal_for` に分けた | port は依存を持たず、kernel のロックは閉じた区間で、ガードを渡せない（§3.2） |
| 背後のキューと要素の等しさをロックの中で呼ぶ | 再入できるロック `ReentrantCell` にした（最初の PR の版は貸し出しの形で、再入できなかった） | I16 と原典の再入の両方を守る（§3.1） |
| `drain_to_queue_self()` という専用の口 | `&BoundedBlockingQueue` を `DrainTarget` にし、自分を排出先として渡せる形にした | 原典の `drainTo(queue)` をそのまま書けるように |
| ケースの本文（時間の比べ、記録の順の確かめの欠け、要素・容量の違い） | 原典の本文から書き直した | 原典に合わせる |
| 優先度つきメールボックスの `enqueue` を `offer_timeout` で待たせる | PR 2 で、`enqueue_classified` は待たずに入れ、待ちは `wait_for_room` で行う | メールボックスは門の中で待ってはならない（`MessageQueue::wait_for_room` の文書） |

## 7. 優先度つきの bounded mailbox（PR 2）

原典の `BoundedPriorityMailbox` と `BoundedStablePriorityMailbox`（`Mailbox.scala:780-846`）は、`BoundedBlockingQueue` で優先度つきのキューを包み、`BoundedQueueBasedMessageQueue` の `enqueue`（`Mailbox.scala:584-592`）で、満杯なら `pushTimeOut` まで `offer` で待ちます。fraktor では、無制限の優先度つきメールボックスの `PriorityQueue`（`stable` の真偽で 2 つを表す）と同じ形にしました。

| 原典 | fraktor |
|---|---|
| `BoundedPriorityMailbox(cmp, capacity, pushTimeOut)` | `BoundedPriorityQueue::new(priority, capacity, push_time_out, locks, conditions)` |
| `BoundedStablePriorityMailbox(cmp, capacity, pushTimeOut)` | `BoundedPriorityQueue::new_stable(…)` |
| `new PriorityQueue[Envelope](11, cmp)` | `PriorityBackingQueue::new()`（等しい要素の順は決めない） |
| `new StablePriorityQueue[Envelope](11, cmp)`（`PriorityQueueStabilizer`） | `PriorityBackingQueue::stable()`（等しい要素は来た順） |
| `PriorityGenerator`（`Comparator[Envelope]`） | 優先度の関数 `Fn(&Message) -> MessagePriority`。`classify` でロックの外で呼ぶ（I16。`PriorityQueue` と同じ） |

利用者は `MessageQueueFactory` を書き、`MailboxKind::Custom` で dispatcher かメールボックスに付けます（`PriorityQueue` と同じ使い方）。

- **待ちの場所。** fraktor のメールボックスは門の中で積み、門の外で待ちます（`MessageQueue::wait_for_room` の文書）。そこで `enqueue_classified` は待たない `offer` にし、原典の `offer(handle, pushTimeOut)` の待ちの部分は `wait_for_room` で行います。中身は `BoundedBlockingQueue` の `pub(crate)` の `wait_for_room`（大きさを見て、満杯なら notFull に `enroll` して待つ）です。push time-out が 0 なら待ちません（原典の 0 の `offer` と同じ）。`Duration::MAX` は `put` と同じく実質的に待ち続けます。
- **閉じるとき。** `drain` は通知しない `take_all` で取り出し、待っている送り手は門を出たあとの `wake_waiting_senders`（notFull の `signalAll`）で起こします。原典の `cleanUp` の `drainTo` が notFull を `signalAll` するのと同じ結果です。
- **容量 0。** 原典は `BoundedBlockingQueue` の `require(maxCapacity > 0)` で `IllegalArgumentException` を投げるので、`new` と `new_stable` は panic します。

### 7.1 試験

- `PriorityDispatcherSpec`（2 件）と `StablePriorityDispatcherSpec`（2 件）を `priority_dispatcher_spec.rs`・`stable_priority_dispatcher_spec.rs` に移しました。原典と同じく、子アクターが自分に送った 100 件（stable は 200 件）を、dispatcher に付けた優先度つきメールボックスで並べ替えます。原典の `Random.shuffle` は、失敗を繰り返せるように種を決めた並べ替えにしました。
- MBT：`bounded_blocking_queue.qnt` の run のうち taker が待たない 7 本を、メールボックスの手順（送り手のスレッドが `enqueue` と `wait_for_room` を繰り返す、`dequeue`、`drain` と `wake_waiting_senders`）で `BoundedPriorityQueue` に再生します（`bounded_priority_queue_replays_the_runs_through_the_mailbox_protocol`）。変異 3 つ（`signal_dropped`・`poll_no_signal`・`no_recheck`）は退けます。メールボックスの受け手はメッセージを待たないので、taker が待つ run は再生できません。
- 実装の負の対照：`wait_for_room` が待たない、`wake_waiting_senders` が何もしない、優先度の比べを逆にする、待つ前に `enroll` しない、の 4 つは再生が落とし、stable の順を崩す変異は `StablePriorityDispatcherSpec` の bounded のケースが落とします。

## 8. 反復子の `remove` と要素の同一性（#1768）

原典の反復子の `remove`（`BoundedBlockingQueue.scala:265-276`）は、`next` が返したその要素を参照の同一性（`eq`）で探して消します。Rust の要素は値で同一性を持たないので、キューは背後のキューに要素を `Tagged<E>`（要素と挿入の通し番号）として入れます。

- 通し番号は `Tagged::new` が全体で 1 つの数え上げから取り、写し（`Clone`）は同じ番号を持ちます。別々に入れた 2 つの要素が同じ番号を持つことは無く、原典の 2 つのオブジェクトが同じ参照でないのと同じです。ただし、snapshot のあとに同じ参照（`E = Arc<T>` の同じ `Arc` など）を入れ直した場合、原典の `eq` はその新しい挿入を消しますが、この実装は新しい番号を持つので消しません。キューは要素を値で受けるので、入れ直したものは別の挿入として数えます。
- `Tagged` どうしの比べ（`PartialEq`・`Ord`）は要素で行います（原典の `equals` と比較器）。番号を見るのは `is_same_as` だけです。
- そのため `BackingQueue` の問い合わせと取り除きは、`==` で比べる `remove`・`contains` などの代わりに、述語を受ける `remove_first`・`any`・`retain_where` にしました。キューの `remove`・`contains`・`containsAll`・`removeAll`・`retainAll` は要素の `==` を、反復子の `remove` は番号を述語にします。
- 試験：`bounded_blocking_queue_reentry_test.rs` の 2 件（snapshot のあとに同じ値の要素が入れ直されても、それは消さない。同じ値が 2 つあるとき、`next` が最後に返したほうを消す）。番号でなく `==` で消す版に戻すと、2 件とも落ちます。

## 9. 同じ参照の入れ直し（#1953）

§8 の通し番号は「挿入」を見分ける。原典の `eq` が見分けるのは「オブジェクト」なので、snapshot のあとに同じ参照（`E = Arc<T>` の同じ `Arc` など）を取り出して入れ直すと、原典は反復子の `remove` でそれを消し、通し番号だけで比べるとそれを消さない。安定版の Rust には特殊化が無いので、汎用の `E` について既定で参照の同一性を見ることはできない。

オーナーの決めで、比べ方を渡す任意の口 `BoundedBlockingQueue::with_identity(fn(&E, &E) -> bool)` を足した。

- 渡したキューの反復子の `remove` は、渡した関数が「同じオブジェクト」と答える最初の要素を消す（原典と同じ）。`Arc` の要素なら `Arc::ptr_eq` を渡す。
- 渡さないキューは今までどおり通し番号で比べる。値の型に参照の同一性が無いので、入れ直した同じ参照は別の挿入として残る。この差は、オーナーの承認（2026-12-07、オーナー承認）で「環境の違い」として `docs/pekko-differences/` に載せた。
- 要素の型への条件は増えない。口を使わない利用者から見て何も変わらない。
- メールボックスの要素（`PrioritizedEnvelope`）は `Clone` を持たない封筒を値で持ち、反復子も作れないので、メールボックスからはこの差は起こせない（#1953 のコメントに file:line つきで書いた）。

試験：`bounded_blocking_queue_reentry_test.rs` の 3 件（渡したときは入れ直した同じ `Arc` を消す、渡したときも同じ値の別の `Arc` は消さない、渡さないときは入れ直した同じ `Arc` を残す）。Quint は `crates/actor/kernel/specs/interface/bounded_blocking_queue_iterator_contract.qnt` で、要素を（値・オブジェクト・挿入）で表し、`remove` が同じオブジェクトの最初の要素だけを消すことを不変条件 `removeTakesTheSameObject` にした。負の対照は、挿入だけで探す `by_insert_only`（直す前の振る舞い）と、値で探す `by_value`。`bounded_blocking_queue_iterator_mbt_test.rs` が、`with_identity(Arc::ptr_eq)` を渡した本物のキューで正の run を再生し、二つの変異を `remove` の手の食い違いとして退ける。
