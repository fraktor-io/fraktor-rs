# BoundedBlockingQueueSpec の即時操作と全件消去

Pekko v2.0.0 の原典 62 件のうち、`BoundedQueue` と `BlockingBoundedQueue` の公開 API で検証できる 21 件を移植した（#189 で 7 件、 14 件）。残る 41 件は #1385 で写した `BoundedBlockingQueue` に移し、62 件すべてが通る（下の「残る 41 ケース」）。62 件には `TimingTest` 10 件を含む。原典はコミット `9fbd2283b1cf701c90a1223bf621942c191db61f` の `actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala`。行番号はこの版を指す。 [原典のテスト](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala)

## 移植するケース

| 原典の節と行 | 期待する振る舞い | `BoundedQueue` の公開 API | Rust テスト |
|---|---|---|---|
| `offer` L254–259 | 容量 1 で `Hello` を受け入れ、満杯なら `World` を即時に拒否する。先に入った要素は残る | `enqueue` は満杯で `Err(Envelope)` を返す。`dequeue` で空いた枠に再度投入できる | `offer_rejects_the_message_when_full` |
| `offer` L261–266 | 容量 2 で `Hello`、`World` を順に受け入れる | `enqueue` 2 回が `Ok(())` を返し、その順で取り出せる | `offer_accepts_messages_up_to_capacity` |
| `poll` L369–372 | 空のキューからの取り出しは空を返す | `dequeue` の `None` が原典の `null` に当たる | `poll_returns_none_when_empty` |
| `poll` L380–385 | 先に入れた `Hello` を最初に取り出す | `dequeue` で `Hello`、`World` の順に取得する | `poll_returns_the_first_message_inserted` |
| `clear` L513–518 | `Hello` を消去して件数を 0 にする | `drop(queue.drain())` で排出した封筒を破棄する。`number_of_messages` が 0 になり、メッセージへの弱参照が無効になる | `clear_discards_all_queued_messages` |
| `drainTo` L558–564 | 全件を排出し、容量 2 の空きを全て取り戻す | `drain` 後の `number_of_messages` は 0。`enqueue` で 2 件を再び受け入れる | `drain_removes_all_messages_and_restores_capacity` |
| `drainTo` L566–573 | 排出先に `Hello`、`World` が揃う | `drain` が返す `Vec<Envelope>` の要素を照合する。`MessageQueue::drain` が定める FIFO 順も確かめる | `drain_returns_all_messages_in_fifo_order` |

`offer` の 2 件では、背後のキューへの呼び出し記録に対応する観測として、受け入れ結果と実際に取り出せる内容を確かめる。`Envelope` は `ActorRef::tell` と `ChannelBoundary::poll` で用意する。取り出した `Envelope` を境界に戻し、存在しないアクターへの配送で発行される `DeadLetter` から内容を読む。キューの操作は `MessageQueue` に直接行い、配送は `run_until_idle` で進める。

原典の `clear` のケースが確かめるのは消去後の件数である。Rust 側では `drain` の戻り値を破棄し、保持していたメッセージが解放されることも確かめる。原典の実装が `clear` で行う待機中の投入側への通知には、待機 API が要る。 [原典の実装](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala#L162-L168)

## 送り手の待機で移植するケース

原典の `BoundedBlockingQueue` を使うのは `BoundedPriorityMailbox` と `BoundedStablePriorityMailbox` だけ（`actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala` L793、L842）で の時点の fraktor にはどちらも無かった（#1385 で `BoundedBlockingQueue` を写した）。満杯のキューで送り手が待つ振る舞いは、`BoundedMailbox` に当たる `BlockingBoundedQueue` が持つ。原典の `put` と期限付きの `offer` は、`enqueue` が拒否したら `wait_for_room` で待ち、空きができたら投入し直す、メールボックスと同じ手順（試験の `offer_waiting`）に当てる。`put` の期限の無い待機は、試験が待ち切らない 30 秒の push time-out で代える。原典が `Condition` の差し替えで観測する `notFull` の通知は、待っている送り手が起きることで観測する。送り手の待機の時計は実時間に限られ（`ExecutionHost::wait_time`）、原典の `manualTimeControl` に当たる手段は無いので、期限は実時間で待つ。

| 原典の節と行 | Rust テスト |
|---|---|
| `Constructor` L64 | `constructor_creates_an_empty_queue` |
| `put` L100 | `put_queues_the_messages_in_order_when_not_full` |
| `put` L113 | `put_blocks_when_the_queue_is_full` |
| `put` L124 | `put_blocks_until_the_queue_has_room` |
| `put` L144 | `put_checks_the_queue_size_again_after_a_wake_up`（`wake_waiting_senders` を満杯のまま呼ぶ） |
| `take` L170 | `take_returns_the_queued_message_when_not_empty` |
| `take` L178 | `take_wakes_a_sender_waiting_for_room` |
| `offer with timeout` L276 | `offer_with_timeout_does_not_wait_when_not_full` |
| `offer with timeout` L288 | `offer_with_timeout_waits_at_least_the_timeout_when_full` |
| `offer with timeout` L310 | `offer_with_timeout_refuses_the_message_once_the_timeout_is_exceeded` |
| `offer with timeout` L317 | `offer_with_timeout_returns_early_when_the_queue_gets_room` |
| `offer with timeout` L341 | `offer_with_timeout_checks_the_queue_size_again_after_a_wake_up` |
| `put` L93 | `put_never_takes_the_empty_marker_for_an_element` |
| `offer` L247 | `offer_never_takes_the_empty_marker_for_an_element` |

原典の `null` は `Option::None` に置き換える（オーナーの原則、2026-12-06）。原典の `put`・`offer` が `null` を拒むのは、`poll` が空を `null` で返すため、要素と空の印を取り違えないためである。Rust では空の印は `dequeue` の `None` で、`enqueue` は `Envelope` を値で受けるので `None` を入れられない。L93・L247 は、空のキューが `None` を返し、入れた要素は `Some` で返り、取り出したあとは再び `None` になることを見る。

負の対照として、`wait_for_room` を待たずに `false` を返す版に変えると、待機を確かめる 7 件（L113、L124、L144、L178、L288、L317、L341）が落ちた。`dequeue` が待っている送り手を起こさない版に変えると、起床を確かめる 3 件（L124、L178、L317）が落ちた（起こされない送り手は 1 回の待機の区切り 1 秒で戻るので、上限を 900 ミリ秒にしている）。

## 残る 41 ケース（#1385 で移した）

残る 41 ケースは、#1385 で写した `BoundedBlockingQueue`（`fraktor_actor_kernel::kernel::bounded_blocking_queue`）に対して移した。背後のキューと 2 つの condition を、原典の `QueueSetupHelper` と同じく差し込み、記録した呼び出しの順も原典どおりに確かめる。区分 B は原典の API の形（背後のキューの注入、排出先の引数との同一性、`java.util.Iterator.remove`、`null` の引数）に関わるケース、区分 C は `MessageQueue` に無い操作のケースで、どちらも除外せずに移した。設計は `docs/design/issue-1385-bounded-blocking-queue-and-priority-mailboxes.md`。

テストは `crates/fraktor-actor/tests/bounded_queue_spec.rs` の `mod bounded_blocking_queue` にある。同じモジュールで、上の 21 件も `BoundedBlockingQueue` に対して流す（62 件すべてを原典のクラスの写しで確かめる）。

| 原典の節 | 開始行 | 区分 | Rust テスト（`bounded_blocking_queue::`） |
|---|---:|---|---|
| `Constructor` | 50 | B | `constructor_does_not_accept_a_none_backing_queue` |
| `Constructor` | 56 | B | `constructor_does_not_accept_a_non_empty_backing_queue` |
| `Constructor` | 68 | C | `constructor_gets_a_positive_max_capacity` |
| `Constructor` | 74 | B | `constructor_does_not_accept_a_backing_queue_with_lower_capacity` |
| `remainingCapacity` | 83 | C | `remaining_capacity_checks_the_backing_queue_size` |
| `put` | 107 | C | `put_signals_not_empty_when_an_element_is_inserted` |
| `take` | 185 | C | `take_blocks_when_the_queue_is_empty` |
| `take` | 201 | C | `take_blocks_until_the_backing_queue_is_non_empty` |
| `take` | 220 | C | `take_checks_the_backing_queue_size_before_polling` |
| `offer` | 268 | C | `offer_signals_not_empty_when_the_call_succeeds` |
| `offer with timeout` | 282 | C | `offer_with_timeout_signals_not_empty_if_the_queue_is_not_full` |
| `poll` | 374 | C | `poll_polls_the_backing_queue` |
| `poll` | 387 | C | `poll_signals_not_empty_when_an_element_is_removed` |
| `poll with timeout` | 396 | C | `poll_with_timeout_does_not_block_if_the_queue_is_not_empty` |
| `poll with timeout` | 403 | C | `poll_with_timeout_signals_not_full_when_an_element_is_removed` |
| `poll with timeout` | 411 | C | `poll_with_timeout_blocks_for_at_least_the_timeout_if_the_queue_is_empty` |
| `poll with timeout` | 431 | C | `poll_with_timeout_immediately_polls_the_backing_queue` |
| `poll with timeout` | 438 | C | `poll_with_timeout_returns_none_if_the_timeout_is_exceeded` |
| `poll with timeout` | 444 | C | `poll_with_timeout_blocks_for_less_than_the_timeout_when_the_queue_becomes_non_empty` |
| `remove` | 468 | C | `remove_returns_false_when_the_queue_is_empty` |
| `remove` | 473 | C | `remove_returns_false_when_the_queue_does_not_contain_the_element` |
| `remove` | 479 | C | `remove_returns_true_if_the_element_was_removed` |
| `remove` | 485 | C | `remove_signals_not_full_when_an_element_is_removed` |
| `contains` | 494 | C | `contains_returns_false_when_the_queue_is_empty` |
| `contains` | 499 | C | `contains_returns_false_when_the_queue_does_not_contain_the_element` |
| `contains` | 505 | C | `contains_returns_true_if_the_backing_queue_contains_the_element` |
| `peek` | 522 | C | `peek_returns_the_first_element_in_the_queue` |
| `peek` | 528 | C | `peek_does_not_remove_from_the_queue` |
| `drainTo` | 537 | B | `drain_to_does_not_accept_a_none_argument` |
| `drainTo` | 544 | B | `drain_to_does_not_accept_the_source_queue_as_argument` |
| `drainTo` | 551 | B | `drain_to_does_not_accept_the_backing_queue_as_argument` |
| `containsAll` | 577 | C | `contains_all_returns_false_if_the_queue_contains_a_subset` |
| `containsAll` | 584 | C | `contains_all_returns_true_if_the_queue_contains_exactly_all_elements` |
| `containsAll` | 591 | C | `contains_all_returns_true_if_the_queue_contains_more_elements` |
| `removeAll` | 601 | C | `remove_all_removes_all_elements_from_the_argument_collection` |
| `removeAll` | 612 | C | `remove_all_returns_false_if_no_elements_were_removed` |
| `retainAll` | 623 | C | `retain_all_removes_all_elements_not_in_the_argument_collection` |
| `retainAll` | 635 | C | `retain_all_returns_false_if_no_elements_were_removed` |
| `iterator` | 647 | C | `iterator_has_no_elements_if_the_queue_is_empty` |
| `iterator` | 652 | B | `iterator_disallows_remove_before_calling_next` |
| `iterator` | 663 | B | `iterator_disallows_two_subsequent_removes` |

原典が例外を投げるケース（L50・L56・L68・L74・L537・L544・L551・L652・L663）は、共通の決まりに従い panic を `#[should_panic(expected = …)]` か `catch_unwind` で確かめる。原典の `null` は `Option::None` に置き換え、背後のキューと排出先の `None` を拒否する。期限の時計は、原典の `manualTimeControl` と同じく試験の condition が持ち、L411 は 100 ミリ秒の期限のうち 99 ミリ秒を進めても待ちが続くことを見る。

原典の `drainTo` に上限を渡すオーバーロードは実装にあり、Spec の 5 件はすべて上限を渡さない呼び出しを使う。Rust の `drain` は全件を排出する。 [原典の実装](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala#L189-L211)

## 負の対照

`bounded_queue.rs` に以下の変更を 1 つずつ入れ、`cargo test -p fraktor-actor --test bounded_queue_spec` を実行した。

| 一時的な変更 | 検出した違い |
|---|---|
| 投入条件を `len < capacity` から `len <= capacity` に変える | 満杯で `World` の投入が `Ok(())` になり、拒否テストが失敗した。 |
| `dequeue` で末尾から取り出す | `Hello` を期待する 2 件が先に `World` を受け取り、失敗した。 |
| `drain` でキューを空にせず空の `Vec` を返す | キューに 2 件が残り、戻り値は 0 件になるため、排出の 2 件が失敗した。 |
| `drain` でキューを空にしてから、取り出した封筒を `mem::forget` で解放せず空の `Vec` を返す | 件数は 0 になるが、`Hello` への弱参照が有効なままで、消去のテストが失敗した。 |

実装を戻した状態で 7 件すべてが通った の 14 件を足したあと、台帳では `ported` と `passing` が各 21 件で、ノードは部分移植の `red` とした。#1385 で残る 41 件を移したあと、`ported` と `passing` は各 62 件で、ノードは `green` とする。
