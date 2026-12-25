# #708　受信の中から呼んだ ActorSystem::terminate を外側の run の終わりまで延ばす

[English](./issue-708-terminate-from-receive.md) | 日本語

対象は #702 の HEAD `76dedd45`（枝 `j5ik2o/issue-392-std-reentry`）で、行番号はそこでのものである。原典は Apache Pekko v2.0.0（`9fbd2283`）。#702 は main に入った（`37a7d86d`）。#393 も main に入った（`d89b284f`）。実装は main `d89b284f` の上に載せ直した。ローカルの Rust ビルドを止めている間に書いたので、RED、実装、MBT は手元でコンパイルしておらず、検証は CI に任せる。

## 原典の振る舞い

- `ActorSystem.scala:1120-1135` の `terminate()` は、`terminating` を立てて `finalTerminate()` を呼び、`whenTerminated` を返す。協調停止を使う設定でも、最後は `finalTerminate()` に着く。
- `ActorSystem.scala:1143-1148` の `finalTerminate()` は、dead letter のリスナーを止め、`guardian.stop()` を呼ぶだけである。`/user` の停止は、system message の `Terminate` として非同期に進む。
- そのため、アクターの `receive` から `terminate()` を呼んでも、その受信は最後まで続く。そのアクターの `postStop` は、受信が戻ったあとに `Terminate` を処理するときに走る。`whenTerminated` は、`/user`、`/system`、root の順に止まり終えてから、一度だけ完了する（`ActorRefProvider.scala:464-468`）。

## fraktor の今の振る舞い（#702 の HEAD）

1. `ActorSystem::terminate`（`actor_system_value.rs:848`）は `Executor::lend` で `terminate_system()` を呼ぶ。受信中のスレッドが同じ系の実行許可を持っていると、#688 の使い回しでこの呼び出しが通る（`Executor::lend`、`executor_value.rs:7859-7863`）。
2. `terminate_system()`（`executor_value.rs:6321`）は、`in_run_depth` を見ずに、その場で系を最後まで止める。
3. `drive_branch()`（`executor_value.rs:6481-6502`）は、受信中のアクターを止めきれない。そのアクターのセルは mailbox の外にあるからである。空回りが4回続くと抜ける。
4. `stop_all()` が mailbox を閉じ、積まれた `Terminate` を捨てる。終了の future は受信の途中で完了する。
5. 受信が戻ると、`release_cell()` がセルを落とすだけになる。そのアクターの `post_stop` は一度も走らない。

この経路に届くのは、利用者が `ActorSystem` を外部の mutex などで共有し、`WeakActorSystem` で系を駆動している場合である。main では同じ呼び出しが `already borrowed` で panic していたので、退行ではない。

## 原因

明示の終了だけが、入れ子の run の中から呼ばれても延ばされない。系の中から決まる終了（`/user` が止まり終えたとき、`stop_user_guardian` の `reserve_termination`、`executor_value.rs:2961`）は、すでに予約として扱われている。予約は、最外の run の終わりの `settle_after_run`（`executor_value.rs:5962-5980`）か、次の呼び出しの入口（`with_permit`、`executor_value.rs:7889-7899`）で、`in_run_depth == 0` かつ待ちの仕事が無いときに消費される。明示の終了はこの仕組みを通らない。

## 最小の設計

`terminate_system()` の入口で、次の順に判定する。

1. 系がもう終わっていれば、何もしない（今と同じ）。
2. `terminating_system` が立っていれば、何もしない（今と同じ。終了処理の中の `post_stop` から呼ばれた場合）。
3. **新規。** `in_run_depth > 0` なら、`termination_reserved` を立てて戻る。`terminating_system` は立てない。
4. それ以外は、今と同じく、その場で系を止める。

判定 3 は `inner` のロックの中で、判定 2 と同じ閉包で行う。これで次のようになる。

- `receive` から呼んだ `terminate()` は、予約だけして戻る。返す future は未完了のままである。
- 受信が戻ってセルが mailbox に戻ったあと、最外の run の `settle_after_run` が予約を消費し、`in_run_depth == 0` で `terminate_system()` を呼ぶ。`drive_branch()` は呼んだアクターも普通に止めるので、`post_stop` が一度走る。そのあと future が一度だけ完了する。
- 判定を `ActorSystem::terminate` ではなく `terminate_system()` に置くのは、ほかの入口（`settle_after_run`、`with_permit` の入口、#393 の巻き戻し後の終了）も同じ規則に従わせるためである。どの入口も `in_run_depth == 0` で呼ぶので、振る舞いは変わらない。

公開 API は変わらない。no_std の系では、受信の中からの再入がまだ拒まれる（#689）ので、この経路に届かない。

### 採らなかった案

- **その場で `stop_user_guardian()` を呼ぶ案。** 原典の `guardian.stop()` に形は近い。ただ、`terminate_system()` がしている dead letter のリスナーの停止や、`/system` を先に止める順序（`TerminationOrder::SystemFirst`）を別に持つことになる。入口が2つに分かれるので、採らない。
- **`ActorSystem::terminate` だけで深さを見る案。** 入口ごとに同じ判定を持つことになる。#393 の巻き戻し後の終了も `terminate_system()` を直接呼ぶので、採らない。

## 原典と残る差（確かめてから一覧に載せるか決める）

予約は、待ちの仕事（`manual`）が空になるまで消費されない。原典では、`/user` の停止は system message として普通のメッセージより先に処理される（`dispatch/Mailbox.scala:265`、`287-290`）ので、各アクターが処理する残りのメッセージは fraktor より少ない。自分に送り続けるアクターがいると、予約がいつまでも消費されない。これは予約の仕組みがもとから持つ性質で、#708 で新しく入るものではない。すでに差の一覧にあるかを確かめ、無ければ別の issue にする。

## #393 との関係

- #393 の off の経路は、最外の呼び出しで panic を受け取ったあと、`with_permit` を取り直して `terminate_system()` を呼ぶ。このとき `in_run_depth` は巻き戻しで 0 に戻っているので、判定 3 には当たらない。
- #393 は、`termination_reserved` が立っている間の配送の panic を「終了処理中の配送」として扱い、その場では発火させない（4つの一時的なずれの3つ目）。#708 のあとは、受信から `terminate()` を呼んだあとの同じ run の中の panic も、これに入る。原典では、`terminate()` のあとでも致命的な失敗は uncaught handler に届く。この点は、#393 で立てた #737 の本文と差の一覧の行（3つ目の場合）に、#708 のあとの形で書いてある。

## RED

`crates/actor/bundle/tests/system_reentry_test.rs` の `terminate_from_receive_runs_the_callers_post_stop_before_the_end`。系を `Arc<Mutex<Option<ActorSystem>>>` で共有し、`WeakActorSystem` で駆動する。アクターは `receive` で共有の系の `terminate()` を呼び、そのときの future の完了を記録する。`post_stop` も記録する。

- 期待：記録が `["receive returns, terminated false", "post_stop"]` の順になる。そのあと future が完了し、waker が一度だけ起きる。
- 今の振る舞いで予想する失敗：記録が `["receive returns, terminated true"]` になる（future が受信の途中で完了し、`post_stop` が走らない）。ビルドの再開後に測る。

## ビルドの再開後に確かめること

1. RED が、上の予想どおりの理由で落ちること。drive_branch の空回りで止まらず、panic もしないこと。
2. 設計を入れたあと、RED が通ること。`system_reentry_test`、`when_terminated_test`、`actor_system_value` の単体テストが変わらず通ること。
3. TestActorRef の `receive_directly`（`InRunGuard` を持つ）から `terminate()` を呼んだ場合も、同じく延ばされ、`settle_after_run` で消費されること。
4. 終了処理の中の `post_stop` から `terminate()` を呼んだ場合（判定 2）に、予約が残らないこと。`drive_branch` は回るたびに `termination_reserved` を下ろすので、残らない見込みである。
5. 「原典と残る差」の節の性質が、差の一覧にすでにあるか。

## MBT

- 仕様：`crates/actor/bundle/specs/interface/terminate_from_receive_contract.qnt`。受信から `terminate()` を呼ぶ場合を扱う既存の .qnt は無かった（`system_termination.qnt` は終了の順序を扱い、受信の途中の呼び出しを持たない）。そこで、原典の `ActorSystem.scala:1120-1148`、`dispatch/Mailbox.scala:287-290`、`ActorRefProvider.scala:464-468` だけを読んで書いた。不変条件は、`terminate()` が受信の中で完了を返さないこと、`postStop` が受信の戻りのあとで一度だけ走ること、完了が `postStop` のあとで一度だけ起きることである。
- 再生：`crates/actor/bundle/tests/terminate_from_receive_replay_test.rs`。固定の fixture `crates/actor/bundle/tests/terminate_from_receive_traces.json` を読む（`scripts/terminate_from_receive_traces.py` で作り直せ、`--check` でずれを検出する）。トレースの各状態の `log` が、実装で観測した順序の先頭と一致することを確かめる。
- 負の対照：ビルドの再開後に測る。修正前の振る舞いでは、観測が `["receive", "terminate:completed", "receiveReturns"]` になり、トレースの3つ目の状態（`terminate:pending`）で落ちると予想している。
