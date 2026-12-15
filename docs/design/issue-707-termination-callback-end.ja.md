# #707 終了 callback の中から系を止めたときの、通知の取りこぼしと早すぎる完了

[English](./issue-707-termination-callback-end.md) | 日本語

状態：設計、RED、本番の修正、MBT まで入れた。どれもローカルではコンパイルも実行もしていない（容量対応で Rust のビルドを止めている間に書いた）。Rust での検証は PR の CI で行う。仕様の上の検査（quint test、quint run、負の対照）は実測した。

- 読んだコード：#702 の HEAD `76dedd452`（枝 `j5ik2o/issue-392-std-reentry`）。以下の行番号はこのコミットの `crates/fraktor-actor/src/kernel/executor/executor_value.rs`。
- 枝：`j5ik2o/707-red-on-702` は、#637（#736、`16cc57f3`）が入った main の上に載せ直した。上の行番号は `76dedd452` のもので、いまの main とはずれている。
- 原典：Apache Pekko v2.0.0 `9fbd2283b1cf701c90a1223bf621942c191db61f`
- 切り出し元：#702 のレビュー [4785648240](https://github.com/fraktor-io/fraktor-rs/pull/702#discussion_r4785648240)・[4785873289](https://github.com/fraktor-io/fraktor-rs/pull/702#discussion_r4785873289)・[4785873279](https://github.com/fraktor-io/fraktor-rs/pull/702#discussion_r4785873279)

## 原典の約束

- `whenTerminated` は、`registerOnTermination` の callback がすべて終わってから一度だけ完了する。`TerminationCallbacks` は、callback を一つずつ前の `Promise` の後ろにつなぎ、最後の callback が終わった時点で `terminationFuture` を完了させる（`actor/ActorSystem.scala:1335-1363`）。
- fraktor の `WeakActorSystem::on_termination` は、原典で `ActorClassificationUnsubscriber` が監視先から受ける終了の通知に当たる。rustdoc は「停止したすべてのアクターについて callback を呼ぶ」と約束している（`kernel/actor_system/weak_actor_system.rs` の `on_termination`）。原典で通知が届くのは、停止した参照の `sendTerminated` が監視者に `DeathWatchNotification` を送った時点。そのあと系が終わっても、受理済みの通知を取り消す経路はない。

## 原因

1. 終了 callback は `drive_termination_callbacks`（`:5366-5396`）で動く。参照を直接止めたときは、貸出の中、アクターの run の外で動くので、`in_run_depth` は 0 のまま。
2. callback が別の参照 B を止めると、B の通知は `termination_callback_queue` に積まれる（`:5356-5364`）。駆動中の印 `driving_termination_callbacks` が立っているので、外側の駆動が後で処理する。
3. 続けて callback が `/user` を止め、`run_until_idle` を呼ぶ。最後のトップレベルのアクターが止まると、終了が予約される（`reserve_termination`、`:2961`）。
4. 入れ子の `run_task` の終わりの `settle_after_run`（`:5962-5980`）は、`termination_reserved && in_run_depth == 0 && manual.is_empty()` だけを見る（`:5969`）。callback の駆動はこの条件に入っていないので、予約を消費して `terminate_system` に進み、`stop_all` に届く。`/system` のフック待ちの確定（`maybe_finish_system_guardian`、`:3435-3446`）も、`in_run_depth == 0` しか見ていない（`:3440`）。
5. `stop_all` は、`termination_callbacks` と `termination_callback_queue` を取り出して捨てる（`:6594-6595`）。B の通知はここで消える。
6. 同じ `stop_all` の末尾で、系の終了 callback がなければ `complete_termination`（`:6613-6616`）を呼ぶ。`ReservationTracker::arm_completion`（`kernel/dispatch/reservation_tracker.rs:80-91`）は、mailbox の予約が 0 ならその場で完了を公開して Waker を呼ぶ。callback の駆動は予約を持たないので、外側の callback がまだスタックにあるうちに future が完了する。

#702 は、受信の中の入れ子の run については、`in_run_depth` を見て、予約の消費と `/system` の確定を外側の run の終わりに任せている。callback の駆動には同じ扱いがない。これが抜けの正体である。main では、callback の中の `weak.stop` が `already borrowed` で panic するので、この経路は届かない。#702 で開いた経路であり、退行ではない。

## 最小の設計

**駆動中の終了 callback を「外側の run」と同じに数える。**

1. `settle_after_run` の予約の消費（`:5969`）と `maybe_finish_system_guardian`（`:3440`）の条件に、`!s.driving_termination_callbacks` を足す。これで、callback の中の入れ子の run は、通常の終了を確定しない。
2. `drive_termination_callbacks` の末尾で、自分がキューを持っていた駆動であり、かつ `in_run_depth == 0` なら、`settle_after_run` を呼ぶ。キューが空になって印を下ろしたあとに、待っていた予約を消費し、`/system` の確定を行う。run の中で動いた駆動（`in_run_depth > 0`）は何もしない。その run の終わりの `settle_after_run` が引き受ける。
3. `stop_all` の、キューを捨てる処理（`:6594-6595`）は変えない。1 と 2 で、通常の終了は駆動の外でしか `stop_all` に届かなくなるので、捨てるときにはキューは空である。

**変えないもの**

- fatal の後片付け：catcher のない系で callback が巻き戻ると、`TerminationCallbackDriver::drop`（`:7953-7959`）が印を下ろし、次の貸出の入口の `stop_all`（`:7887`）がキューごと捨てる。fatal のあとに利用者のコードを再び走らせない、という今の契約（差の一覧の「fatal unwind 後に利用者コードを再実行しない」の行）のままにする。
- 完了の公開の仕組み（`ReservationTracker`）：1 と 2 で `stop_all` が駆動の外でしか走らなくなるので、`arm_completion` に駆動の状態を持ち込む必要はない。レビュー 4785873279 の案（完了の判定に駆動の状態を含める）は採らない。終了の確定そのものを遅らせる方が、取りこぼしと早すぎる完了の両方を 1 か所で防げる。
- 貸出の入口の予約の消費（`with_permit`、`:7889-7899`）：入れ子の貸出は `holds_permit` で入口を通らないので、駆動中には走らない。

## 退けた案

- **`stop_all` がキューを捨てずに駆動へ残す**（レビュー 4785648240・4785873289 の案）：`stop_all` のあとに callback が走ることになる。ルートが閉じ、表が空になった系で利用者のコードを動かすことになり、その callback が系を呼ぶと、閉じた系への呼び出しの扱いを新しく決める必要がある。完了の公開も、別に遅らせなければならない。
- **`arm_completion` に駆動の状態を足す**（レビュー 4785873279 の案）：早すぎる完了は防げるが、通知は捨てられたままである。

## RED（`crates/fraktor-actor/tests/system_reentry_test.rs`、未コンパイル）

共通の手順は `end_the_system_from_a_termination_callback`。

1. 系にトップレベルのアクターを 1 つ置き、関数参照 `first` と `second` を作る。
2. 終了 future を一度 poll し、wake を数える Waker を登録する。
3. `first` の callback が、`second` を止め、`/user` を止め、`run_until_idle` を呼ぶ。
4. 外から `system.stop(&first)` を呼び、続けて `run_until_idle` を呼ぶ。

| 試験 | 期待 | 76dedd45 での予想（未実測） |
| --- | --- | --- |
| `ending_the_system_from_a_termination_callback_keeps_the_notices_it_queued` | `second` の通知がちょうど 1 回走る | 0 回（`stop_all` が捨てる） |
| `an_end_started_from_a_termination_callback_completes_after_the_callback_returns` | `first` が戻る時点で future は未完了、wake 0。`second` の通知の時点でも未完了。最後に完了し、wake は 1 | `first` が戻る時点で完了済み、wake 1。`second` の行はない |

対照は #702 にある 2 件。`a_termination_callback_may_stop_another_function_reference`（callback が系を止めない形）と、`termination_started_from_receive_completes_once_after_the_receive_returns`（受信から系を止める形）。

## 確かめたいこと（ビルドの再開後）

1. RED の 2 件が、76dedd45 の上で上の予想どおりに落ちるか。とくに、`run_until_idle` の 1 回で `/user` の停止から `stop_all` まで進むか。進まなければ、`/user` のもとのアクターの停止の流れを読み直し、試験の手順を直す。
2. `EndFromCallback` を `mpsc` で送るのに、`TerminationFuture` が `Send` か。
3. 設計 2 の `settle_after_run` の呼び出しが、`terminate_system` の中で走る駆動（`terminating_system` が立っている間）で二重に終了を始めないか。`settle_after_run` 自身が `!s.terminating_system` を見ているので、読み取りでは起きない。
4. `/system` のフック待ちの確定（`maybe_finish_system_guardian`）を、callback の中から届かせる RED を足せるか。フックのアクターの受信からではなく、callback から最後のフックの完了を処理させる形。
5. 原典で、監視者の mailbox に入った `Terminated` が、監視者自身の停止で dead letters に回る順があるか。fraktor の callback には mailbox がないので、この差は「受理済みの通知は一度届く」という rustdoc の約束の側に揃える。

## 入れたもの

**本番の修正**（`executor_value.rs`）

- `settle_after_run` の予約の消費と `maybe_finish_system_guardian` の条件に、`!s.driving_termination_callbacks` を足した。
- `drive_termination_callbacks` の末尾で、`in_run_depth == 0` なら `settle_after_run` を呼ぶ。深さは、キューが空になったことを確かめるときに同じロックの中で読み、ロックを余分に取らない。キューに積まれた通知を走らせ終えてから、callback の中で予約された終了を確定する。
- `WeakActorSystem::on_termination` の rustdoc に、callback が始めた終了は callback が戻ってから完了する、と書いた。

**仕様**：`crates/fraktor-actor/specs/termination_callback_end.qnt`（新規）

- 入力ごとの動作は次のとおり。`stop_first`（外から `first` を止めると、その callback に入る）、`stop_second`、`stop_user`、`run`（callback の中で系を回し、終了を予約する）、`return`（callback が戻り、待っていた通知を走らせてから、予約した終了を確定する）、`drive`（外からの駆動）。
- 不変条件は 4 つ。`completedOnlyAfterTheCallbacks`（callback が走っている間は future が完了しない）、`everyAcceptedNoticeRuns`（終了の前に止めた参照の callback は、すべて走っている）、`noticesRunOnce`、`wokenOnce`。
- 系の終了は、まだ止まっていない参照（ここでは `second`）も止め、その callback も終了が完了する前に走る。最初の CI で、兄弟を止めない run の再生が `return` の時点で `["first", "second"]` を観測したので、仕様にこれを足した。
- 不具合の版 `nestedRunBugEnds` は、callback の中の入れ子の run が終了を確定してしまう形で、run `bugEndsInsideTheCallbackTest` で 2 つの不変条件が破れることを示す。
- `quint-verify.json` に載せた。

**MBT**：`crates/fraktor-actor/tests/termination_callback_end_replay_test.rs`（新規）

- fixture は `crates/fraktor-actor/tests/termination_callback_end_traces.json`。生成と検査は `scripts/termination_callback_end_traces.py`（`--check`）。seed は `0x707` で、不具合の run 以外の 4 本（`endFromACallbackTest`、`endFromACallbackWithoutASiblingTest`、`endOnTheNextDriveTest`、`noEndTest`）を収める。
- `first` の callback が、callback の中で起きる入力を台本から順に取り出して実行し、その場で仕様の状態（走った callback、future の完了、wake の数）と照らす。`return` と `drive` は外で照らす。callback が戻る前の状態も、一手ごとに比べられる。
- `#[ignore]` は付けていないので、CI の check ジョブで流れる。

**負の対照**

- 仕様（実測）：`step` の `nestedRun` を `nestedRunBugEnds` に替えると、`quint run --invariant=invariant`（20 手、1 万本）が違反を見つけた。`completedOnlyAfterTheCallbacks` だけ、`everyAcceptedNoticeRuns` だけを見張らせても、それぞれ違反を見つけた。Apalache（`quint verify --max-steps=6`、Quint Verify Gate と同じ形）も違反を見つけた。修正版は、模擬が違反なし、Apalache が 5・6・8 手で違反なし（Quint 0.35.0 と Apalache 0.62.4 でも 5・6 手で違反なし）。
- 仕様の `drive` は、callback の外ならいつでも取れる手にした（することがなければ何も変えない）。こうしないと、終わったあとに打つ手がなくなり、Apalache が 6 手で deadlock として落とす。
- Rust（ビルドの再開後に測る）：上の本番の修正を外す（`settle_after_run` と `maybe_finish_system_guardian` の条件から `!s.driving_termination_callbacks` を除き、駆動の末尾の `settle_after_run` を消す）。そのうえで `cargo test -p fraktor-actor --test termination_callback_end_replay_test` を流すと、`end_from_a_callback` と `end_from_a_callback_without_a_sibling` が、`run` の照合（`run: the end completed`）で落ちるはず。`no_end` と `end_on_the_next_drive` は、修正の前後とも通るはず（対照）。`system_reentry_test` の RED 2 件も、同じく落ちるはず。

**`function_ref.qnt` の `beginStop` について**：`failed' = failed and not(escaped)` は Quint 0.32 で `(failed' = failed) and not(escaped)` と読まれていた。この PR の途中で括弧を付けて直したが、main の #812 が Quint 0.35 に上げるときに、0.32 の読み方のまま 2 つの条件に書き分けた。意図との違いは #819 で扱うので、この PR からは外した。

## #637 との関係

#637 は #736（`16cc57f3`）で main に入った。終了の確定は、#637 の駆動の末尾（`driver.armed = false` のあと）に置いた。#637 では callback が panic しても駆動は最後まで回るので、この末尾には必ず届く。catcher のない系で巻き戻る場合は、末尾に届かないまま fatal の後片付けに任せる（上の「変えないもの」）。#637 の失敗の値は `with_permit` の出口まで持ち越されるので、投げ直しは、系の終了 callback と完了の公開のあとになる。

#578 でこの投げ直しはなくなった。捕まえた callback の panic はその場で `org.apache.pekko.dispatch.Dispatcher` からの `Error` として報告し、呼び手には届かない。原典の `reportFailure` が、例外を投げた終了 callback を報告するのと同じ（`AbstractDispatcher.scala:220-224`）。
