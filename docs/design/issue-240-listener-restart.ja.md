# #240　上限に達した DeadLetterListener だけを止める

[English](./issue-240-listener-restart.md) | 日本語

## 1. 今の形

停止を決めるのはイベントを受けたリスナーだが、停止する相手は封筒を配送した時点で決まる。以下の Rust の行番号は #472 を取り込んだ `30aaafb` のもの。

1. `ActorSystem::with_setup` は起動時に設定に従ってリスナーを開始する（`actor_system_value.rs:158`）。明示の `ActorSystem::start_dead_letter_listener` は前のリスナーの購読を外し、停止してから新しいリスナーを登録する（同 602–623 行）。
2. 1つ目のリスナーが上限に達すると、`Executor::start_dead_letter_listener` が作ったハンドラは最後の `Info` を出し、境界に `StopDeadLetterListener` を積む（`executor_value.rs:1034–1062`）。この型にはフィールドがなく（350 行）、封筒の宛先と送り手はどちらも `dead_letters` である。
3. 配送前に明示の開始で置き換えると、1つ目は停止し、`Executor::dead_letter_listener: Option<ActorRef>` には2つ目が入る（同 537・845–846・1064 行）。置き換える前に積んだ封筒は境界に残る。
4. `Executor::deliver` はその封筒を取り出すと、欄の現在値を `take()` し、2つ目を `stop` する（同 4143–4150 行）。次の dead letter に対する記録が途切れる。setup のリスナーが先に上限に達した場合は、明示の開始1回で同じ順序になる。

## 2. Pekko が止める相手

Pekko v2.0.0 はシステムのログ用リスナーを1つ保持し、有効なら起動時に作る（`actor/ActorSystem.scala:844,1099–1100`）。リスナーは自身を3種類のイベントに登録し、終了時に自身の購読を外す（`event/DeadLetterListener.scala:57–61,69–70`）。一時停止期間を指定せず有限の上限に達すると、最後の1件を記録して `context.stop(self)` を呼ぶ（同 82–88・98–108 行）。停止の対象はその actor に限られる。Pekko はこの判断に停止の封筒も世代番号も使わない。

原典の `actor-tests/.../actor/DeadLetterSuspensionSpec.scala:70–84,85–101` は、有限の一時停止期間を指定した場合を検査する。4件目のログを1回観測し、期間経過後の7件目で記録が再開する。こちらの設定で選ぶのは一時停止の動作（`DeadLetterListener.scala:111–119`）。置き換えをまたぐ自己停止の回帰は、fraktor の公開 API で検査する。

## 3. 停止通知に開始時の世代を載せる

`Executor` に非公開の `dead_letter_listener_generation: u64` を加え、初期値を0とする。`Executor::start_dead_letter_listener` は呼ばれるたびに `checked_add(1)` で世代を進め、得た値をハンドラにコピーする。上限では世代を再利用せず、開始時に失敗させる。欄が空になってもカウンタは戻さない。setup と明示の開始は同じ採番を通る。

`StopDeadLetterListener { generation: u64 }` を停止通知とする。ハンドラは今と同じ条件で最後のログを出し、自分の世代を入れて `post_boundary.post` する。`Executor::deliver` は通知を取り出し、世代が現在値と一致するときだけ `take_dead_letter_listener()` して、取り出せた参照を `self.stop(&listener)` に渡す。世代が違う通知と空欄への通知も配送済みとして `true` を返す。古い通知や重複した通知が何通あっても、新しい欄は空にならない。

#472 の D1 に従い、明示の開始は従来どおり、前の参照の取得、`unsubscribe_all`、停止、新しい参照の作成、購読の順に行う。購読は executor のロックを解放した後に行う。#234 の所有の決まりに従い、参照の欄と世代は `Executor` が所有する。送り手のスレッドで動くハンドラに渡すのは世代の値だけで、executor の借用、リスナー自身への強参照、共有カウンタは追加しない。

## 4. 経路2の費用と測り方

`dead_letters_shared.rs:115–125,159,177,188,202` では、通常のペイロードを分類するたびに `suppression.lock()` を1回取り、型を登録表で引く。`Kill` と `"PoisonPill"` は手前で判定し、システムメッセージ専用の経路もこの検索を通らない。`publish` は `bus.get()` で購読先を読み、設定済みなら `trampoline.lock()` を1回取って現在値を複製する（同 236–245 行）。ロックを解放してから配送する。通常の未配送メッセージ1件を分類して公開する区間では、別々の spin ロックを各1回取る。

#230 のレビューで報告された登録表の差は単一スレッドで約0〜3 ns/件だった。#472 後の測定値や trampoline の費用はこの数字に含まれない。測る際は release ビルドで通常の未登録型、登録数、購読者、trampoline の設定と総件数を固定する。まず1スレッド、次に複数の送り手から同じ登録表と trampoline を使う条件で測る。比較用のビルドでは登録内容と配送結果を同じに保ち、登録表の読み方だけ、次いで trampoline の読み方だけを変える。ウォームアップ後に現行版と比較版を交互に実行し、配信件数を照合して、スレッド数別の ns/件（経過時間÷総件数）、反復の中央値と範囲を報告する。速度には合否の閾値を設けない。

## 5. 申し送り

**テストの書き手へ。** 両リスナーを `DeadLetterLogLimit::Count(1)` 相当、一時停止期間を `None` とし、対象イベントの `Info` を数える。1つ目の最後のログを観測しても、停止通知を配送するまでは境界を進めない。各ケースで2つ目を開始した後に境界を流し、次の通常の dead letter を1件送り、その前後のログ件数の差を取る。下調べで得た値と期待値は次のとおり。

| 2つ目を開始する時点 | 現行の増分 | 期待する増分 |
| --- | ---: | ---: |
| 1つ目の停止通知が配送待ち | 0 | 1 |
| 1つ目はまだ上限に達していない | 1 | 1 |
| 1つ目の停止通知を配送済み | 1 | 1 |

既存の `dead_letter_routing_property_test.rs:413–432` は、現役のリスナーの上限到達後に `Terminated.target()` が自分の参照と一致することを検査する。この検査と上表を合わせて、一律に通知を捨てる実装も検出できる。

**muse へ。** §3の変更箇所は `Executor` の初期化、`Executor::start_dead_letter_listener`、内部メッセージ `StopDeadLetterListener`、`Executor::deliver`。世代の照合を `take` より先に行う。置き換え時の購読解除と停止には既存の `ActorSystem::start_dead_letter_listener` を使う。

## 6. 差の一覧

`docs/pekko-differences/` に #240 の行はない。経路1は公開済みの置き換え操作で自己停止の対象を誤る後退であり、今回の修正で Pekko の自己停止の約束に戻す。明示の開始による置き換えは既存の #441 の行に記載済みである。経路2は同じ配送結果を得るための処理時間を扱う。どちらも新しい意味上の差を導入しないため、一覧に行は追加しない。
