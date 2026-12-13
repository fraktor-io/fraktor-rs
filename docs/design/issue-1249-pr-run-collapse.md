# #1249 PR 側の workflow の重複起動を定義で防ぐ

PR ごとの concurrency の group に入る run は、group ごとに実行中1本と待ち1本を超えない。これを `.github/workflows` の定義だけで保つ。`j5ik2o/ci` は変えない。group の分け方は下の方針に書く（RTR の手動の run は、方針7のとおり、PR と入力の組ごとの group に入る）。

## 前提（2026-12-05 の実測）

- head に cancelled の check run があるとき、キューに入れるかは観測が割れている。#1212 は、RTR の cancelled が8本あり、rollup が FAILURE のままでも、Fraktor CI Gate が緑になった2秒後（08:53:37 → 08:53:39）にキューに入った。#1221 は、必須の3つが 09:06:39 に緑になった。それでも、head に cancelled の RTR が1本だけ残った状態で、09:11 まで入らなかった。そこで、同じ head に cancelled の check run を残さないことを前提にする。
- 追い越された待ちの run は、check suite が cancelled になるだけで、check run を作らない。rollup にも入らない。これは隔離先で確かめた（ci-gate-sandbox #13、2aff138）。cancelled の suite が5つあっても、rollup の中身に cancelled は無く、外部の Cursor Bugbot を除いてすべて緑だった。
- `j5ik2o/ci@v1`（2ead62a）の評価は、ほかのチェックを待たない。`wait_for_other_checks` は名前が残っているだけで、モードを選ぶ入力になっている。runner を握って待つという見立ては当たらない。
- 評価は、ジョブを始めた時点で、PR の今の head とスレッドを読む。待ちを1本に畳んでも、残った run が最新の状態を出す。
- 直近6時間の RTR は518本で、うち CodeRabbit が起こしたのは307本だった。issue_comment の128本は、ほぼすべてが CodeRabbit の要約のコメントの作成（31件）と編集（約140回）から来ている。評価はこのコメントを無視する。
- 1件だけのレビューコメントも返信も、`pull_request_review` の `submitted` を伴う。隔離先で5件書くと、`pull_request_review_comment` と `pull_request_review` が5本ずつ起きた。

## 方針

1. RTR と Bug PR MBT は、concurrency を workflow の段に置き、PR ごとの group にする。`cancel-in-progress` は付けない。実行中1本と待ち1本になり、新しい run が来ると、待っていた run はジョブを作る前に消える。
2. Main PR CI と Quint Verify は、push（`synchronize`）のときだけ、古い head の実行中の run を取り消す。取り消しの跡は古い head にだけ残る。Gate は `if: !cancelled()` にし、取り消された run の Gate が runner の待ちに残らないようにする。
   - 再実行（`run_attempt` が2以上）は、最初の試行の head を使う。だから、run ごとに別の group に入れ、今の head の run を取り消したり、待ちを押し出したりしないようにする。Bug PR MBT も同じにする。RTR の再実行は、今の head と状態を読むので、PR の group のままでよい。
   - A から B へ push し、すぐ A へ戻した場合は、この受入条件の対象外とする。このとき、A の取り消された run の跡が今の head に残る。戻し方は、新しいコミットを push して head を変えることとする。
3. 起動を条件で減らす。
   - RTR は `pull_request_review_comment` の `created` を外す。
   - CodeRabbit の要約のコメントの変更は、run ごとに別の group に入れ、ジョブを作らない。
   - Bug PR MBT の `edited` のうち、タイトルだけの編集とボットによる本文の編集も、同じようにジョブを作らない。base の変更は、差分が変わるので判定し直す。
   - ジョブを作らない run を PR の group に入れると、評価すべき待ちを押し出してしまう。だから group を分ける。
   - #1251 で、さらに減らした。RTR は `pull_request_review_comment` を購読しない。ボットによるレビューの編集と、本文の無いボットのレビュー（既存のスレッドへの返信）も、ジョブを作らない。Bug PR MBT は `edited` を購読しない。
4. merge_group と schedule の run、それと pr_number を付けない workflow_dispatch の run（RTR の refresh-all など）は、それぞれ別の group に入れ、畳まない。pr_number を付けた RTR の手動の run は、方針7のとおりに畳む。
5. RTR のジョブの段のキュー（`review-thread-writer-pr-N`、`queue: max`）は残す。PR の status に書く event と手動の評価が、順に動く。
6. merge group の評価は、PR の head に書かない（`publish_status: "false"`）（#1723）。結果はジョブの成否として、`merge-group-status` が merge group の head に出す。PR の head に書かないので、writer のキューに入らず、前に並んだ event や手動の評価を待たない。
   - 2026-12-07、キューの先頭 #1674 の評価が、手動の評価の後ろで 00:27 から 02:14 UTC まで待った。その手動の評価は、GitHub のランナーを113分取れずにいた。そのあいだマージキュー全体が止まった。
7. pr_number を付けた手動の run も、group に入れて畳む（#1723）。group は PR と入力（`fix_commit_head`、`wait_for_other_checks`）の組ごとに分け、入力が同じ依頼だけを、実行中1本・待ち1本に畳む。
   - 手動の run は main の上に作られるので、置き換わった run の跡は PR の head に残らない。
   - どの group にも `cancel-in-progress` を付けない。取り消した check run が head に残る #1114 の形を作らないため。
