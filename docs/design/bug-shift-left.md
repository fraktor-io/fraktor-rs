# bug のシフトレフト：防げた段の分類と、前の段の検査

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキュー ruleset は有効・無効を切り替えられる。無効のときは PR が必須チェックと会話の解決を満たすと auto-merge（`gh pr merge --auto --squash`）で入り、有効のときはこの文書が書く `merge_group` の run がキューのツリーで走る。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

オーナーの指示（2026-12-06）「バグはその問題だけに閉じるのではなく、シフトレフトすることで未然に防げなかったのかを考えてください」「芋づる式に問題が露呈するのは事前の考慮が無かったからです」に応える設計の文書。bug を1件ずつ直して終わりにせず、その bug をいちばん早く捕まえられた段を問い、その段に検査を足して、同じ型の bug を作れなくする。

分類は末尾の「一覧」の表にあり、集計はその表から数えた。

## 対象

fraktor-io/fraktor-rs で 2026-12-03 以降に起票され、`bug` のラベルを持つ issue の 87 件（`gh issue list --label bug --state all --search 'created:>=2026-12-03'`、2026-12-06 に取得）。1件ずつ、本文の冒頭と、見つけた経緯を書いた文（「起票のきっかけ」「出どころ」「切り出し」「レビュー」「移植したとき」など）を読んで分けた。本文の全文は読んでいない。経緯の書かれていない issue は、本文の中身（原典との差の書き方、親の issue）で決めた。

## 段

bug を捕まえられたはずの段は、早い順に次の 7 つ。各 issue には、その bug を捕まえられた段のうちいちばん早いものを1つ付ける。

| 段 | 中身 |
|---|---|
| 設計 | 着手の前の周りの洗い出し。原典の振る舞いの照合、同じ根・同じ形の兄弟の経路、型やデータの形の選択、設計の前提を測ること |
| Spec | 原典 v2.0.0 の Spec のケースを、実装より先に移すこと |
| Quint | 状態遷移・順序・再入を action に持つ `.qnt` のモデルと、その反例 |
| 静的検査 | syn-check・clippy・workflow の lint など、コードを走らせずに落とす検査 |
| 試験の強さ | 負の対照・変異・本番の構成で走らせる試験・決定的な時計 |
| レビュー | 人とボットのレビュー |
| CI・運用 | workflow の起動の条件と数、ランナー、check_pr.sh、マージキュー、作業の手順 |

## 型

型は bug が見つかった経緯で分ける。どの型に入るかは、issue の本文の「起票のきっかけ」や「出どころ」から次の規則で決める。

| 型 | 名前 | 規則 |
|---|---|---|
| 1 | 直しの最中に隣の抜け | 別の issue の直し、その PR のレビュー、その照合から切り出された（「#N から切り出した」「#N のレビュー」「#N のときに」）。直した箇所と同じ根か同じ形の経路にある |
| 2 | 実装の後に Spec を移して落ちる | 実装があったあとで、原典の Spec のケースを移したら落ちた、または移せなかった（「Spec を移植したとき落ちた」「移せない」） |
| 3 | 自前の CI・運用の連鎖 | 不具合が `.github/workflows`・`scripts`・`tools`・作業の手順にあり、それを足すか変えたことで起きた |
| 4 | 後から足した検査で見つかる | あとから入れた検査（syn-check の規則、MBT の再生、負の対照の変異の実行）を既存のコードに流して見つかった |
| 5 | 最初の実装で原典との差を残した | 上のどれにも当たらない。最初の実装の段で、原典の機能を欠くか、原典と違う形（型の選択、一時的な差として登録した差、測っていない前提）を選び、原典との照合で見つかった |

## 集計

| 型 | 設計 | Spec | Quint | 静的検査 | 試験の強さ | レビュー | CI・運用 | 計 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 隣の抜け | 15 | 2 | 4 | 2 | 0 | 0 | 0 | 23 |
| 2 Spec が後 | 0 | 20 | 0 | 0 | 0 | 0 | 0 | 20 |
| 3 自前の CI | 0 | 0 | 0 | 0 | 3 | 0 | 12 | 15 |
| 4 後から足した検査 | 0 | 0 | 1 | 7 | 4 | 0 | 0 | 12 |
| 5 最初の実装で差 | 13 | 3 | 0 | 0 | 1 | 0 | 0 | 17 |
| 計 | 28 | 25 | 5 | 9 | 8 | 0 | 12 | 87 |

### 仮説の確かめ

運用担当の見立ての4型（直しの最中に隣の抜け、実装の後に Spec を移して落ちる、自前の CI の連鎖、後から足した検査で見つかる）は、87 件のうち 70 件（80%）を覆う。見立ては大筋で当たっている。

ただし、どの4型にも入らない 17 件があり、型 5 として足した。legacy-578 の子の issueは、mailbox の原典の機能を欠いたまま実装し、原典との照合で切り出したもので、ActorMailboxSpec を先に移していれば落ちた（段は Spec）。残りの多くは、最初の実装で原典との差を承知で残したもの（legacy-731 の testkit の dead letter の5件、legacy-730 の close の待ちの legacy-849）と、原典を表せない型を選んだもの（log class を `i32` にした legacy-703・legacy-866、子の表を作った順にした legacy-1222）、測らずに採った設計の前提（legacy-999 のリンカの振る舞い）である。どれも設計の段で原典と照合すれば作らなかった。

いちばん早い段で見ると、設計が 28 件、Spec が 25 件で、2つで 61%になる。Spec を段とする 25 件のうち 20 件が型 2 で、残りは型 5 の3件と型 1 の2件である。レビューをいちばん早い段とする bug は 0 件だった。レビューで見つかった bug（legacy-705・legacy-1015・legacy-1142・legacy-1229・legacy-1312 など）は、どれもレビューより前の段（設計での兄弟の経路の洗い出し、ガードを持ったままの呼び出しの静的検査）で捕まえられた。レビューは最後の網で、前の段の抜けを拾っていた。

### 型ごとの代表

- 型 1（23 件）。legacy-707・legacy-708・legacy-709 は legacy-702 のレビューから切り出した再入の3つの経路で、同じ再入のモデルがあれば1度に出た。legacy-1166 の直しのあと、別のスレッド、Kill・Identify、処理中のメッセージが順に見つかった。legacy-1205 のあと legacy-1291・legacy-1292 が残った。
- 型 2（20 件）。AskSpec の移植で legacy-1299〜legacy-1302 の4件、ActorSelectionSpec と DeathWatchSpec の移植で legacy-1305〜legacy-1309 の5件、SchedulerSpec で legacy-1174〜legacy-1176、LoggingReceiveSpec で legacy-1180・legacy-1181・legacy-1332、RoutingSpec で legacy-1355・legacy-1356 が落ちた。
- 型 3（15 件）。本文の編集で起動する run、PR ごとに畳まれない起動、windows の pwsh が途中の失敗を見落とす step、ローカルの check_pr.sh の同時実行、古い head で squash されたマージ。
- 型 4（12 件）。lock-callback の規則が legacy-1282〜legacy-1285 と legacy-1365 を見つけ、変異の実行が負の対照の弱さを見つけた。
- 型 5（17 件）。上の「仮説の確かめ」を見る。

## 型ごとの前の段の検査

オーナー裁定（2026-12-06）で、書かせるより強い仕掛けを型ごとに入れる。PR は分ける。

| 型 | 仕掛け | PR |
|---|---|---|
| 全部 | bug を閉じる PR の本文に見出し「未然に防げなかった理由（シフトレフト）」を必須にし、段と足す検査を CI で確かめる（下の節） | この PR |
| 2 | 台帳のノードの原典の Spec のケースを移し終えるまで（承認済みの除外を除く）、そのノードの主題の本番コードを変える PR を CI で止める。判定は `ledger/tools/spec_port_gaps.py` の結果を使う | 続き |
| 1 | PR 本文の「影響範囲」に、同じ根・同じ形の経路を `file:line` で並べ、各行に「この PR で直す」か「issue #N」を付けさせる。どれも付かない行があれば CI で落とす | 続き |
| 3 | `.github/workflows` や運用のスクリプトを変える PR は、マージの前にその PR のブランチで実際に動かし、起動した run の数を実測して本文に貼る。本文の見出しと run の URL を CI で確かめる。あわせて workflow の lint（PR ごとの concurrency、`edited`・`issue_comment` の購読、windows の step の `shell`）を fast gates に入れる | 続き |
| 4 | 新しい検査・規則・モデル（syn-check の規則、lint、試験の仕組み、`.qnt`）を入れる PR は、今の実装か過去の bug でその検査が落ちること（負の対照）を本文に示す。lock-callback を既定で有効にする | 続き |
| 5 | 設計の段の照合。一時的な差を `docs/pekko-differences.md` に足す PR に、原典の振る舞いを表せない理由を書かせる。型 1 の影響範囲の検査と同じ見出しに載せる | 続き |

どの仕掛けも、syn-check の allow や例外の一覧では通さない。各仕掛けは、この表の過去の bug（代表）で実際に落ちることを負の対照として示す。

## bug を閉じる PR の本文

`bug` のラベルの issue を閉じる PR は、本文に次の見出しを置き、閉じる bug ごとに `段 #N:` を1行と、`足す検査 #N:` か `足さない理由 #N:` のどちらかを書く。

```markdown
## 未然に防げなかった理由（シフトレフト）

- 段 #1282: 静的検査
- 足す検査 #1282: `tools/syn-check/src/rules/lock_callback.rs`（ガードを持ったままのクロージャの呼び出しを落とす）
```

- `段` は上の表の7つのどれか。
- `足す検査` は、この PR の差分にあるファイルのパス（ディレクトリは数えない）を `` ` `` で囲んで書くか、検査を足す別の issue の番号（閉じる bug 自身の番号は数えない）を書く。空や「なし」「特になし」だけなら落ちる。
- 検査を足さないときは、`足す検査` の代わりに `足さない理由 #N: <理由>` を書く。CI は通し、run の要約と notice に「人が確かめる」と出す。運用担当がそれを見て確かめる。
- PR を読めない（GraphQL の誤り、判定の途中の本文の編集）ときは落とさず、warning を出す。新しい run が判定する。
- 見出しの下の、コードブロックと HTML のコメントの外の行だけを読む。

検査は `scripts/bug_pr_shift_left.py` で、`.github/workflows/bug-pr-mbt.yml` の `Bug PR MBT evidence` のジョブの2つ目の step として走る。新しい workflow は作らないので、PR のイベントあたりの起動の数は増えない。本文の編集では走らない（`edited` を購読しない。legacy-1251）。本文を直したら、最新の run を再実行するか新しい head を push する。

workflow の `SHIFT_LEFT_SINCE` より前に作られた PR は判定しない。検査が入った時点で開いていた PR を、後から足した条件で止めないためである（運用判断、2026-12-06）。必須チェックには入れていない。ただし、必須でないチェックの失敗でも rollup が FAILURE になり auto-merge がキューに入らないので、`SHIFT_LEFT_SINCE` より後の PR には実質の必須になる。

issue の側は、`.github/ISSUE_TEMPLATE/bug_report.md` の最後の見出し「未然に防げなかった理由（シフトレフト）」に、起票の時点の見立て（段と足す検査）を書く。

## 一覧

型の番号は上の「型」の表のとおり。

| issue | 型 | 段 | その段に何があれば捕まったか |
|---|---|---|---|
| legacy-684 | 5 | Spec | ActorMailboxSpec の default-mailbox のケースを実装の前に移していれば、FIFO になることで落ちた |
| legacy-688 | 5 | 設計 | 原典の receive からの ActorSystem 再入に制約が無いこと（ActorCell.scala:568-585）を、実行許可の設計の前提に挙げていれば、早期拒否を選ばなかった |
| legacy-689 | 5 | 設計 | legacy-688 と同じ前提を no_std の判定方法まで含めて設計の段で決めていれば、std だけの判定にならなかった |
| legacy-695 | 5 | Spec | ActorMailboxSpec と MailboxConfigSpec の組み込み mailbox のケースを先に移していれば、組み込み名が引けないことで落ちた |
| legacy-696 | 5 | Spec | ActorMailboxSpec の RequiresMessageQueue のケースを先に移していれば、要件による選択が無いことで落ちた |
| legacy-697 | 3 | CI・運用 | pull_request の edited を購読する workflow を lint で止めていれば、本文の編集のたびの重複起動を作らなかった |
| legacy-703 | 5 | 設計 | log class を i32 にする型の選択の段で、原典の LogSource.fromActor がクラスを持つことを照合していれば、整数 3 で代えなかった |
| legacy-705 | 1 | 設計 | 系の終了の経路で捨てる状態（タイムアウトの callback が持つ保留中の返信）を設計の段で洗い出していれば、watcher への通知の抜けに気づいた |
| legacy-707 | 1 | Quint | 終了 callback の中からの stop と run_until_idle を action に持つ終了のモデルがあれば、通知の順の反例が出た |
| legacy-708 | 1 | Quint | 受信の中からの terminate を action に持つ終了のモデルがあれば、post_stop の欠落の反例が出た |
| legacy-709 | 1 | Quint | 入れ子の run で兄弟を止める action を持つモデルがあれば、残りの子から処理中の子が落ちる反例が出た |
| legacy-728 | 3 | CI・運用 | 本文の編集で起動する run が必須チェックを skipped で上書きすることを、workflow の起動条件の lint で見ていれば防げた |
| legacy-737 | 1 | 設計 | catcher から漏れた panic が最外まで抜ける経路を、legacy-393 の設計で全部挙げていれば、4つの場合の抜けは無かった |
| legacy-753 | 2 | Spec | ActorSystemSpec のケース 11 を実装の前に移していれば、性能の前提の誤りが先に出た |
| legacy-772 | 1 | 設計 | 原典の PromiseActorRef.stop の効果（約束の失敗と watcher への通知）を全部挙げていれば、legacy-745 で片方だけにならなかった |
| legacy-775 | 1 | 設計 | PromiseActorRef を止める呼び元（ActorSystem.stop と ActorContext.stop）を兄弟の経路として挙げていれば、legacy-772 と一緒に直せた |
| legacy-813 | 3 | 試験の強さ | ケース 11 の待ちを CI の混み具合に依らない形（試験の時計か十分な上限）で書いていれば、キューで落ちなかった |
| legacy-836 | 1 | Quint | 終了 callback の中からの terminate を action に持つ終了のモデルがあれば、callback より先の完了の反例が出た |
| legacy-837 | 1 | Spec | legacy-834 の初回の CI で落ちたときに、RoutingSpec・ConfiguredLocalRoutingSpec の router の Props の扱いのケースを先に移していれば、head と routee の mailbox の扱いが1度で決まった |
| legacy-849 | 5 | 設計 | legacy-730 で close の待ちを入れるときに、原典の close-actor-system-timeout と駆動の要否を設計で照合していれば、一時的な差を作らなかった |
| legacy-863 | 5 | 設計 | legacy-731 で TestEventListener を移すときに、原典の比較（自分の系の deadLetters）を設計で照合していれば、一時的な差を作らなかった |
| legacy-864 | 5 | 設計 | legacy-731 で system message の toString を原典どおりに持たせる設計にしていれば、型の名前で書かなかった |
| legacy-865 | 5 | 設計 | legacy-731 で原典の購読の形（event stream の DeadLetter）を設計で選んでいれば、直に出した DeadLetter を見落とさなかった |
| legacy-866 | 5 | 設計 | log class の型の選択（legacy-703 と同じ根）を設計の段で直していれば、固定の 3 を使わなかった |
| legacy-867 | 5 | 設計 | legacy-731 で原典の print の分岐を設計で照合していれば、どのフィルタにも当たらない警告を捨てなかった |
| legacy-868 | 4 | 静的検査 | ガードが生きている間の置き換えた値の drop を見る静的検査があれば、legacy-731 より前に見つかった |
| legacy-937 | 1 | Spec | legacy-916 のときに LoggerSpec の StdOutLogger のケース（L320）を先に移していれば、marker・MDC・cause の欠落で落ちた |
| legacy-938 | 5 | 試験の強さ | test-support を外した本番の std の構成でタイマーが撃たれることを確かめる試験があれば、scheduler を進める口が無いことで落ちた |
| legacy-969 | 4 | 試験の強さ | 再生の負の対照を、実装を壊した版（変異）でも流す仕組みがあれば、通知を省いた版が通ることに気づいた |
| legacy-973 | 4 | 試験の強さ | 同上。postStop を欠いた版で ordinaryTest の負の対照が通ることを、変異の実行で見つけられた |
| legacy-974 | 4 | 試験の強さ | 同上。callback を2回走らせる版で負の対照が並びの違いだけで通ることを、変異の実行で見つけられた |
| legacy-975 | 4 | 試験の強さ | 同上。フックを登録しない版で hookDiedBeforeUserTest が通ることを、変異の実行で見つけられた |
| legacy-983 | 5 | 設計 | with_permit の stop_all の周りの巻き戻しの経路（FatalOnUnwind の有無）を設計で挙げていれば、drop の panic で終了が止まる経路を残さなかった |
| legacy-999 | 5 | 設計 | 設計 §2.8 の「定義が2つならリンクの誤り」という前提を、採る前に最小の構成で測っていれば、黙って片方が選ばれることが先に分かった |
| legacy-1015 | 1 | 静的検査 | ロックのガードを持ったまま待つ呼び出し（recv_timeout など）を見る静的検査があれば、レビューより前に見つかった |
| legacy-1034 | 3 | CI・運用 | windows のジョブで複数行の run に shell を書かない step を workflow の lint で止めていれば、pwsh が途中の失敗を見落とす形を作らなかった |
| legacy-1068 | 1 | 静的検査 | Instant に Duration を足す + を checked_add に限る静的検査があれば、std の側でも見つかった |
| legacy-1113 | 3 | 試験の強さ | bug_pr_mbt.py の試験に向け替え・同名関数・長いフェンスの敵対的な入力があれば、マージより前に落ちた |
| legacy-1118 | 5 | 設計 | 原典の StashSupport.enqueueFirst のあふれの後処理（terminatedQueuedFor）を設計で照合していれば、再登録を落とさなかった（ActorWithBoundedStashSpec は Terminated のあふれを観測しない） |
| legacy-1142 | 1 | 設計 | legacy-1135 のときに駆動 Future の drop の経路（ActorSystem の Drop が terminate を呼ぶ）を挙げていれば、worker の上で終了を走らせなかった |
| legacy-1150 | 4 | Quint | actor_termination.qnt の Fixed の run を Rust で再生する段を最初から持っていれば、legacy-482 のときに見つかった |
| legacy-1154 | 3 | CI・運用 | PR ごとの concurrency と取り消しが必須チェックの rollup に残ることを workflow の lint で見ていれば、取り消された run を作らなかった |
| legacy-1166 | 2 | Spec | CoordinatedShutdownSpec のケース 27〜31（TestProbe を watch して PoisonPill で止める）を先に移していれば、止まらないことで落ちた |
| legacy-1167 | 2 | Spec | DispatchersSpec の use dispatcher in deployment config を先に移していれば落ちた（ActorMailboxSpec の 20 件も同じ配線を前提にする） |
| legacy-1174 | 2 | Spec | SchedulerSpec L870 を先に移していれば、補正を選べないことで落ちた |
| legacy-1175 | 2 | Spec | SchedulerSpec の固定遅延・固定レートの終了判定のケースを先に移していれば落ちた |
| legacy-1176 | 2 | Spec | SchedulerSpec の例外のケース（L272-316）を先に移していれば、既定の実行器が報告しないことで落ちた |
| legacy-1180 | 2 | Spec | LoggingReceiveSpec の log DeathWatch events を先に移していれば落ちた |
| legacy-1181 | 2 | Spec | LoggingReceiveSpec の log LifeCycle events を先に移していれば落ちた |
| legacy-1186 | 1 | 設計 | legacy-1167 のときに、deployment を引く兄弟の生成の経路（Pool の routee）を挙げていれば、同じ PR で直せた |
| legacy-1189 | 3 | CI・運用 | queue: max を選ぶときに、古い head 向けの評価が何本たまるか（1時間あたりの起動の数）を見積もっていれば、ランナーを塞がなかった |
| legacy-1191 | 1 | 設計 | legacy-1166 の直しで、permit を持たない別のスレッドからの送り手の経路を挙げていれば、同じ PR で直せた |
| legacy-1192 | 1 | 設計 | legacy-1166 の直しで、原典の autoReceiveMessage の兄弟（Kill・Identify）と postStop を挙げていれば、同じ PR で直せた |
| legacy-1205 | 1 | 設計 | legacy-1186 の判断のときに、原典の top-level の生成が非同期であることを照合していれば、同期の拒否に寄せなかった |
| legacy-1211 | 1 | 設計 | legacy-1203 のときに LightArrayRevolverScheduler.close の失敗の扱いを兄弟の経路として照合していれば、log の違いに気づいた（SchedulerSpec は失敗する task を流さない） |
| legacy-1220 | 3 | CI・運用 | 分類スクリプトでの作り直しと tsv の差分を CI で見ていれば、legacy-1122 のシンボリックリンクの時点で落ちた |
| legacy-1222 | 5 | 設計 | 子の表の順を原典の TreeMap（名前の順）に合わせる型を設計の段で選んでいれば、作った順にならなかった |
| legacy-1229 | 4 | 静的検査 | ガードを持ったままの wake を見る lock-callback が既定で有効なら、レビューより前に見つかった |
| legacy-1230 | 1 | 設計 | legacy-1222 のときに、子の表を回す兄弟の経路（親の停止と開始の再試行）を挙げていれば、同じ PR で直せた |
| legacy-1246 | 3 | CI・運用 | 検査の試験が環境変数（CARGO_TARGET_DIR）を外から引き継がない形で走ることを、check_pr.sh の設計で決めていれば落ちなかった |
| legacy-1249 | 3 | CI・運用 | issue_comment などボットが頻繁に起こすイベントを購読する workflow に PR ごとの concurrency を求める lint があれば、6時間で507本にならなかった |
| legacy-1251 | 3 | CI・運用 | workflow を足すときに、org のランナーの同時実行の上限と1時間あたりの起動の数を見積もっていれば、待ちが70本を超える前に分かった |
| legacy-1255 | 3 | 試験の強さ | scheduler の試験を壁時計でなく手で進める時計で書いていれば、並走で落ちなかった |
| legacy-1257 | 1 | 設計 | legacy-1192 の直しで、別のスレッドの送り手と処理中のメッセージの経路を挙げていれば、同じ PR で直せた |
| legacy-1282 | 4 | 静的検査 | lock-callback の規則が Switch を作った時点であれば、ガードの中の action の呼び出しで落ちた |
| legacy-1283 | 4 | 静的検査 | lock-callback の規則が Index を作った時点であれば、比較関数と Clone・PartialEq の呼び出しで落ちた |
| legacy-1284 | 4 | 静的検査 | lock-callback の規則が TestActor を作った時点であれば、フィルタの閉包の呼び出しで落ちた |
| legacy-1285 | 4 | 静的検査 | lock-callback の規則が FsmHandle を作った時点であれば、Clone・data_cloner の呼び出しで落ちた |
| legacy-1291 | 1 | 設計 | legacy-1205 のときに、guardian を親にする生成の入口（try_spawn_child・system_actor_of）を兄弟として挙げていれば、同じ設計で直せた |
| legacy-1292 | 1 | 設計 | legacy-1205 の設計で、mailbox のキューを作る番（guardian の Supervise）を原典と照合していれば、呼び出し元のスレッドで作らなかった |
| legacy-1299 | 2 | Spec | AskSpec L41・L50 を ask の実装の前に移していれば落ちた |
| legacy-1300 | 2 | Spec | AskSpec L72 を先に移していれば落ちた |
| legacy-1301 | 2 | Spec | AskSpec L94・L102・L117 を先に移していれば落ちた |
| legacy-1302 | 2 | Spec | AskSpec L258・L277 を先に移していれば落ちた |
| legacy-1305 | 2 | Spec | ActorSelectionSpec を ActorSelection の実装の前に移していれば、文字列のパスの選択が無いことで落ちた |
| legacy-1306 | 2 | Spec | ActorSelectionSpec の anchor からの選択のケースを先に移していれば落ちた |
| legacy-1307 | 2 | Spec | ActorSelectionSpec の toString・equals・hashCode のケースを先に移していれば落ちた |
| legacy-1308 | 2 | Spec | ActorSelectionSpec の forward to selection を先に移していれば落ちた |
| legacy-1309 | 2 | Spec | DeathWatchSpec の only notify when watching を先に移していれば、送る口が無いことで落ちた |
| legacy-1312 | 1 | 設計 | 兄弟の型（Behavior・ActorRef・BehaviorTestKit）と同じ T: Send だけの境界を設計で揃え、Send・Sync をコンパイルで確かめていれば、StashBuffer だけ T: Sync を求めなかった |
| legacy-1317 | 3 | CI・運用 | check_pr.sh に同時実行の上限を最初から持たせていれば、担当が増えた時点で詰まらなかった |
| legacy-1332 | 2 | Spec | LoggingReceiveSpec の now supervising TestActor[...] を先に移していれば落ちた |
| legacy-1340 | 3 | CI・運用 | レビューのスレッドを解決してから push する順を、Check unresolved comments が head の古さで止める形にしていれば、古い head で squash されなかった |
| legacy-1355 | 2 | Spec | RoutingSpec の default to all-for-one-always-escalate strategy を Pool の実装の前に移していれば落ちた |
| legacy-1356 | 2 | Spec | ConfiguredLocalRoutingSpec の wildcard-configure children を先に移していれば落ちた |
| legacy-1365 | 4 | 静的検査 | lock-callback が既定で有効なら、RoutedEndpoint の select の呼び出しで落ちた |
| legacy-1383 | 3 | CI・運用 | report_qnt_gaps_test を main の CI で必ず流していれば、赤のまま main に残らなかった |
