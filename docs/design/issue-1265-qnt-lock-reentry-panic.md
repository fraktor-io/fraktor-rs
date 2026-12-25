# .qnt にロック区間・再入・panic を action として足す（#1265）

## 起票のきっかけ

ロック・スレッド・panic の bug 7件（#1229・#1191・#1257・#1175・#1150・#1142・#983）は、Quint の仕様と MBT をすり抜けた。仕様の action が、ロックを持つ区間、その中の外部の呼び出し、再入、panic と巻き戻しを1つの手にまとめていて、間に起きることを表せなかったためである。

## 足す action の型

仕様ごとに、次の4つを独立した action に分ける。名前は既存の仕様（`event_sink_replacement.qnt` の `held`、`boundary_close.qnt` の `drive` と `callerUnwound`、`execution_permit.qnt` の `unwindAll`）に合わせる。

| 手 | action | 状態 | 不変条件の例 |
|---|---|---|---|
| ロックの取得・解放 | 取る手（`drive` など）と `release` を分ける | `locked`（または `held`） | — |
| ロックの中の外部の呼び出し | 利用者のコード（drop・`wake`・callback）を呼ぶ手を、解放の後に置く | 呼んだときに `locked` だったかを残す（`droppedUnderLock`） | 外部の呼び出しはロックの外で走る |
| 再入 | 外部の呼び出しから同じ系へ入る手（`reenter`） | 入ったときのロックの持ち手 | ロックを持つ間の再入が無い |
| panic と巻き戻し | 外部の呼び出しが panic する分かれ（`Unwinding` の相）と、巻き戻しの手（`unwind`） | 巻き戻しが残した印（`fatal` など） | 巻き戻しのあとも、次の駆動で約束を果たせる |

修正前の振る舞いは、`step` に入れない bug の action（`unwindBugLeavesFatalClear` など）として仕様に置き、`expect(not(invariant))` の run で不変条件が破れることを示す。Rust の負の対照は、同じ振る舞いを表す fixture の変異（`scripts/quint_fixtures/<名前>.py` の `Mutant`）を再生し、実装が変異と違う段で退ける。

Rust の再生は、仕様が分けた手を1回の呼び出しの中で走らせることが多い（ロックの解放も drop も、1回の駆動の中にある）。その場合、再生は1回の呼び出しを1つの action に当て、中の手では何もせず、仕様が止まった相（`Idle`）の状態だけを比べる。ロックの中かどうかのような、Rust から見えない状態は仕様の不変条件だけで守る。

## 対象の .qnt

| .qnt | 今あるもの | 足す action | bug | 進め方 |
|---|---|---|---|---|
| `crates/actor/kernel/specs/impl/fatal_stop_unwind_impl.qnt`（新規） | — | stop を、ロックの中で取る手、解放、セルの drop（panic の分かれ）、巻き戻し、boundary の close、完了に分けた | #983（#971 の兄弟） | この PR |
| `coordinated_shutdown_tasks.qnt` | 登録・取り消し・phase の開閉 | 通知（`wake`）と poll を分け、通知元が future の読む lock を持つ手を足す | #1229 | #1229（系と結線する子 C で直すときに、同じ PR で足す） |
| `execution_permit.qnt` | 同じスレッドの再入、`unwindAll` | permit を持たない別のスレッドからの `lend` | #1191・#1257 | #1277 |
| `actor_termination.qnt` | system message の処理の成否（`ok`） | `faultRecreate` の assert の失敗と、その巻き戻し | #1150（issue と当初の表は #1142 と書いた） | #1278（`docs/design/issue-1278-actor-termination-assert-unwind.md`） |
| `tokio_tick_shutdown.qnt` | 駆動の中止、callback の応答 | 中止した Future の drop がその場で走らせる終了と、同じ worker の待ち | #1150 | #1279 |
| `repeating_message_scheduler.qnt` | 反復の予約と取り消し | ハンドルの手放しと `Weak` の昇格 | #1175 | #1280 |
| `mailbox_scheduling.qnt` | 送り手と worker の手順 | mailbox の lock の区間、その中の外部の呼び出しと再入 | （AGENTS.md の Arc・ロックの行） | #1281 |
| `system_termination.qnt` | 停止の順序、終了 callback | 駆動の区間と、その中から系を呼ぶ再入（#688・#689） | — | #1288（#1229 の後） |

## fatal_stop_unwind.qnt（#983）

### 原典との対応

`pekko.jvm-exit-on-fatal-error` を切った系では、捕まえられなかった致命的な失敗のあと、uncaught handler が `terminate()` を呼ぶ（`ActorSystem.scala:894-896`）。`terminate()` は終了を始めて戻り、終了は非同期に進んで、終了 callback がすべて終わったあとに `whenTerminated` を完了させる（`ActorSystem.scala:1335-1363`）。actor の後片付けの失敗は終了を止めない。`finishTerminate` は `postStop` の失敗を捕まえて publish し、後の手を `finally` で全部走らせる（`dungeon/FaultHandling.scala:247-276`）。

fraktor は、セルの drop を `finally` で囲めない。stop は、actor を executor の表からロックの中で取り出し、ロックを外してから、閉じた mailbox が返すセルを drop し、そのあと boundary を閉じて終了を完了させる（#957）。drop が panic すると stop から巻き戻るので、同じ呼び出しでは終了を完了できない。stop を囲む guard（`FatalOnUnwind`）が、boundary が開いているうちに系に致命の印を付け、次の駆動が stop をもう一度走らせて終える。原典の終了は失敗のあともそのまま進んで終わり、fraktor の終了は次の駆動を待って終わる。どちらも終了は完了する。この時点の差は #971 の `terminate_system` の経路からあり、`docs/pekko-differences.md` に「環境の違い」の行として置いた。

致命の印から走る stop は、系の終了 callback を走らせずに捨てる（`mark_fatal` と、印のある `stop_all`）。これは `docs/pekko-differences.md` の #480 の行（fatal unwind 後に利用者コードを再実行しない）のとおりで、この PR は変えない。`finish_fatal_termination` の経路では、直す前は drop の panic のあと callback は走るが終了は完了せず、直した後は終了が完了し callback は捨てられる。回帰の試験はこの後者を確かめる。

### 直したこと

#971 で `terminate_system` の stop には guard があった。致命の印から駆動が始める stop（`Executor::with_permit`）と、致命的な配送が中断した終了を閉じる stop（`finish_fatal_termination`）には guard が無く、drop の panic で巻き戻ると印が消えたまま残り、終了が完了しなかった（#983）。両方を `stop_all_marking_fatal_on_unwind` に替えた。これは `stop_all` の巻き戻しを `catch_unwind` で受け、受けた後で `mark_fatal` を呼び、panic を投げ直す。`mark_fatal` が捨てる終了 callback の drop を、巻き戻しの外で、1つずつ `ignore_unwind` で囲んで走らせるためである（巻き戻しの最中に callback の drop が panic すると、二重 panic でプロセスが落ちる）。issue の候補1である。ほかの `stop_all` の呼び出し（`terminate_system` と、そこから呼ぶ `finish_system_guardian`）は、`terminate_system` の guard の中にある。候補2（`stop_all` の中で `held` の drop の巻き戻しを受けて印を戻す）は、その guard と同じ印付けを `stop_all` の中にも持つことになるので採らない。

### 仕様

- 状態：`phase`（`Idle`・`Taken`・`Dropping`・`Unwinding`・`Closing`・`Completing`）、`fatal`、`routesClosed`、`locked`、`cellHeld`、`cellDropped`、`dropPanics`、`droppedUnderLock`、`boundaryClosed`、`completed`。
- action：`failFatally`、`drive`（印があれば印を消し、routes を閉じ、ロックの中で actor を取る）、`release`、`dropCell`、`unwind`（guard が印を付ける）、`closeBoundary`、`complete`。修正前は `unwindBugLeavesFatalClear`（印を付けない）で、`step` に入れない。
- 不変条件：
  - `endIsReachable`：駆動の間で routes が閉じていれば、終了は完了しているか、印が残っている。
  - `noForeignDropUnderLock`：セルの drop はロックの外で走る。Rust の再生からはロックが見えないので、仕様だけが守る。ロックの中で drop する `dropCellBugUnderLock`（`step` に入れない）と run `dropUnderTheLockTest` で、破れることを示す。
  - `boundaryClosesAfterTheDrop`、`completesAfterTheBoundary`：#957 の順序。
- run：`endsWithoutPanicTest`、`dropPanicEndsAtTheNextDriveTest`、`unwindBugLeavesTheEndOpenTest`（`expect(not(endIsReachable) and not(invariant))`）、`dropUnderTheLockTest`（`expect(not(noForeignDropUnderLock) and not(invariant))`）。

### 再生と負の対照

- 再生：`crates/actor/kernel/src/kernel/executor/fatal_stop_unwind_mbt_test.rs`。`failFatally` は `mark_fatal`、`drive` は `Executor::with_permit` を `catch_unwind` で囲んで1回呼ぶ。`Idle` の段で、`fatal`、`is_terminated`、セルの drop と boundary の close の記録、終了の Future の完了を比べる。
- 負の対照：fixture の変異 `unwind_leaves_fatal_clear`（`unwind` が印を付けない）。`dropPanicEndsAtTheNextDriveTest` を `unwind` で切った run を再生し、`unwind` の段で実装（`fatal=true`）が変異（`fatal=false`）と違うことを確かめる。
- 修正前：`with_permit` を guard なしの `stop_all` に戻すと、正の再生は `unwind` の段で `fatal=false` になって落ち、負の対照は「実装が変異に従う」で落ちる（手元で確かめた）。
- 回帰：`executor_value_test.rs` の `a_panic_in_the_drop_of_a_cell_on_the_fatal_path_is_marked_fatal_and_the_next_drive_ends_the_system`（`with_permit` の経路）と `a_panic_in_the_drop_of_a_cell_when_the_fatal_delivery_ends_the_system_is_marked_fatal`（`finish_fatal_termination` の経路）。どちらも修正前に落ちることを手元で確かめた。

## mailbox_scheduling.qnt（#1281）

### 原典との対応

Pekko の mailbox はこの種のロックを持たない。状態語は compare-and-set で変わり、閉じた mailbox が残した物は `Mailbox.cleanUp` がロックを持たずに dead letters へ渡す（`dispatch/Mailbox.scala:354-368`）。fraktor の mailbox は、閉じたかどうか、system message の列、actor の置き場を1つのロック（`Mailbox` の gate）で守る。close は gate の中で閉じて中身を取り出し、gate を外してから、待っている送り手を起こし（`wake_waiting_senders`）、取り出した actor は呼び出し側が gate の外で drop する（`Mailbox::close`、`release_cell`）。drop と wake は mailbox の持たないコードで、そこから同じ mailbox を呼ぶと gate を取る。kernel のロックは再入できないので、gate を持ったままの drop や wake は戻らない。

（追記、#2439）system message の列は gate から外れ、ロックの無い列に替わった。仕様の `control`・`decide` と system の列の手は、gate を待たない。gate が守るのは、閉じたかどうかと actor の置き場である。

### 仕様

- 状態：`st.gateHeld`、`st.cell`（`InSlot`・`WithRun`・`Owed`・`Dropping`・`Dropped`）、`st.wakeOwed`、ghost の `st.foreignCallUnderLock`・`st.reentryUnderLock`。
- action：close（`closeOutside` と、Terminate を扱う `processSystem`）が gate を取ったまま終わり、`releaseGate` で外す。`wake`、`dropCell`、`dropDone` は gate の外でだけ走る。`reenter` は drop の最中に actor の `Drop` が同じ mailbox へ送る手で、閉じた mailbox なので dead letter になる。gate を取るほかの手（`send`、`control`、`decide`、`take`、system の列の手、`decideFinish`、`finishIdle`、`panicInvoke`）は gate が空くのを待つ。修正前に当たる振る舞いは `wakeBugUnderLock` と `dropCellBugUnderLock`（gate を持ったまま起こす・drop する）で、`step` に入れない。
- 不変条件：`noForeignCallUnderLock`（wake と drop は gate の外で始まる）、`noReentryUnderLock`（gate を持つ間に mailbox へ戻る呼び出しが無い）、`openMailboxKeepsTheActor`（開いた mailbox の actor は置き場か run の手にある）。
- run：`closeOutsideDropsTheActorOutsideTheGateTest`（gate を持つ間は `dropCell` が走れない）、`closeOutsideLetsGoOfTheGateFirstTest`、`terminateInTheRunDropsTheActorAtTheEndTest`、`theRunWaitsForTheGateTest`、`wakeUnderTheLockTest`・`dropUnderTheLockTest`（`expect(not(...) and not(invariant))`）。`wake` か `dropCell` から gate の条件を外すと、`quint run --invariant=invariant --max-steps=20` が違反を返す（手元で確かめた）。

### 再生と負の対照

- 再生：`crates/actor/kernel/src/kernel/dispatch/mailbox_scheduling_mbt_test.rs`。状態語に加えて、actor の置き場を本物の `Mailbox` で再生する。`take` は `acquire_cell_for_run`、`finishIdle` と巻き戻しは `release_cell`、close は `Mailbox::close` を呼び、返ってきた actor を `dropCell` で預かり `dropDone` で drop する。actor の `Drop` は自分の mailbox へ送り、閉じていると断られて戻ることを確かめる。`Mailbox::close` は gate の解放と wake を1回の呼び出しの中で済ませるので、`releaseGate`・`wake`・`reenter` は再生では何もしない。gate を持つかどうかは仕様の不変条件だけで守る。gate の中で drop すると再生は戻らないので、`finishes_within` で囲んで時間切れで落とす。
- 負の対照：仕様の変異 `close-drops-the-actor`（close が actor を取り出さずに drop する）と `closed-slot-keeps-the-actor`（閉じた置き場へ actor を戻す）。どちらも、実装の actor の置き場（`Owed`）が変異と違う段で退ける。
- 修正前に当たる実装：`release_cell` が閉じた置き場で actor をその場で drop するように壊すと、正の再生は gate の中の drop で戻らず、期限の時間切れ（`the replay of mailbox_scheduling did not return within ...`）で落ちる（手元で、期限を 120 秒にして確かめた）。
