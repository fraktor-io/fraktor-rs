# Issue #1542: 監督の時間窓・多段ツリー・失敗フック返信・UID 衝突・`postStop` 失敗ログの Quint モデル設計

## 1. 目的とクリーンルーム前提

本設計文書は [fraktor-io/fraktor-rs#1542](https://github.com/fraktor-io/fraktor-rs/issues/1542) の Quint (`.qnt`) 仕様をまとめたものである。
すべてのモデルは **Apache Pekko v2.0.0 の原典ソースおよび原典テストのみ** からクリーンルームで導出し、fraktor 側の Rust 実装・テストには一切参照していない。

対象は新規 1 ファイルと既存 3 ファイルの拡張で構成される。

| 対象 `.qnt` | 種別 | 登録ファイル | 扱う Pekko v2.0.0 領域 |
|---|---|---|---|
| `crates/fraktor-actor/specs/restart_window.qnt` | 新規 | `quint-verify/restart_window.json` | 監督の再起動回数・時間窓 (`ChildRestartStats`, `RestartStrategySpec`) |
| `crates/fraktor-actor/specs/death_watch.qnt` | 拡張 | 既存 | `preRestart` 後の同名・新 UID 子再生成と古い `DWN` の非一致 (`UidClashTest`) |
| `crates/fraktor-actor/specs/actor_termination.qnt` | 拡張 | 既存 | 3 段ツリー中間 `Kill` 再起動連鎖 (`SupervisorTreeSpec`)、`handleChildTerminated` 内子生成 (`SupervisorMiscSpec` L143)、`postStop` 失敗時の Error ログと終了完遂 (`ActorLifeCycleSpec` L132) |
| `crates/fraktor-actor/specs/failure_cause.qnt` | 拡張 | 既存 | `preRestart` / `postStop` での失敗元 `sender()` 保持と返信 (`Ticket669Spec`) |

---

## 2. Apache Pekko v2.0.0 との対応

| `.qnt` / アクション・状態 | Apache Pekko v2.0.0 根拠（ファイル:行） | 意味論の要点 |
|---|---|---|
| `restart_window.qnt` `expectedPermission` / `computePermission` | `actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:47-87` | `(Some(r), _) if r < 1 => false`、`(Some(r), None)` は窓リセットなしの累積上限、`(x, Some(win))` は `x.getOrElse(1)`（未指定時は 1 回）かつ `(now - windowStart) <= win`（**閉区間 `<=`**）、窓超過で `count = 1, windowStart = now` にリセットして許可、`(None, None)` は無制限（immortal） |
| `restart_window.qnt` 証人 `run` 群 | `actor-tests/src/test/scala/org/apache/pekko/actor/RestartStrategySpec.scala:42, 90, 114, 172, 223` | 窓内上限停止 (L42)、無制限 (L90)、窓超過リセット (L114)、窓なし上限停止 (L172)、窓のみ指定で既定 1 回上限 (L223) |
| `death_watch.qnt` `actorUid` / `watchingUid` / `recreateChild` | `actor-tests/src/test/scala/org/apache/pekko/actor/UidClashTest.scala:67-80`、`Actor.scala:627-633`、`dungeon/DeathWatch.scala:100-124` | `preRestart` で旧子を unwatch・stop し、旧子終了後に同名・新 UID で子を再生成して watch した際、旧 UID の `DWN` が新 UID の watch に一致してはならない |
| `actor_termination.qnt` `threeLevelMiddleKillRestartsChildChainTest` | `actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorTreeSpec.scala:17-50`、`dungeon/FaultHandling.scala:278-297` | 3 段ツリー `p -> c1 -> g` で中間 `c1` に `Kill` が入ると、`p` が `c1` を再起動し、`finishRecreate` が生存子 `g` にも `Recreate` を送って再起動連鎖が完了する |
| `actor_termination.qnt` `spawn` (`WNone`/`WRecreation` 許可・`WTermination` 拒否) | `actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorMiscSpec.scala:143-162` | `handleChildTerminated` 実行前に旧子名が解放されているため同名子を再生成できる一方、親が `WTermination` 中は子生成を拒否する |
| `actor_termination.qnt` `finishTerminateWith` / `runSysPostStopFail` | `actor-tests/src/test/scala/org/apache/pekko/actor/ActorLifeCycleSpec.scala:132-140`、`dungeon/FaultHandling.scala:254-257` | `aroundPostStop()` が例外を送出しても捕捉して `Error` ログを出力し、`finishTerminate`（メールボックス閉鎖・親と監視者への通知）を完遂する |
| `failure_cause.qnt` `cFailingSender` / `cPreReplies` / `cPostStopReplies` | `actor-tests/src/test/scala/org/apache/pekko/actor/Ticket669Spec.scala:25-77`、`dungeon/FaultHandling.scala:101-104, 254` | `preRestart` と `postStop` の実行中は失敗メッセージの `currentMessage` (`sender()`) が保持されており、`sender() ! reply` が元の送信元へ届く |

---

## 3. 不変条件

### 3.1 `restart_window.qnt`
- `zeroRetriesNeverRestarts`: `maxRetries == Bounded(r)` (`r < 1`) のとき `restarts == 0`。
- `immortalNeverStops`: `(Unlimited, NoWindow)` のとき常に `alive` かつ `stops == 0`。
- `lifetimeBoundWithoutWindow`: `(Bounded(r), NoWindow)` (`r >= 1`) のとき `restarts <= r`、停止時は必ず `restarts == r`。
- `windowOnlyDefaultsToOne`: `(Unlimited, Within(win))` のとき各失敗が既定 1 回/窓の判定に一致する。
- `windowBoundaryAndResetMatchPekko`: 履歴 `history` の全失敗イベントが Pekko `ChildRestartStats` の判定・`count`・`windowStart`（閉区間 `<=` と窓超過リセット）に一致する。
- `deadStaysDead`: `stops <= 1` かつ `not(alive) == (stops == 1)`。

### 3.2 `death_watch.qnt`（追加分）
- `noStaleUidTerminated`: 古い UID を持つ `DWN` が、新しい UID を持つ同名子の watch に一致して `Terminated` を発生させない（`not(staleUidDelivered)`）。
- `noticeOnlyAfterStop`（UID 対応へ一般化）: 配送またはキュー投入された `Terminated` は、対象が `Closed` であるか、現在の `actorUid` より厳密に古い UID に対する通知のみに限る。

### 3.3 `actor_termination.qnt`（追加分）
- `noSpawnWhileTerminating`: `WTermination` 中の親の下に子を生成しない（`not(w.g.spawnedWhileTerminating)`）。
- `postStopFailuresAreLogged`: `postStop` 失敗回数と Error ログ記録回数が一致する（`w.g.postStopErrorsLogged == w.g.postStopFailures`）。
- `postStopFailureStillTerminates`: `postStop` 例外で `finishTerminate` が中断されてアクターが開いたままにならない（`not(w.g.postStopFailureLeftOpen)`）。
- 既存の `settledMeansResumed` 等により、3 段ツリー中間 `Kill` 後に生存子 `g` が停止・サスペンドのまま取り残されないことを検証する。

### 3.4 `failure_cause.qnt`（追加分）
- `hooksReplyToFailingSender`: `preRestart` / `postStop` からの返信先（`cPreReplies`, `cPostStopReplies`）がすべて失敗元送信者（`> 0`）であり、deadLetters (`0`) に落ちない。

---

## 4. 壊れたモード（負の対照実験）

すべての新規・拡張不変条件に対して、壊れた実装を模したモードで不変条件違反を再現することを確認している。

| `.qnt` | 壊れたモード | 注入する欠陥 | 破られる不変条件 | 対照テスト (`run`) |
|---|---|---|---|---|
| `restart_window.qnt` | `StrictWindowBoundary` | `(now - windowStart) < win`（厳密不等号） | `windowBoundaryAndResetMatchPekko` | `strictWindowBoundaryViolatesInvariantTest` |
| `restart_window.qnt` | `NoWindowReset` | 窓超過後に `count`/`windowStart` をリセットしない | `windowBoundaryAndResetMatchPekko` | `noWindowResetViolatesInvariantTest` |
| `restart_window.qnt` | `WindowOnlyUnlimited` | `(None, Some(win))` を無制限とみなす | `windowOnlyDefaultsToOne` | `windowOnlyUnlimitedViolatesInvariantTest` |
| `restart_window.qnt` | `ZeroRetriesAllowsOne` | `maxNrOfRetries == 0` でも 1 回再起動を許す | `zeroRetriesNeverRestarts` | `zeroRetriesAllowsOneViolatesInvariantTest` |
| `restart_window.qnt` | `ResetWithoutWindow` | `withinTimeRange == None` なのに時間経過でリセット | `lifetimeBoundWithoutWindow` | `resetWithoutWindowViolatesInvariantTest` |
| `death_watch.qnt` | `IgnoreUidOnDWN` | `DWN` 照合時に UID を比較せず名前だけで一致判定 | `noStaleUidTerminated` | `ignoreUidOnDwnTest` |
| `actor_termination.qnt` | `NoSurvivorRecreate`（既存モード） | `finishRecreate` が生存子 `g` を再起動しない | `settledMeansResumed` | `threeLevelMiddleKillNoSurvivorRecreateTest` |
| `actor_termination.qnt` | `SpawnWhileTerminating` | 親が `WTermination` 中でも `spawn` を許す | `noSpawnWhileTerminating` | `spawnWhileTerminatingViolatesInvariantTest` |
| `actor_termination.qnt` | `PostStopFailureUnlogged` | `postStop` 例外を捕捉しても Error ログを出さない | `postStopFailuresAreLogged` | `postStopFailureUnloggedViolatesInvariantTest` |
| `actor_termination.qnt` | `PostStopFailureAbortsTerminate` | `postStop` 例外で `finishTerminate` を中断し閉鎖しない | `postStopFailureStillTerminates` | `postStopFailureAbortsTerminateViolatesInvariantTest` |
| `failure_cause.qnt` | `ClearsSenderBeforePreRestart` | `preRestart` 前に `currentMessage`/`sender` を消去 | `hooksReplyToFailingSender` | `clearedSenderBeforePreRestartIsDetectedTest` |
| `failure_cause.qnt` | `ClearsSenderBeforePostStop` | `postStop` 前に `currentMessage`/`sender` を消去 | `hooksReplyToFailingSender` | `clearedSenderBeforePostStopIsDetectedTest` |

---

## 5. 到達性（全アクションの発火確認）

- `restart_window.qnt`: 全アクション `initWith`, `tick`, `crash` が 7 本の正の証人 `run`（`staysDeadAfterMaxRestartsWithinWindowTest`, `immortalWithoutMaxOrWindowTest`, `restartsAfterWindowExpiresTest`, `stopsAfterMaxRetriesWithoutWindowTest`, `windowOnlyDefaultsToOneRetryTest`, `boundaryIsInclusiveTest`, `zeroRetriesStopsImmediatelyTest`）で発火し、かつ `init` + `step` によるランダム探索でも到達する。
- `death_watch.qnt`: 新規アクション `recreateChild` が `uidClashPreRestartWitnessTest` で発火し、既存の 10 アクションも `allActionsWitnessTest` 等で全発火する。
- `actor_termination.qnt`: 新規アクション `runSysPostStopFail` が `postStopFailureLogsErrorAndCompletesTerminateTest` で発火し、3 段再起動連鎖 (`threeLevelMiddleKillRestartsChildChainTest`)・`handleChildTerminated` 後再生成 (`recreateSameNameChildInHandleChildTerminatedTest`) も証人 `run` で到達する。
- `failure_cause.qnt`: `childThrows`, `decideAtP`, `decideAtG`, `restartParent`, `restartChild`, `stopChild`, `stopParent` のうち `preRestart` 返信経路と `postStop` 返信経路が `preRestartRepliesToFailingSenderTest` / `postStopRepliesToFailingSenderTest` でそれぞれ発火する。

---

## 6. 検証規模と実行結果

すべて `heavy-queue` 経由で Quint 0.35.0（`--backend=rust`）により検証した。

| 仕様ファイル | `quint typecheck` | `quint test` | `quint run --invariant=invariant` | 再現シード |
|---|---|---|---|---|
| `crates/fraktor-actor/specs/restart_window.qnt` | OK | 12 passing (329ms) | 2000 samples / 20 steps: No violation (130ms, 15385 traces/s) | `0xf7b81d1b9ac7c561` |
| `crates/fraktor-actor/specs/death_watch.qnt` | OK | 19 passing (1893ms) | 2000 samples / 20 steps: No violation (714ms, 2801 traces/s) | `0xf4605d611955849d` |
| `crates/fraktor-actor/specs/failure_cause.qnt` | OK | 11 passing (252ms) | 2000 samples / 15 steps: No violation (54ms, 37037 traces/s) | `0xe136e3b44aacdb22` |
| `crates/fraktor-actor/specs/actor_termination.qnt` | OK | 109 passing (22974ms) | 1000 samples / 20 steps: No violation (1266ms, 790 traces/s) | `0x6df3a71713f6c690` |

---

## 7. モデルから見えないもの（限界・スコープ外）

1. **実時間・単調時計精度**: `restart_window.qnt` は離散論理時刻 `now` による `<=` / `>` 境界のみを扱い、`System.nanoTime` / `Instant` の分解能・OS タイマー遅延・スレッドスケジューリングジッタはモデル外。
2. **マルチ子合算戦略 (`AllForOneStrategy` × 時間窓)**: `restart_window.qnt` は `ChildRestartStats.requestRestartPermission` 単体の状態遷移に焦点を当てており、複数子失敗時の `AllForOneStrategy` 側での統計共有・全子停止の同時競合は扱わない。
3. **イベントストリーム配送詳細**: `actor_termination.qnt` の `postStop` 失敗ログは「Error ログが記録された回数」を抽象カウンタで表しており、`EventStream` の購読・フィルタリング・フォーマット内容はモデル外。
4. **UID 衝突の規模**: `death_watch.qnt` では子 `"c"` の再生成を UID 1 → 2 の 1 回に上限化しており、3 回以上の連続再生成や複数同時同名衝突は扱わない。
5. **動的ツリー深さ**: `actor_termination.qnt` のツリーは 3 段固定（`p -> c1 -> g`, `p -> c2`）であり、4 段以上の任意深さツリーは構造上省略している。

---

## 8. 見直しと MBT への接続（claude / claude-opus-5-5）

### restart_window.qnt

- **本番の関数との対応**：fraktor の `RestartHistory::request_permission`（`crates/fraktor-actor-kernel/src/kernel/supervision/restart_history.rs`）は、原典の `ChildRestartStats.requestRestartPermission` の4つの枝を写す。仕様の `expectedPermission` と枝ごとに一致する。
- **検査の大きさ**：Neon の形では、Apalache の 12 手で約100秒かかり、登録の上限（60秒）を超えた。重さの元は、すべての失敗を `history`（リスト）に残し、不変条件で毎回全部を調べていたことである。不変条件はすべての状態で調べられるので、最後の失敗だけを調べても、各失敗を一度ずつ調べることになる。そこで `history` を最後の1件（`hasLast`・`last`）に替えた。12 手は約10秒、20 手は約34秒で、登録（12手60秒・20手90秒）の半分に収まる。
- **Rust の再生**：`crates/fraktor-actor-kernel/src/kernel/supervision/restart_window_mbt_test.rs`（`restart_history` の試験の下）が、run の上限と窓で `RestartHistory` を作る。`tick` で時計を秒単位で進め、`crash` で許可を尋ねる。各段で、数・窓の始まり・生死・再起動と停止の数を比べる。正の run 7本が通る。壊れたモード5つは、それぞれを正の run 1本の `initWith` に当てた変異として、どれも `crash` の段で退ける。

### failure_cause.qnt

- 再生の子は、原典の Ticket669Spec と同じく `pre_restart` と `post_stop_with_context` で `sender()` に返す。失敗するメッセージは、値ごとの送り手（モデルの `cFailingSender` と同じ番号）から送る。フックが返した送り手の番号を、`cPreReplies`・`cPostStopReplies` と比べる。失敗するメッセージの無いフック（`post_restart` の失敗のあとの停止など）は、モデルと同じく記録しない。送り手を失ったフックは、返信の欠けとして現れる。
- 正の run を2本（`preRestartRepliesToFailingSenderTest`・`postStopRepliesToFailingSenderTest`）、壊れたモードを2つ（`ClearsSenderBeforePreRestart`・`ClearsSenderBeforePostStop`）足した。どちらのモードも、フックの段で、モデルの 0 と本物の 1 の食い違いとして退ける。

### actor_termination.qnt

- 正の run を3本足した：`threeLevelMiddleKillRestartsChildChainTest`、`recreateSameNameChildInHandleChildTerminatedTest`、`postStopFailureLogsErrorAndCompletesTerminateTest`。
- 再生の直し：外の watcher が受けた `Terminated` を、名前の今の参照で名前に戻していた。そのため、同じ名前で作り直すと、前の個体の知らせを数えられなかった。そこで、作ったすべての参照を個体の番号と一緒に持つようにした。
- `runSysPostStopFail` を足した：スクリプトが `post_stop` を panic させる。系が発行した Error を数え、モデルの `postStopFailures`・`postStopErrorsLogged` と比べる。
- 負の対照：既存の `NoSurvivorRecreate` を3段の run にも当てた（`g` の段で食い違う）。`SpawnWhileTerminating` は自分の run（`c2` の spawn で食い違う）で退ける。`PostStopFailureUnlogged`（Error の数で食い違う）と `PostStopFailureAbortsTerminate`（`p` が閉じない）は、`postStop` の正の run に当てて退ける。

### death_watch.qnt

- Neon の `uidClashPreRestartWitnessTest` と `ignoreUidOnDwnTest` は、古い子の知らせが `w` に届く前に、入力（watch の付け替え）を挟む。death_watch の再生は、入力のたびに待つものを処理するので、この順を作れない。
- そこで、executor が取る順の run `uidClashRecreatedChildIsWatchedAfreshTest` を足して再生した。`p` が再起動し、古い子の知らせを何も watch していない状態で受け、同じ名前で子を作り直して、新しい子を watch する。再生は `recreateChild` を `Executor::spawn_child` で行う。
- `IgnoreUidOnDWN` を Rust の再生で退けるには、知らせを待たせたまま入力を入れる段が要る。この作業は #1715 で追う（`actor_termination` の再生の `Pace::Stepped` と同じ形）。
- `recreateChild` の前提（PR #1725 のレビュー）：古い子のメールボックスは新しい子へ引き継がない。executor は、古いメールボックスを閉じて（`queued_to_dead_letters`）から親に知らせる。そこで、system message（`sys`）は閉じたセルの経路（`routeClosed`）で処理し終えてから作り直す。通常のメッセージ（受け取られなかった `Terminated`）は、作り直しで捨てる。`normal` が空になるのを待つと、取り消し済みの `Terminated` が残る停止の経路（`restart("p")` のあとの `finishStop("c")`）で、作り直しが永久にできなくなるからである。`deadLetters` は system message だけを記録するので、捨てたものは数えない。また、どの watcher も古い子の `Terminated` を待っていないことも前提にした。`terminatedQueued` は名前で照合するので、待っている古い知らせが新しい子のものと取り違えられるからである。この前提は経路を狭めているので、`(actor, uid)` の鍵にして外す作業を #1735 で追う。

### PR #1725 のレビューで切り出したもの

- 同名の子の生成（`SupervisorMiscSpec` L143）は、フックから戻った後の run と、フック内で生成する `respawnSameNameDuringChildTerminatedTest`（#1733）で確かめる。Rust の再生はフック内で同じパスと別の UID を観測し、名前の解放を後に回したトレースをそのステップで退ける。Quint でも `releasingTheNameAfterTheHookLosesTheChildTest` が、名前の解放を後に回すと親が子を失うことを示す。終了中の親がフックで名前を拒むときにフックが失敗することは、`respawnRefusedWhileTheParentTerminatesTest`（`ChildrenContainer.scala` L205-206、`FaultHandling.scala` L335-338）と Rust の再生で確かめる。
- `runSysPostStopFail` が `handleTerminate` の規則（退避、watcher への知らせ、名前の解放）を通らない点：#1734 で直す。
- `restart_window` の負の対照は、履歴の値でなく、crash への答え（生死、再起動と停止の数）の食い違いで、run の最後まで見て退けるようにした（PR #1725 のレビュー）。

### 登録

`mbt-replays/` に `restart-window.json`・`restart-window-mutants.json`・`death-watch.json`・`death-watch-mutants.json` を足した。`death_watch.qnt` は今まで再生が未登録だった。`actor-termination`・`failure-cause` は既存の登録のまま。`quint-verify/restart_window.json`（Neon）は時間の見直しのうえでそのまま使う。bug ではないので `ledger/mbt-targets/` は足さない。
