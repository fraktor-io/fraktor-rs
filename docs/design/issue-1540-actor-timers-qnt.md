# Issue #1540: `actor_timers.qnt` 設計メモ（Pekko v2.0.0 クリーンルームモデル）

- 対象 issue：`#1540`（通常アクターの `Timers`・監督・Stash 連動）
- モデル：`crates/actor/bundle/specs/interface/actor_timers_contract.qnt`（module `actor_timers`）
- 登録：`quint-verify/actor_timers_contract.json`
- 作成方針：Pekko v2.0.0 の原典ソースおよび試験のみから作成（fraktor 側のコードは参照していない）。後続の Opus 担当が 1:1 の Rust MBT（`actor_timers_mbt_test.rs`）および `ledger/mbt-targets/`・`mbt-replays/` へ接続する前提の仕様モデル。

---

## 1. 原典（Pekko v2.0.0）の行との対応

| モデル要素 | Pekko v2.0.0 ファイル・行 | 対応する振る舞い |
|---|---|---|
| `owner`（インカーネーション ID） | `actor/src/main/scala/org/apache/pekko/actor/Timers.scala:34`, `dungeon/TimerSchedulerImpl.scala:30, 140-143` | アクター再起動ごとに新しい `TimerSchedulerImpl` が作られ、旧インカーネーションの `TimerMsg` は同キー・同世代でも `owner ne this` で破棄される |
| `timerGen`（単調増加世代） | `dungeon/TimerSchedulerImpl.scala:64-68, 90, 144-156` | `startTimer` のたびに世代を進め、同キーで置換された旧世代の `TimerMsg` を破棄する |
| `startSingle` / `startRepeating` | `dungeon/TimerSchedulerImpl.scala:70-109` | 同キーの既存タイマーをキャンセルし、新世代の `Timer` を登録してスケジューラへ予約する |
| `fireTimer` | `dungeon/TimerSchedulerImpl.scala:98-105` | 予約済みタイマーが発火し、`TimerMsg(key, gen, owner)` をメールボックス末尾へ積む（`replace` / `cancel` / `restart` / `stop` との競合を再現） |
| `cancelTimer` | `dungeon/TimerSchedulerImpl.scala:114-124` | 指定キーを `timers` から削除（未登録キーでも無操作）。既にメールボックスにある `TimerMsg` は `deliverNext` 時に破棄される |
| `deliverNext`（`TimerEnv` 受理・破棄・単発削除） | `Timers.scala:51-67`, `dungeon/TimerSchedulerImpl.scala:133-159` | 未登録・`owner` 不一致・`gen` 不一致は破棄。一致すれば受理し、非繰り返し（`!repeat`）は `timers` から即座に削除する |
| `deliverNext`（`PoisonPill`） | `Timers.scala:55-56`, `TimerSpec.scala:70-72, 309-315` | `AutoReceivedMessage` はユーザ `receive` ではなく `autoReceiveMessage` に渡され、アクターを停止して `aroundPostStop`（`cancelAll`）を実行する |
| `deliverNext`（Stash 中のアンラップ） | `Timers.scala:57-61`, `Stash.scala:88-102`, `TimerSpec.scala:368-450` | `actorCell.currentMessage` をアンラップ済みペイロードへ差し替えてから `receive` を呼ぶため、`stash()` は `PlainEnv(payload)` を退避し、`unstashAll()` 後に通常メッセージとして配信される |
| `deliverTimerAndFail` | `Timers.scala:41-44, 57-61`, `TimerSpec.scala:326-360` | タイマー由来の通常メッセージ処理で例外が起きると、`aroundPreRestart` が全タイマーをキャンセルし、`preRestart` へアンラップ済みメッセージが渡される |
| `triggerRestart` | `Timers.scala:41-44`, `Stash.scala:88-90`, `TimerSpec.scala:251-300` | 通常例外による再起動で `aroundPreRestart` が `cancelAll()` を呼び、`preRestart` 内では `isTimerActive == false` となる。Stash を持つアクターの `preRestart` は先に `unstashAll()` を呼ぶので、退避していたメッセージはメールボックスの先頭に戻る（`deliverTimerAndFail` も同じ）。新インカーネーションは `owner + 1`, `timerGen = 0` で始まり、メールボックス残留分は `owner` 判定で破棄される |
| `stopActor` | `Timers.scala:46-49`, `TimerSpec.scala:302-307` | `aroundPostStop` が `cancelAll()` を呼び、`postStop` 内では `isTimerActive == false` となる |

### `TimerSpec.scala` 対象 13 ケースとの対応

| `TimerSpec.scala` 行・ケース | 対応する witness `run` |
|---|---|
| L201 `schedule non-repeated ticks` | `singleTimerFiresOnceAndStopsTest` |
| L212 `schedule repeated ticks` | `repeatingTimerFiresMultipleTimesTest` |
| L225 `replace timer` | `replaceTimerDiscardsEnqueuedOldGenTest` |
| L240 `cancel timer` | `cancelTimerDiscardsEnqueuedTimerTest` |
| L251 `cancel timers when restarted` | `restartCancelsActiveTimersTest` |
| L261 `discard timers from old incarnation after restart, alt 1` | `restartDiscardsOldIncarnationSameKeySameGenAlt1Test` |
| L281 `discard timers from old incarnation after restart, alt 2` | `restartDiscardsOldIncarnationAfterBumpAlt2Test` |
| L302 `cancel timers when stopped` | `stopCancelsActiveTimersTest` |
| L309 `handle AutoReceivedMessages automatically` | `autoReceivedPoisonPillStopsActorTest` |
| L350 `pass the unwrapped timer message to preRestart for non-stash actors` | `supervisionPassesUnwrappedTimerMsgToPreRestartTest` |
| L425 / L433 / L441 `Timers combined with stashing`（`Stash` / `UnboundedStash` / `UnrestrictedStash`） | `stashUnstashesUnwrappedTimerMessageTest` |

---

## 2. 不変条件（`invariant`）

`val invariant` は以下 12 個の安全性条件の連言である。`preRestart`・`postStop` が見た値と受け取ったペイロードは、件数と最新の記録で持つ（5 節）。1 手で増える記録は高々 1 件なので、最新の記録への条件をすべての状態で確かめれば、全記録への条件を確かめたことになる。

1. `noActiveTimersInPreRestart`：`preRestart` の各記録で `timerActive == false`（`Timers.scala:42`）。
2. `preRestartReceivesUnwrappedMessage`：`preRestart` の各記録で `unwrapped == true`（`Timers.scala:60`）。
3. `noActiveTimersInPostStop`：`postStop` の各記録で `timerActive == false`（`Timers.scala:47`）。
4. `stoppedActorHasNoTimers`：`not(w.alive)` ならば `w.timers` は空（`Timers.scala:47`）。
5. `noStaleDelivery`：`owner` 不一致・`gen` 不一致・キャンセル済みの `TimerEnv` が一度も受理されない（`TimerSchedulerImpl.scala:134-158`）。
6. `singleTimerRemovedOnDelivery`：単発タイマーは受理後に `timers` に残留しない（`TimerSchedulerImpl.scala:146-147`）。
7. `singleTaskEnqueuedAtMostOnce`：単発タイマーの包みは同じ登録から 1 回だけ投入できる（`TimerSchedulerImpl.scala:98-105`）。
8. `timerEnvelopePreservesTimeoutMarker`：投入する包みはペイロードの `NotInfluenceReceiveTimeout` 属性を引き継ぐ（`TimerSchedulerImpl.scala:92-96`）。
9. `stashedTimerNotWrapped`：stash に積まれる要素と、`unstashAll` がメールボックスに戻した要素は、アンラップ済みの `PlainEnv` である（`Timers.scala:60`）。
10. `stashEmptyUnlessStashing`：stash は Stash 中にだけ要素を持つ（`Stash.scala:88-102`）。`unstashAll` と再起動が空にする。
11. `deliverableWhileStashingHolds`：生きていてメールボックスが空でない状態では、`deliverableWhileStashing` が常に真である。5 節の、壊した版だけで絞る手が `Fixed` では何も絞らないことを示す。
12. `poisonPillNeverDeliveredToUserReceive`：`PoisonPill`（`AutoReceivedMessage`）はユーザの `receive` に渡らない（`Timers.scala:55-56`）。

---

## 3. わざと壊した版（負の対照・9 種）

表の各 `Mode` は Pekko の振る舞いを 1 か所だけ壊す。`quint test` で、対応する `run` の `.expect(...)` が対象の不変条件への違反を検出することを確かめる。

仕様が動く版は状態ではなく文字列の定数 `MODE`（`"Fixed"`）で持つ。壊した版が変える action（`fireTimer`・`deliverNext`・`deliverTimerAndFail`・`triggerRestart`・`stopActor`）は版を引数に取る `...In(mode)` の形を持ち、`run` の負の対照はその形でその版の各手を進める。版を状態に置くと、Apalache は `Fixed` から始まる検証でも壊した版の分岐をすべて式に残す。版を variant の定数にしても、Apalache は版どうしの比較を畳まない（10 手で 124 秒、spark2）。文字列の定数なら比較を畳む。版の名前を書き違えると何も壊れず、その版の負の対照が落ちる。

| 壊した版（`Mode`） | 壊した仕様 | 破れる不変条件 | 検証 `run` |
|---|---|---|---|
| `BugIgnoreOwner` | `interceptTimerMsg` で `owner ne this` 判定を外す | `noStaleDelivery` | `bugIgnoreOwnerViolatesInvariantTest` |
| `BugIgnoreGen` | `interceptTimerMsg` で `generation == t.generation` 判定を外す | `noStaleDelivery` | `bugIgnoreGenViolatesInvariantTest` |
| `BugKeepSingleActive` | 非繰り返しタイマー受理後に `timers -= key` しない | `singleTimerRemovedOnDelivery` | `bugKeepSingleActiveViolatesInvariantTest` |
| `BugSkipCancelOnRestart` | `aroundPreRestart` で `timers.cancelAll()` を省く | `noActiveTimersInPreRestart` | `bugSkipCancelOnRestartViolatesInvariantTest` |
| `BugSkipCancelOnStop` | `aroundPostStop` で `timers.cancelAll()` を省く | `noActiveTimersInPostStop`, `stoppedActorHasNoTimers` | `bugSkipCancelOnStopViolatesInvariantTest` |
| `BugPassWrappedOnFail` | 例外時に `currentMessage` をアンラップせず渡す | `preRestartReceivesUnwrappedMessage` | `bugPassWrappedOnFailViolatesInvariantTest` |
| `BugStashWrappedTimer` | `stash()` 前に `currentMessage` をアンラップしない | `stashedTimerNotWrapped` | `bugStashWrappedTimerViolatesInvariantTest` |
| `BugRefireSingleTask` | 投入済みの単発を同じ登録から再び投入する | `singleTaskEnqueuedAtMostOnce` | `bugRefireSingleTaskViolatesInvariantTest` |
| `BugLoseTimeoutMarker` | 非影響ペイロードを影響する包みに入れる | `timerEnvelopePreservesTimeoutMarker` | `bugLoseTimeoutMarkerViolatesInvariantTest` |

---

## 4. 各 action の到達性（少なくとも 1 回起きること）

`step` を構成する全 10 action は、正の witness `run` 群によってすべて少なくとも 1 回以上発火することが保証されている。

| action | 到達を確認する witness `run` |
|---|---|
| `startSingle` | `singleTimerFiresOnceAndStopsTest`, `autoReceivedPoisonPillStopsActorTest`, `supervisionPassesUnwrappedTimerMsgToPreRestartTest`, `stashUnstashesUnwrappedTimerMessageTest` |
| `startRepeating` | `repeatingTimerFiresMultipleTimesTest`, `replaceTimerDiscardsEnqueuedOldGenTest`, `cancelTimerDiscardsEnqueuedTimerTest`, `restartCancelsActiveTimersTest`, `restartDiscardsOldIncarnationSameKeySameGenAlt1Test`, `restartDiscardsOldIncarnationAfterBumpAlt2Test`, `stopCancelsActiveTimersTest` |
| `fireTimer` | `singleTimerFiresOnceAndStopsTest`、`singleTaskCannotFireAgainWhileQueuedTest`、`repeatingTaskCanFireAgainWhileQueuedTest` など |
| `cancelTimer` | `cancelTimerDiscardsEnqueuedTimerTest` |
| `deliverNext` | `singleTimerFiresOnceAndStopsTest` など。通常配送・取消破棄・旧世代破棄・旧 owner 破棄・PoisonPill 自動停止・Stash 退避・unstash 後の配送を検証する |
| `deliverTimerAndFail` | `supervisionPassesUnwrappedTimerMsgToPreRestartTest` |
| `triggerRestart` | `restartCancelsActiveTimersTest`, `restartDiscardsOldIncarnationSameKeySameGenAlt1Test`, `restartDiscardsOldIncarnationAfterBumpAlt2Test` |
| `stopActor` | `stopCancelsActiveTimersTest`、`singleTimerFiresOnceAndStopsTest` など |
| `enterStashing` | `stashUnstashesUnwrappedTimerMessageTest` |
| `stopStashingAndUnstashAll` | `stashUnstashesUnwrappedTimerMessageTest` |

---

## 5. 検査の大きさと見られないもの

### 検査の大きさ

- キー集合：`KEYS = Set("T", "A")`（2 キー）
- `step` が登録するペイロードは、単発なら `Tick(1)`、`Tick(2)`、`TickWithoutTimeout`、`Scheduled`、`PoisonPill`、反復なら `Tick(1)` と `Tick(2)`。
- メールボックス上限：`MAX_MAILBOX = 4`
- `quint typecheck`、`quint test --main=actor_timers`（正例 19 本と負の対照 9 本）、`quint run --main=actor_timers --invariant=invariant --max-samples=10000 --max-steps=20` を `heavy-queue` で実行する。
- `quint-verify/actor_timers_contract.json` の `max_steps = 6` は通常の CI（上限 60 秒）、`full_max_steps = 10` は Full（上限 120 秒）で使う。witness の run の手数は alt 1 が 8 手、alt 2 が 9 手で、10 手は両方の後続の Tick の配信と停止まで届く。

### 状態の持ち方（#1678）

Apalache の検査の重さを抑えるため、状態を次の形で持つ。どれも振る舞いは変えない。

- `timers` は `KEYS` を定義域に固定した写像で、各キーの `active` が登録の有無を表す。定義域が手ごとに変わる写像と、`keys().size()` を使わない。
- stash とメールボックスは `held`・`stashed`・`enqueued` で持つ。`held[0..stashed)` が stash、メールボックスは `held[stashed..)`（`unstashAll` が戻した要素）に `enqueued`（その後に積まれたタイマーの包み）が続く。タイマーの包みは末尾に積まれ、`held` には Stash した要素だけが入るので、メールボックスはこの形を保つ。`unstashAll` と再起動は stash の境目を 0 に戻すだけで、リストをつながない。List の `concat` は、Apalache が持つ長さの上限を手ごとに足し合わせ、手数に対して急に重くなる。
- `BugStashWrappedTimer` だけが stash にタイマーの包みを積む。その包みが戻された後、再び Stash 中に `held` の途中から取り除く手は、このモデルでは起こさない（`deliverableWhileStashing`）。この手を厳密に持つと、リストの途中の要素を fold で取り除くことになり、10 手で 76.6 秒かかった（今の形は 38.7 秒、同じ時刻の spark2）。`Fixed` ではこの手は現れない（`stashedTimerNotWrapped`・`deliverableWhileStashingHolds`）。変更前の仕様で、負の対照 9 件と、fixture の壊した版で流す 171 run のどの列にもこの手は無かった。
- 受け取ったペイロード（`deliveredCount`・`lastDelivered`）、`preRestart`（`preRestarts`・`lastPreRestart`）、`postStop`（`postStops`・`lastPostStop`）は件数と最新の記録で持つ。1 手で高々 1 件増えるので、手ごとの件数と最新の記録の並びが記録の列そのものになる。

### このモデルで見られないもの（抽象化による限界）

1. **実時間・遅延間隔の算術（`FixedDelay` と `FixedRate` のドリフト差・初期遅延・負／ゼロ期間拒否）**：発火タイミングは非決定的な `fireTimer` に抽象化している。初期遅延・遅れた実行の後のケイデンス・`cancelAll` は `actor_timers_cadence.qnt`（8 節）、ホイールタイマーの期限算術は既存の `executor_timer_deadline.qnt` / `repeating_message_scheduler.qnt` の担当範囲とする。
2. **受信タイムアウトの設定と時刻**：本モデルは有限の期限がすでに予約され、処理中に設定が変わらない状態で、タイマー由来の包みによる張り直しを数える。設定変更・期限到来・次の予約は `receive_timeout.qnt` が扱う。
3. **有界 Stash / 有界メールボックスの容量超過（`StashOverflowException`・DeadLetters）**：`bounded_stash.qnt`・`mailbox_dead_letter_routing.qnt` の担当範囲とし、本モデルでは `Stash` / `UnboundedStash` / `UnrestrictedStash` に共通する「アンラップ済み `currentMessage` の退避と `unstashAll` 後の再配信」に絞っている。
4. **スレッド間のメモリ可視性・ロック再入**：スケジューラスレッドからの `Cancellable.cancel()` とアクター実行スレッドの物理競合は、メールボックスへの先行投入（`fireTimer`→`cancel`/`replace`/`restart`→`deliverNext`）として逐次インターリーブに抽象化している。

---

## 6. Rust の再生（MBT）

- 試験：`crates/actor/bundle/tests/actor_timers_mbt_test.rs`。fixture は `scripts/quint_fixtures/actor_timers.py` から `scripts/quint_run_fixtures.py actor_timers` で書き出す（`crates/actor/bundle/tests/actor_timers_traces.json` と、壊した版ごとの `actor_timers_<Mode>_traces.json`）。
- 再生は本物の `ActorSystem` と、試験が動かす時計で行う。`fireTimer` と `deliverNext` 以外の action は、アクターがメッセージを処理する間に起きる。そこで命令を制御メッセージにし、制御を先に渡すメールボックスで、すでに積まれたタイマーのメッセージより先に処理させる。再起動は、もう1つの制御メッセージで、積まれたタイマーのメッセージより先に終わらせる。Stash を使う run は、Pekko の `Stash` と同じく deque のメールボックスを使う（この run の命令は、積まれたメッセージを追い越す必要がない）。
- 毎手のあとに、受け取ったペイロード、生きているか、有効なタイマーのキー、`preRestart` と `postStop` が見た値を比べる。受け取ったペイロードと `preRestart`・`postStop` の記録は、仕様と同じく件数と最新の記録で比べる。毎手比べるので、記録の列全体を比べたことになる。
- 9 種の負の対照では `MODE` を `<Mode>` に替えた .qnt の `run` を再生し、振る舞いが変わる手で実際の系と食い違うことを確かめる。
- 再起動で Stash が戻ることは、witness の run `restartUnstashesStashedTimerMessageTest`（Stash.scala:88-90）で見る。負の対照は、再起動で stash を捨てる写し（`RestartDropsStash`）で、再起動のあとの配信を除いた run を再生し、系が退けることを確かめる。
- Stash を使う run の deque のメールボックスでは、制御メッセージも、再起動がメールボックスの先頭に戻した stash を追い越せない。そこで、Stash 中に再起動する run では、アクターがタイマーのメッセージより先に、観測に入らない印のメッセージを stash する。再起動を終わらせる drive は、その印を渡す。
- 登録：`mbt-replays/actor-timers.json`・`mbt-replays/actor-timers-mutants.json`・`quint-verify/actor_timers_contract.json`。`ledger/mbt-targets/` は bug ごとの行なので、bug が出ていない #1540 では足さない。

## 7. 単発のキュー投入と受信タイムアウト

- `Timers.scala:338-347` と `TimerSchedulerImpl.scala:98-105,144-148` に従い、単発は世代ごとに 1 回だけ投入し、受理までは登録が残る。同じキーの再登録で新しい単発を予約でき、反復は受信前に再び投入できる。Rust の `TimerSchedulerImpl::start_timer` は `schedule_once_message` に予約し、`intercept_timer_msg` まで登録を保持する。
- Pekko の `TimerSchedulerImpl` は、ペイロードの `NotInfluenceReceiveTimeout` 属性を包みに引き継ぐ（`TimerSchedulerImpl.scala:92-96`）。`ActorCell.invoke` は通常配送でも取消破棄でも包みの型を見て、受信期限を張り直すか決める（`ActorCell.scala:568-584`、`ReceiveTimeout.scala:49-67,88-92`）。
- Rust の `receive_timeout_begin` と `receive_timeout_end` は、通常配送ではアンラップ後のペイロードの型を使い、取消済みの包みを捨てる際は包みの型を使う。再生では公開契約に従い、非影響の型を最初の配送前に登録する。通常配送の再生は受信期限の振る舞いを確かめる。取消破棄の再生は、包みが属性を保持することを期限の振る舞いから確かめる。
- 単発の負の対照 `BugRefireSingleTask` は、同じ登録の 2 回目の `fireTimer` で不変条件を破る。Rust 再生では、その行の後にメールボックスをドライブし、変異版の 2 件に対して 1 件だけ進むことを照合する。先行する `fireTimer` は時計を進めるだけで、まだ受信しない。
- `BugLoseTimeoutMarker` は、非影響ペイロードの `fireTimer` で包みを誤分類する。Rust の再生では通常配送と取消破棄の各 `deliverNext` の後に元の期限を通過させ、変異版なら延期される `ReceiveTimeout` が元の期限で届くことを確かめる。期限に影響するケースでは、新しい期限の 1 tick 前に通知がなく、期限に達すると通知が届くことを確かめる。

---

## 8. 時刻・初期遅延・`cancelAll`（`actor_timers_cadence.qnt`, #1115）

- モデル：`crates/actor/bundle/specs/interface/actor_timers_cadence_contract.qnt`（module `actor_timers_cadence`）。登録：`quint-verify/actor_timers_cadence_contract.json`、`mbt-replays/actor-timers-cadence.json`・`mbt-replays/actor-timers-cadence-mutants.json`。fixture は `scripts/quint_fixtures/actor_timers_cadence.py`。
- `actor_timers.qnt` に時刻を足すと、10 手の Apalache が 35 秒台から 85 秒を超えた。キー・世代・インカーネーション・再起動・Stash は `actor_timers.qnt` に任せ、時刻を持つ部分だけを別の仕様にした。
- 原典：`Timers.scala:162-180, 224-276, 377-380`、`dungeon/TimerSchedulerImpl.scala:70-109, 126-138`、`Scheduler.scala:81-91, 223-225`、`LightArrayRevolverScheduler.scala:143-157, 288-300`。固定遅延の次の実行はこの実行から `delay` 後、固定レートの次の実行はドリフトを引いて前の期限から間隔 1 つ後になる。LARS は遅れて置かれたタスクを実時計から数える（`checkQueue`）。
- 状態：`now`、キーごとの期限 `due`、`fixedRate`、約束の記録（`firstDue`・`fired`・`lastDue`・`lastRun`）、投入済みの包み（キーと世代）、受け取った件数と最新の値、破棄した件数。遅延・間隔は `DELAY = 2`、反復の初期遅延は `Set(1, 3)` か `DELAY`、遅れは `LAG = 1`。再生では 1 単位を 100 ms とする。
- action：`startRepeatingTimer`（run では `startFixedRate`・`startFixedRateWithInitial`・`startFixedDelayWithInitial`）、`fireTimer`、`fireTimerLate`、`cancelAll`、`deliverNext`。2 つのキーのタスクは期限の順を問わずどちらからでも動かせる。不変条件はタイマーごとに成り立つので、この過大近似で検査は弱まらない。
- 不変条件：`firstMessageWaitsForInitialDelay`（最初の期限は開始時刻に初期遅延を足した時刻）、`repeatingTimersKeepTheirCadence`（発火後の期限は、固定レートなら前の期限、固定遅延なら前の実行に間隔を足した時刻）、`cancelAllCancelsEveryTimer`。`Fixed` では遷移が約束どおりの期限を置くので、2 つの時刻の不変条件は作りから成り立つ。根拠は、負の対照・本物の系での再生・本番コードを壊した fail-first である。
- 負の対照 5 種と破れる不変条件：`BugCancelAllKeepsOne`（`cancelAllCancelsEveryTimer`）、`BugRateIgnoresInitial`・`BugDelayIgnoresInitial`（`firstMessageWaitsForInitialDelay`）、`BugRateDrifts`・`BugDelayKeepsRate`（`repeatingTimersKeepTheirCadence`）。
- 再生：`actor_timers_mbt_test.rs` の `actor_timers_cadence_replays_the_runs` と `actor_timers_cadence_rejects_each_mutant`。`fireTimer` は時計を `now` まで 1 tick ずつ進め、`fireTimerLate` は期限の 1 tick 前から `now` まで一度に跳ばす。どちらも期限の 1 tick 前に、空のはずのメールボックスが空であることを確かめる（`queuedBeforeDue`）。空のメールボックスへの `deliverNext` は `queued` で食い違う。負の対照は各 run の最初の食い違い（手の番号・action・フィールド・仕様の値・系の値）をすべて確かめる（#1119）。
- 有限時間検査の手元の値（Quint 0.35.0、Apalache 0.62.4）：6 手で 6.1 秒、10 手で 36.3 秒。各タイマーに発火回数を持たせ `firstDue + fires * DELAY` と比べる形は、2 キーで 10 手が 600 秒を超えた。

