# #727 CoordinatedShutdown のタスクの登録と phase の実行

[English](./issue-727-coordinated-shutdown-tasks.md) | 日本語

[#203](https://github.com/fraktor-io/fraktor-rs/issues/203) の子 [#727](https://github.com/fraktor-io/fraktor-rs/issues/727)。子 A（[#719](issue-719-coordinated-shutdown-phases.ja.md)）の設定と phase の順序の上に、タスクの登録・取消と phase の実行を移し、`CoordinatedShutdownSpec` のケース 4〜14 の 11 件を `crates/actor/bundle/tests/coordinated_shutdown_spec.rs` に足す。原典は Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）の `actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala`。以下、行番号だけを書いたものはこのファイルの行である。

## 公開の口

公開 API の形は運用担当に確かめた（2026-12-05）。どれも原典の公開 API の写しである。

| 原典 | 移植 |
| --- | --- |
| `CoordinatedShutdown(system)`（拡張、191-201） | `system.register_extension(&CoordinatedShutdownId)` が `Arc<CoordinatedShutdown>` を返す。setup の `CoordinatedShutdownSettings` を読み、無ければ既定値を使う |
| `addTask(phase, taskName)(task: () => Future[Done])`（605-614） | `add_task(phase, task_name, task)`。`task` は `FnOnce() -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>>` |
| `addCancellableTask(...)`（564-573） | `add_cancellable_task(...)` が `Arc<dyn Cancellable>` を返す |
| `require` の `IllegalArgumentException`（565-571、606-612） | `Err(CoordinatedShutdownError::UnknownTaskPhase)`、`Err(CoordinatedShutdownError::EmptyTaskName)` |
| `run(reason)`、`run(reason, fromPhase)`（697、715-777） | `run(reason)`、`run_from(reason, Option<&str>)`。どちらも複製できる完了型 `CoordinatedShutdownFuture` を返す |
| `shutdownReason()`（682） | `shutdown_reason() -> Option<Arc<dyn Reason>>` |
| `timeout(phase)`（795-800） | `timeout(phase) -> Result<Duration, CoordinatedShutdownError>` |
| `totalTimeout()`（805-807） | `total_timeout() -> Duration` |
| `UnknownReason`（121） | `UnknownReason` |

原典の試験は `private[pekko]` の構築子 `new CoordinatedShutdown(extSys, phases)` を使う。移植では新しい構築子を公開せず、試験は phase を setup に入れて拡張から作る。原典の `init`（`terminate-system` のタスクと JVM フック、214-297）は子 C の範囲で、この段の拡張はタスクを登録しない。子 C で `init` を足すとき、試験の設定には `actor-system-terminate` の phase が無い。原典は設定を `reference.conf` に重ねるので、この phase は常にある。子 C は、試験の phase を既定の phase に重ねるか、phase が無いときの扱いを決める必要がある。

## 登録表と取消

登録表（`TaskRegistry`）は phase の名前ごとにタスクの列を持つ。原典の `registeredPhases`（405、510-534）にあたる。登録のたびに新しいタスク（`ShutdownTask`）を作るので、同じ関数を同じ名前で 3 回登録すれば 3 回走る（ケース 6）。原典が `TaskDefinition` を case class にしない理由（410-413）と同じである。

タスクの状態は `Pending`（関数を持つ）、`Cancelled`、`Running` の 3 つで、原典の `TaskState`（416-420）と同じ遷移をする。

- `start` は `Pending` から `Running` へ移り、関数を返す。`Cancelled` なら何も返さず、そのタスクは終わったものと数える（原典の `Cancelled => Future.successful(Done)`、458-459）。
- `cancel` は `Pending` なら `Cancelled` へ移って `true` を返し、登録表から外す。`Cancelled` ならもう一度 `true` を返す（465-482 の `updateAndGet` の結果が `Cancelled` だから）。`Running` なら `false`。

`cancel` が取消済みにも `true` を返すのは、fraktor の `Cancellable` の文書（「すでに取り消されていたら `false`」）と食い違う。原典の実装も Pekko の `Cancellable` の文書と同じように食い違っており、ケース 8 は 200 回の `cancel` がすべて `true` を返すことを確かめる。原典の振る舞いに合わせ、trait の文書は変えずに、実装の文書に食い違いを書いた。

phase を始めた後に、その phase や過ぎた phase へ登録したタスクは走らない。phase を始めるときに登録表の列を写し取るからで、原典が `tasks.get(phaseName)` をその時点で読む（729）のと同じである（ケース 7）。

## phase の進行

`run_from` の最初の呼び出しだけが理由を確定し、`ordered_phases` を開始点から並べた残りの列を作る（716、771-774）。開始点が phase の名前でなければ、原典の `dropWhile` と同じく残りの列は空になり、すぐに成功する。2 回目以降の呼び出しは何も始めず、同じ完了型を返す（ケース 9、10）。

残りの列の先頭から phase を開く。

1. 設定が無い phase（依存として名前だけがある phase）に来たら、`UndefinedPhase` の失敗で run を終える。原典は `phases(phaseName)` の `NoSuchElementException` で止まる（722）。
2. `enabled = false` の phase は飛ばす。タスクが登録されていれば `Phase [b] disabled through configuration, skipping [1] tasks.` を Info で出す（723-727、ケース 13）。
3. タスクが一度も登録されていない phase は、すぐに終わったとみなす（728-731）。
4. それ以外は、期限を予約してから、写し取った列のタスクをすべて `start` して関数を呼ぶ。走らせたタスクが 1 つも無ければ（全部取り消し済み）、期限を取り消して、その phase はすぐ終わる。原典は `phaseDef.run` の後に `after` を呼ぶ（737-761）。予約を先にしたのは、panic を捕まえない host でタスクの関数が panic しても、phase が期限で終わるようにするためである。期限の起点の差は、関数を呼ぶ間の時間だけである。

phase は、走らせたタスクがすべて終わったときか、期限が来たときに終わる（`Future.firstCompletedOf`、762）。次の phase は、その時点で開く。phase には開いた順に番号（epoch）を振り、期限と完了の知らせに番号を付ける。終わった phase に遅れて届いた知らせは、次の phase の数に入らない。期限の知らせは、列に積んだ時点でその phase に印を付ける。タスクの poll の途中で期限が来て、そのあと最後のタスクが終わっても、先に来た期限で phase を終える（単体試験 `a_timeout_that_fires_while_a_task_is_polled_wins_over_its_end`）。

run が終わったら、登録表はタスクを手放し、その後に登録されたタスクも持たない。もう走らないタスクの関数が `CoordinatedShutdown` を `Arc` で持っていても、循環が残らない（単体試験 `a_task_added_after_the_run_ended_is_not_kept`）。

## 回復と期限

- `recover = true` の phase のタスクが失敗したら、`Task [a1] failed in phase [a]: boom` を Warning で出し、そのタスクを終わったものと数える（436-441、ケース 11）。同じ phase のほかのタスクは引き続き待つ。
- `recover = false` の phase のタスクが失敗したら、その失敗で run を終える（`Future.sequence` の失敗、494-496）。
- 期限が来たとき、`recover = true` なら `Coordinated shutdown phase [b] timed out after 100 milliseconds` を Warning で出して次の phase へ進む。`recover = false` なら、同じ文の `TimeoutException` で run を終え、後の phase は開かない（750-755、ケース 11、12）。期限の文は Scala の `FiniteDuration.toString` を写す。phase の期限はミリ秒で読む（子 A の設計）ので、`1 millisecond` と `<数> milliseconds` の 2 通りだけを書く。
- タスクの関数や future が panic したら、execution host がそれを捕まえる場合（std の host）は、原典の例外と同じくそのタスクの失敗にする。関数の panic は `Task [..] in phase [..] threw an exception before its future could be constructed: ..`（443-451）、future の panic は `Task [..] failed in phase [..]: ..` で、どちらも recover の決まりに従う（単体試験 `a_panic_in_a_task_is_the_failure_of_the_task`）。panic を捕まえない no_std の host では、panic は run を駆動していた呼び出しへ抜け、そのタスクは終わらず、phase は先に予約した期限で終わる。
- 期限の予約は、スケジューラが閉じるときにも走らせる（`FnSchedulerTask::run_on_close`）。原典のスケジューラは閉じるときに残りの予約を走らせ、`after` の期限がそこで来る。`actor-system-terminate` の phase でこれを早すぎる期限として扱う分岐（745-747）は子 C で足す。
- 期限の予約がスケジューラの停止（`ScheduleError::SchedulerShutDown`）で拒まれたら、期限なしでタスクを待つ。原典が `after` の `IllegalStateException` を捕まえて `result` を返す（758-760）のと同じである。ほかの予約エラーは run の失敗にする。
- 期限を過ぎて次へ進んだ phase のタスクは、そのまま走り続ける。原典のタスクの Future は phase と無関係に完了まで進むので、移植でも future を捨てずに、起こされたら poll を続ける。

`actor-system-terminate` の phase で系の終了が期限を早めに起こす場合（745-747）は、系との結線を扱う子 C の範囲である。

## 呼び出しとロックの境界

タスクの関数、future の poll、waker、スケジューラ、ログは、どれもロックを持たずに呼ぶ。関数や future の中から `add_task`、`cancel`、`run` を呼んでも、ロックに再入しない。

- run の入力は 3 種類である。phase を開く（`Open`）、タスクを poll する（`Poll`）、期限が来た（`Deadline`）。入力は列に積み、`driving` の印を立てた 1 つの呼び出しだけが順に取り出して処理する。ほかのスレッドや再入した呼び出しは、入力を積むだけで戻る。同期で完了した future や、poll の中で自分を起こした waker も、再帰せずに同じ列で処理される。
- 完了型 `CoordinatedShutdownFuture` は、最初の結果だけを持つ。待ち手の waker の複製はロックの前に作り、不要になった複製、敗れた結果、起こす waker はロックを外してから破棄・呼び出しする。
- 取消で外した関数と、終わった future は、ロックを外してから破棄する。関数の `Drop` が別のタスクを取り消しても止まらない（単体試験 `a_cancelled_function_is_dropped_after_the_locks_are_released`）。
- 駆動している呼び出しが、ログやスケジューラ、捕まえない host でのタスクの panic で巻き戻っても、`driving` の印を外す。残った入力は次の入力が駆動する（単体試験 `a_panic_while_driving_leaves_the_run_drivable`）。
- タスクの終了は、`started` から外すのと同じロックの中で数える。そのロックより後に積まれた期限は、終わったタスクに勝たない。
- run の結果は、登録表がタスクを手放す前に知らせる。手放した関数の `Drop` が panic しても、結果は届いている。
- run はタスクの waker と期限の予約が駆動し、どちらも `CoordinatedShutdown` を弱参照で持つ。拡張は系と同じだけ生きるので、run が終わる前に所有者をすべて捨てると、run は進まず完了しない。この契約は `run_from` の文書に書いた。
- 駆動している呼び出しが無いとき、`wake` はその場で run を駆動し、呼んだスレッドで future を poll する。future が poll で取る mutex を持ったまま `wake` を呼ぶと止まるので、future はロックを外してから起こす前提を型の文書に書いた。原典は Future の続きを `internalDispatcher` で走らせる（717）。通知元と別の実行文脈で poll する直しは、系の dispatcher に載せる子 C で行う（[#1229](https://github.com/fraktor-io/fraktor-rs/issues/1229)）。
- `alloc::task::Wake` と `Waker::from(Arc)` は、ポインターの atomic が無い target では使えない。そうした target の build は [#243](https://github.com/fraktor-io/fraktor-rs/issues/243) の範囲で、そこに書き足した。

ActorSystem の実行許可の再入（#688、#689）には触れない。この段のタスクと完了は、試験のスレッドとスケジューラの tick から入る。受信の中で phase が進む場合の再入は、系と結線する子 C で確かめる。

## 借用と弱参照

ケース 7、8、14 のタスクは、実行中に同じ `CoordinatedShutdown` へ登録や取消をする。2 つの案を比べた。

| 案 | ケース 14（関数の中で同期に登録） | ケース 7、8（返した future の中で登録・取消） | 所有 |
| --- | --- | --- | --- |
| 関数に `&CoordinatedShutdown` を渡す | 書ける | 書けない。`'static` の future に借用を持ち出せないので、別に所有できる口が要る | 循環は型の上で起きないが、原典に無い引数が増える |
| タスクが `Weak<CoordinatedShutdown>` を持つ | 書ける | 書ける。future が `Weak` を持ち、使うときに昇格する | 原典と同じ引数のない関数のまま。`Arc` で持つと、走るまで `CoordinatedShutdown` → 登録表 → 関数 → `CoordinatedShutdown` の循環になる |

弱参照の案を採った。関数の形が原典の `() => Future[Done]` のままで、公開の口を増やさない。`Arc` で持つ循環を避けることは型の文書に書いた。試験はすべて `Arc::downgrade` した `Weak` を渡す。

内部の参照も同じ向きにそろえた。`CoordinatedShutdown` が登録表と run の状態を強く持つ。タスクから登録表、waker と期限の予約から run の状態へは、弱参照で戻る。取消の口（`Arc<dyn Cancellable>`）は登録表を生かさないので、所有者を捨てたあとに取り消しても、関数を捨てて `true` を返すだけになる（単体試験 `dropping_the_shutdown_releases_its_pending_tasks_and_their_handles_hold_no_registry`）。

## no_std の完了型

kernel に汎用の Promise は足さない。タスクは `core::future::Future` を返し、run が自分の waker で poll する。run の完了は `CoordinatedShutdownFuture`（`TerminationFuture` と同じ slot の型、`core::future::Future` を実装）で、`is_completed` と `result` で読める。待ちの口（`await_result`）は、この段の試験に要らないので足していない。試験で使う手動の時計に結ぶ future は、試験の側だけに置いた。

## 試験の観測

試験は公開の口だけを使う。系は `SchedulerSettings::new(10 ms)` と手動の時計で作り、試験が時計を 1 tick ずつ進める。原典の `Thread.sleep` と `Future { ... }` の本体は、系のスケジューラに予約した仕事に写した。原典の test actor と probe は、試験の中の記録の列に写した。ログは、event stream に購読させた関数参照で Warning と Info の文を集めて数える。

| ケース | 原典の行 | 試験名 | 確かめること |
| --- | --- | --- | --- |
| 4 | 142 | `coordinated_shutdown_must_run_ordered_phases` | 50 ms では b2 を待って未完了。b2 の完了後に `A, B, B, C` で成功する |
| 5 | 171 | `coordinated_shutdown_must_cancel_shutdown_tasks` | 取り消した copy2 だけが走らない |
| 6 | 206 | `coordinated_shutdown_must_re_register_the_same_task_if_requested` | 同じ関数の 3 登録のうち、取り消していない 2 つが走る |
| 7 | 239 | `coordinated_shutdown_must_honor_registration_and_cancellation_in_later_phases` | 下の時系列 |
| 8 | 309 | `coordinated_shutdown_must_cancel_tasks_across_threads` | 25 スレッドからの 200 回の取消がすべて `true`。残る A 10 件と、それが足した B 10 件が走る |
| 9 | 366 | `coordinated_shutdown_must_run_from_a_given_phase` | b から `B, C`。理由は `CustomReason` |
| 10 | 386 | `coordinated_shutdown_must_only_run_once` | 2 回目の run は A を走らせず、最初の理由を保つ |
| 11 | 403 | `coordinated_shutdown_must_continue_after_timeout_or_failure` | a1 の失敗を警告し、a2 を待ってから b。b の期限を警告して c。警告は各 1 回 |
| 12 | 443 | `coordinated_shutdown_must_abort_if_recover_is_off` | b の期限で `TimeoutException`。c は走らない |
| 13 | 465 | `coordinated_shutdown_must_skip_tasks_in_disabled_phase` | b を飛ばして C。Info は 1 回 |
| 14 | 486 | `coordinated_shutdown_must_be_possible_to_add_tasks_in_later_phase_from_task_in_earlier_phase` | a1 の関数が b へ登録し、`A, B` |

### ケース 7 の時系列

原典の `Future { ... }` の本体は、関数が future を返したあとに別のスレッドで走る。移植では、phase a のタスクの本体を 1 tick 後、phase b のタスクの本体を 5 tick 後に走らせる。

| 時点 | 起きること | 確かめること |
| --- | --- | --- |
| run の直後 | phase a の 3 つの関数が戻り、本体はまだ走らない | 記録は空。taskB は取り消されていない。run は未完了 |
| 1 tick 後 | taskA の本体が taskB を取り消す。2 つ目の本体が b へ `dependentTaskB` を、3 つ目が a へ `dependentTaskA` を登録する。phase a が終わり、phase b が開く | 記録は `A cancels B` だけ。taskB は取り消し済み。run は未完了 |
| さらに 5 tick 後 | b の `dependentTaskB` が `A adds B` を記録する。残る taskB の本体が、過ぎた a へ登録する | run は成功し、記録は `A adds B` と `A cancels B` の 2 つ |
| その後 10 tick | 何も起きない | 記録は 2 つのまま。a へ足した 2 つのタスクは走らない |

## Quint と Rust の照合

[`coordinated_shutdown_tasks.qnt`](../../crates/actor/bundle/specs/interface/coordinated_shutdown_tasks_contract.qnt) は原典の `register`、`cancel`、`run` だけから書いた。3 つの phase（b の `enabled` と `recover` を初期で選ぶ）、6 つの登録、期限 2 tick を持つ。action は `register`、`cancel`、`start`、`complete`、`tick` で、名前付きの 10 本の run がすべての action を通る。時刻は 6 で止めるが、開いている phase は期限まで進められる。不変条件は、理由が変わらない、結果が変わらない、タスクは自分の phase が開くときにだけ走り始める、取消と実行は戻らない、phase は順に開く、phase は全タスクの終了か期限か回復しない失敗でだけ終わる、の 6 つである。最後のものは、回復しない phase が不成功で終わったら、失敗なら `TaskFailed`、期限なら `TimedOut` で run を終え、後の phase を開かないことも求める。

壊した版を 5 つ作り、どれも不変条件の違反になることを `quint run` で確かめた。取り消したタスクも走る、走っている phase へ足したタスクが加わる、回復しない phase が期限で先へ進む、最初のタスクの終了で次の phase が開く、2 回目の run が始め直す、の 5 つである。

Rust の再生（`coordinated_shutdown_mbt_test.rs`）は、手動のスケジューラで作った `CoordinatedShutdown` に同じ action を与え、タスクの状態、理由、開いている phase、run の結果、最後の取消の戻り値、時刻を比べる。タスクの結果は、future が `Poll::Ready` で返したものを記録するので、期限を過ぎたタスクの future を poll し続けることも比べる。名前付きの run は `scripts/quint_run_fixtures.py` が書いた fixture から quint なしで再生し、壊した版の run は、壊した版が変える最後の step（位置で比べる）で Rust と食い違うことを確かめる。ランダムなトレースの照合は quint の job で流す。

## 原典と違うところ

- `total_timeout` の合計は飽和加算にした。原典の `FiniteDuration` の加算は上限を超えると例外を投げる。

- Debug のログ（`Performing phase [..] with [..] tasks` など）は出さない。原典も Debug が有効なときだけ出す。
- ログの発生源の名前は `CoordinatedShutdown` にした。原典は `Logging(system, classOf[CoordinatedShutdown])` の名前を使う。
- `total_timeout` は、依存として名前だけがある phase の期限を数えない。原典はそこで `IllegalArgumentException` を投げる。
- panic を捕まえない no_std の host では、panic したタスクは失敗にならず、phase は期限で終わる。std の host では原典の例外と同じく失敗になる。
