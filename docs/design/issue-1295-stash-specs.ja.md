# StashSpec と StashBufferTest の移植の記録（#1295）

[English](./issue-1295-stash-specs.md) | 日本語

状態：#1295 の PR の記録。計画は `docs/design/actor-typed-plan.md`（以下「計画」）、`StashBuffer` の設計は `docs/design/issue-1200-actor-typed-t0a.md`、同じ扱いの前例は #1273 の PR #1327（`ActorContextSpec` の残すケースの扱い。その記録 `docs/design/issue-1273-behavior-actor-context-specs.md` は #1327 で入る）。

固定の版：Pekko v2.0.0 `9fbd2283b1cf`。

## 結論

（追記、#1295 の完了）残る8件（表の T4・T5 と T3・T4・T5 の行）を `stash_spec.rs` に移し、19件すべてが通る。台帳の `StashSpec` は green にした。移す途中で見つけた原典との差は次の2つで、同じ変更で直した。

- 監督のログの文面：原典は `Supervisor <クラス名> saw failure[ [回数]]: <getMessage>`（`Supervision.scala:103-107`、回数は backoff だけ、`:359-360`）。fraktor は `Supervisor saw failure, restarting: …` のように独自の文面だった。`FailureMatcher::log_failure` を原典の形にし、3つの supervisor がクラス名（`StopSupervisor`・`ResumeSupervisor`・`RestartSupervisor`）を渡す。`failure during PreRestart` は原典どおり監督の文面を付けずに出す。
- panic の payload の文面：監督が捕まえた panic の `ActorError` は文面が `<panic>` だった。系の `FailureDescriptions` で読む `WeakActorSystem::describe_failure` を kernel に足し、`ActorLogger::describe_failure`（`KernelActorLogger` が系に問い合わせる）を通して、監督のログの文面と cause の型名を原典の `getMessage` とクラスに揃えた。

slow stopping child の2件は、原典が子を `CountDownLatch` で `PostStop` に止め、試験のスレッドが外す。テストキットは系を試験のスレッドで回すので、latch では外す側も止まる。`timer_spec.rs` と同じく、子が `PostStop` で一定時間（200ms）止まる形で写した。試験が確かめるのは、原典と同じく `get-current` に再起動後の振る舞いが `current-00` と答え、stash が空であることまでで、系をひとつのスレッドで回すので、`get-current` が監督の stash を通ったかどうかは確かめていない（監督の stash の順は `typed_supervision.qnt` の `receiveWhileRestarting` と `childTerminated` が受け持つ）。

stop 監督で失敗したとき、親の user guardian が `TypedActorFailedError` をもう一度ログに出す差は、`internal/adapter/` を変える必要があるので #2278 に分けた。

`StashBufferTest` は、2026-12-06 のオーナーの決定（`StashBufferSpec` に畳む）のままで、台帳の承認済みの `excluded` 2件と畳み先の2件（`stash_buffer_spec.rs` の `a_stash_buffer_must_process_elements_in_the_right_order`・`a_stash_buffer_must_answer_exists_and_contains_correctly`）を確かめた。変更はない。

形式検証は `crates/actor-typed/kernel/specs/interface/stash_unstash_failure_contract.qnt` を広げた。resume（`resumeFailure`・`crashResume`・`failErrorResume`）と stash に残る数（`stashed`）を足し、不変条件 `resumeAsPekko`・`stashKeepsTheRest`・`restartEmptiesStash` を加えた。MBT（`stash_unstash_failure_mbt_test.rs`）は、restart と resume を `Behaviors::supervise` で、stash を初めの振る舞いの `Behaviors::with_stash` で作るようにし、負の対照を3つ（resume が保った振る舞いを無視する・resume が stash を捨てる・restart が古い stash を残す）足した。

（追記、#1394）T1 の束（#1394）で typed の系・`ActorTestKit`・`TestProbe` を足し、下の表で T1 だけを待つ8件を `crates/actor-typed-testkit/bundle/tests/stash_spec.rs` に移した。残る11件の待ち先は、T4 が #1397、T5 が #1395、T7 が #1396 である。以下はこの PR の時点の記録である。

`scaladsl/StashSpec`（19件）は、この PR では1件も移さない。どのケースも系に actor を spawn し、`TestProbe` で確かめる。typed にはまだ系も `TestProbe` も `Behaviors.supervise` も無い。`BehaviorTestKit` に書き換えると、試す対象が本物の actor cell ではなく stub の context になる。そのため #1273 の `ActorContextSpec` と同じく書き換えず、待つ束と理由を台帳に残す（運用判断、2026-12-06）。

`javadsl/StashBufferTest`（2件）は、オーナーの決定（2026-12-06）で Scala の `StashBufferSpec` に畳んだ。台帳は2件を承認済みの `cases.excluded`（区分：設計で畳む）に記録し、畳み先が green なのでノードを green にした。

## StashSpec のケースと待つ束

原典は `AbstractStashSpec` の2件を、`ImmutableStashSpec`（関数で作る behavior）と `MutableStashSpec`（`AbstractBehavior` で作る behavior）の2つで回す。台帳の概数 19 は、この2件を1回ずつ数えた数である。移すときは `BehaviorSpec` と同じく、ケースごとの試験で2つの変種を回す。fraktor には `AbstractBehavior` が無いので、Mutable の変種は `ExtensibleBehavior` を実装した型で書く。

| ケース（`StashSpec.scala` の行） | 系の外に要るもの | 待つ束 |
|:--|:--|:--|
| support unstash all（221） | | T1 |
| support unstash a few at a time（242） | 自分宛ての `Unstash` と外からの `Msg` が mailbox で混ざる順 | T1 |
| work with initial Behaviors.same（331） | | T1 |
| work with intermediate Behaviors.same（349） | | T1 |
| work with supervised initial Behaviors.same（371） | `supervise(..).onFailure(stop)` | T4 |
| work with supervised intermediate Behaviors.same（394） | `supervise(..).onFailure(stop)` | T4 |
| work with Behaviors.same when switching Behavior while unstashing one（419） | | T1 |
| signal PostStop to the latest unstashed behavior on failure（477） | 監督の無い失敗で止まること、`LoggingTestKit` | T1、T5 |
| signal PostStop to the latest unstashed behavior on failure with stop supervision（483） | `supervise(..).onFailure(stop)`、`LoggingTestKit` | T4、T5 |
| signal PreRestart to the latest unstashed behavior on failure with restart supervision（517） | `restart`、`LoggingTestKit` | T4、T5 |
| signal PreRestart ... with restart supervision and slow stopping child（527） | `restart`、子の停止を待つ間の監督の中の stash、`LoggingTestKit` | T4、T5 |
| signal PreRestart ... with backoff supervision（539） | `restartWithBackoff`、`LoggingTestKit` | T3、T4、T5 |
| signal PreRestart ... with backoff supervision and slow stopping child（553） | `restartWithBackoff`、子の停止を待つこと、`LoggingTestKit` | T3、T4、T5 |
| handle resume correctly on failure unstashing（565） | `resume`、`LoggingTestKit` | T4、T5 |
| be possible in combination with setup（612） | | T1 |
| deal with unhandled the same way as normal unhandled（636） | 系の event stream の `UnhandledMessage`（`createUnhandledMessageProbe`） | T1、T7 |
| deal with initial stop（673） | `expectTerminated` | T1 |
| deal with stop（688） | 系の dead letters（`createDeadLetterProbe`）、`expectTerminated` | T1、T7 |
| work with initial same（712） | | T1 |

内訳：T1 が8件、T1・T5 が1件、T1・T7 が2件、T4 が2件、T4・T5 が4件、T3・T4・T5 が2件。backoff は再起動を `scheduleOnce` で予約するので T3 を待つ（計画 §4.1）。unhandled と dead letters を event stream で受ける probe は、計画 §2 の 13（event stream）と 14（dead letters）を使うので T7 を待つ。

**移すときの注意。** fraktor の `Behaviors::with_stash` の factory は context を受け取らず、`unstash` と `unstash_all` は context を引数に取る（`issue-1200-actor-typed-t0a.md` の「context を引数に取る」）。原典が `withStash` の factory の中で直に `unstashAll`（331・349・371・394）か `unstash`（419）を呼ぶケースは、`Behaviors::setup` を重ねて context を得る形で写す。振る舞いの差ではなく、写し方の差である。

## StashBufferTest

| ケース | 同じ振る舞いを確かめる StashBufferSpec のケース |
|:--|:--|
| testProcessElementsInTheRightOrder | process elements in the right order（`stash_buffer_spec.rs`） |
| testAnyMatchAndContains | answer 'exists' and 'contains' correctly（Java の `anyMatch` は fraktor の `exists`） |

fraktor は Scala と Java の DSL を1つにまとめた（`issue-1200-actor-typed-t0a.md`）。どちらのケースも、同じ `StashBuffer` の同じ操作を確かめる。計画 §5.2 の判断 2 として、オーナーが畳むと決めた（2026-12-06）。

## 確かめたこと

- 原典の `StashSpec.scala` と `StashBufferTest.java`（v2.0.0）を読み、ケースの数と使うテストキットの機能を数えた。
- typed の crate に系・`TestProbe`・`supervise`・`LoggingTestKit` が無いことを、`crates/actor-typed/kernel/src` と `crates/actor-typed-testkit/bundle/src` で確かめた。
- 受け入れ条件の `spec_port_gaps.py` は #1290 で入るので、この PR では流していない。
