# #948（#931 S8）：ask の期限を実時間で撃つ（案 C と C' の設計と試作）

状態：S8 は案 C' で進める（運用判断。オーナーと設計レビューの答えが使用上限で届かず、公開の契約を変えない案で #931 を止めないため）。公開の trait、port、adaptor-std は変えない。案 C は、S10 で ask の protocol が kernel の crate に入るときに要る（下の「S10 で要る口」）。オーナーかレビュー担当から C を採るという答えが来たら、改めて判断する。

## 何を直すか

- C8：`adaptor/ask_future.rs` の `schedule_watch_timeout` が持つ、プロセスに1つの `static SCHEDULER`（kernel の `LightArrayRevolverScheduler` と、それを回す `RevolverSchedulerDriver` のスレッド）。
- C9：同じファイルの `watch_timeout_delivery` が持つ、`static DELIVERY` と常駐スレッド2本（`fraktor-ask-death-watch`）。

どちらも、ask の一時的な返事先を watch した actor（watcher）に、ask の期限の時刻で終了の通知を配るためにある。

## 系の scheduler に移せない理由（案 A を採らない理由）

- 系の scheduler は、入れた時計が無ければ boundary の時計で進む（`light_array_revolver_scheduler.rs:79-84`、`executor_value.rs:1402`）。手で進める時計の boundary では、ask の期限（実時間）と食い違う。
- 系の scheduler は、系を回すときにだけ撃つ。今は、誰も系を回していなくても、実時間の期限で通知を配る。
- 対照2（下の表）で測った：`ClocklessBoundary` の系の scheduler に積むと、積むことはできるが、回さないと撃たれず、回すと boundary の時計を読んで panic し、撃たれない。
- 試験 `adaptor/ask_future_test.rs:148`（`a_blocked_ask_watcher_does_not_delay_another_ask_deadline`）が、この振る舞いを固定している。
- Pekko v2.0.0（`9fbd2283b`）の `pattern/AskSupport.scala:714-742` は、期限を系の scheduler に積むが（`:725`、`:728`）、Pekko の scheduler は自分のスレッドで実時間で進む。期限で promise を失敗で終え（`:729-737`）、`stop()`（`:742`）が watcher に `DeathWatchNotification`（`:663`）を送る。利用者から見ると、期限の時刻に通知が送られる。今の port の形が、これに合っている。

## 比べる案

| 案 | 中身 | 公開の API | static とスレッド | 振る舞い |
|:--|:--|:--|:--|:--|
| A | 系の scheduler に積み、系の駆動の中で配る | 変えない | 消える | 変わる。駆動が無いと通知が出ず、boundary の時計に従う（対照2） |
| C' | バンドルの std の adaptor の中の非公開の時計（`adaptor/ask_timer.rs`）で撃つ | 変えない | バンドルの std の adaptor に残る（時計のスレッド1本、配達のスレッド2本、static 2つ） | 変わらない（受け入れの試験が、今の実装と同じく通る） |
| C | `ExecutionHost` に実時間の期限の口を足し、std の host（adaptor-std）が実装する | 足す（既定つきのメソッド2つ） | adaptor-std に移る（数は C' と同じ） | 変わらない |

#948 の当初の目標（static とスレッドを全部消す）は、Pekko と同じ振る舞いと両立しない。期限の時刻に、誰も回していない系の watcher へ通知を出すには、実時間で進む文脈が要るからである（Pekko では scheduler のスレッド）。C' と C は、その文脈を kernel の外の std の側に置く。C' はバンドルの中、C は adaptor-std の中である。どちらも、ask が kernel の scheduler と `RevolverSchedulerDriver` に依存することはやめる。

## 案 C'：今の呼び出し元から、公開の trait を増やさずに成り立つ経路

- 別の crate の呼び出し元（fraktor-testkit、利用者のコード）は、今と同じ公開の口を呼ぶ：`ActorRef::ask`、`ask_with_timeout`、`ask_with_status`、`ActorSelection::ask`、`ask_with_timeout`、`resolve_one`（どれもバンドルの std の adaptor に定義がある）。
- その先は、バンドルの中の非公開の関数だけである：`start_ask_with` → `schedule_watch_timeout` → `adaptor/ask_timer.rs` の `schedule`（期限の job）と `deliver`（通知の配達）。
- 公開の trait、port、adaptor-std は変えない。ask は std のときだけ組まれる（`adaptor` のモジュールが std のときだけある）ので、no_std には影響しない。
- 残すもの：時計のスレッド `fraktor-ask-timer` 1本と、配達のスレッド `fraktor-ask-death-watch` 2本、static 2つ（`TIMER`、`DELIVERY`）。消すもの：kernel の `LightArrayRevolverScheduler` を持つ static と、それを回す `RevolverSchedulerDriver` のスレッド。

## 案 C：port の口の形

```rust
/// `delay` の後に、host の待ちの時計で、host の文脈で `job` を1回走らせ、
/// まだ走っていない job を止める関数を返す。job は利用者のコードを長く待たない。
fn schedule_after(&self, delay: Duration, job: Box<dyn FnOnce() + Send>) -> Option<Box<dyn FnOnce() + Send>>;

/// 呼び手とも時計の文脈とも違う host の文脈で、`job` をすぐ走らせる。job は
/// 利用者のコードを呼んでよい。そういう文脈が無い host は、job を返す。
fn run_detached(&self, job: Box<dyn FnOnce() + Send>) -> Result<(), Box<dyn FnOnce() + Send>>;
```

- 止める口は、新しい型を足さずに `Box<dyn FnOnce() + Send>` にする。port の `host` のまとまりは型が1つなので、型を足すと S6c の形で `fraktor_actor_port::ExecutionHost` のパスが変わるためである。
- 既定の実装の有無（決めること）：
  - 既定つき（推奨）：`schedule_after` の既定は job を捨てて `None`、`run_detached` の既定は `Err(job)`。既存の host の実装（`tools/execution-host-link-check` の fixture、利用者の自前の host）は、そのまま組める。
  - 既定なし：すべての host が、対応するかを明示する。既存の実装は、2つのメソッドを書くまで組めない。
- 期限に対応しない host のときの、呼び出し側の結果（どちらの場合も同じ）：
  - 期限つきの ask の watch の期限を積むとき、`schedule_after` が `None` なら、その場で panic する（「この host は期限の時計を持たない」という文で）。黙って通知を捨てることも、boundary の時計で代わりに撃つこともしない。
  - `run_detached` が `Err(job)` なら、呼び手がその場で job を走らせる（通知は消えない。遅れるだけ）。
  - 今の構成では、この panic には届かない。ask は std のときだけ組まれ、std の host は両方に対応するからである。no_std の noop の host は対応しないが、そこでは ask が組まれない。届くのは、自前の std の host を持つ利用者だけで、その扱いは #953 の範囲である。

## 受け入れの条件と、対照の結果

`ask_future_test.rs` の試験（下の5本と、既存の `a_blocked_ask_watcher_does_not_delay_another_ask_deadline` など）。どの SHA でも `cargo test -j 4 -p fraktor-actor --lib adaptor::ask` で流した。

| 条件 | 試験 |
|:--|:--|
| 駆動が無いとき | `a_watcher_gets_its_notice_at_the_deadline_without_a_drive`（期限より前には出ず、1回だけ出る） |
| ClocklessBoundary の系 | `a_clockless_system_gets_the_notice_in_real_time_without_reading_its_clock` |
| watcher が止まったとき | `a_blocked_ask_watcher_does_not_delay_another_ask_deadline`（既存） |
| 返信と期限の競合 | `a_reply_racing_the_deadline_gives_the_watcher_one_notice`（5回） |
| 通知が1回だけ届く | 上の4本の中で、件数が1件であることを確かめる |
| 取り消しと長い期限 | `a_reply_before_a_long_deadline_gives_one_notice_and_cancels_the_deadline`、`a_deadline_beyond_the_clock_s_range_gives_no_notice_until_the_reply` |
| no_std での組み立て | `cargo check -j 4 -p fraktor-actor --no-default-features` |

| 版 | 中身 | 結果 |
|:--|:--|:--|
| 1b32183e0 | 今の実装（static の kernel の scheduler と常駐スレッド）に試験だけ足した基準 | 16 passed |
| 7c64bc924、9f8dd9c72 | 案 C' の試作 | 16 passed。結合試験（`actor_selection_ask_spec`、`actor_status_ask_spec`、`cross_system_death_watch_test`、`identify_auto_receive_test`、`actor_system_spec`）59 passed。check（既定、`--no-default-features`）、clippy、fmt が通った |
| b5c98530c（使い捨て） | 対照1：期限の job を捨てる時計（通知が消える） | 3 failed（駆動が無いとき、ClocklessBoundary、止まった watcher）。試験が、通知が消えることを捕まえる |
| 274f038fd（使い捨て） | 対照2：案 A。ClocklessBoundary の系の scheduler に積む | 積めた。回さずに 100ms 待っても撃たれない。回すと boundary の時計を読んで panic し（`ClocklessBoundary::monotonic_time`）、撃たれない。案 A は、駆動が無いときと ClocklessBoundary の2つの条件に反する |

- 案 C は、C' と同じ時計と配達を adaptor-std に置き、port の口で呼ぶ形なので、受け入れの試験は同じものを使う。port の口を足す変更は、公開の trait の変更の保留が解けるまで試作しない。

## S10 で要る口

- S10 で kernel が別の crate になると、`ActorRef::ask` などの固有メソッドと、ask の protocol は kernel の crate に移る必要がある（別の crate の型に固有メソッドは足せないため）。
- そのとき、watch の期限を実時間で撃つ時計は、kernel の crate から呼べなければならない。C' の時計はバンドルの中にあるので、依存の向きから kernel の crate は呼べない。
- したがって S10 では、案 C（`ExecutionHost` の実時間の期限の口と、adaptor-std の実装）が要る。C' の時計と配達のスレッドは、そのとき adaptor-std に移り、port の口の実装になる。

