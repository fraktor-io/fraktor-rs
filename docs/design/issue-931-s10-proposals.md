# #931 S10 の前に決める3つの固定案（オーナー承認 向け）

状態：A2 は承認済み（オーナー承認、公開の仕様）。案 a（版 0.1.0 の記号）、`define_execution_host!(Host, deadlines)` の1つの提供元、`blocking-api` での期限の時計の必須を採り、S10-3 のブランチ `j5ik2o/issue-950-s10-3-split` に入れた（`docs/design/issue-950-kernel-split-plan.md`）。以下は承認までの経緯の記録である。

元の状態：案。S10（kernel を別の crate にする段）の前に、オーナーに上げる。S8（#948）は案 C'、S9（#949）は ask の protocol の中身を kernel の crate 内部の口へ移す形で進めている。

## 前提：S10 で必ず起きること

- 別の crate の型に固有メソッドは足せない。`ActorRef::ask`、`ask_with_timeout`、`ask_with_status`、`ActorSelection::ask`、`ask_with_timeout`、`resolve_one` の6つは、kernel の crate に移る必要がある。
- その戻り値と誤りの型9つ（`AskFuture`、`AskError`、`StatusAskFuture`、`StatusAskError`、`ResolveOneFuture`、`ActorNotFound`、`StatusReply`、`StatusReplyAck`、`ErrorMessage`）の定義も、kernel の crate に移る。
- ask の protocol（S9 で kernel の `pattern` に移した中身）は、watcher の期限を実時間で撃つ時計を、kernel の crate から呼べなければならない。S8 の C' の時計（バンドルの `adaptor/ask_timer.rs`）は、依存の向きから kernel の crate は呼べない。

## 1. 実時間の期限の口（`ExecutionHost` のメソッドの形）

`fraktor-actor-port` の `ExecutionHost` に、次の2つを足す。

```rust
/// `delay` の後に、host の待ちの時計で、host の文脈で `job` を1回走らせ、
/// まだ走っていない job を止める関数を返す。job は期限の判定だけをし、
/// 利用者のコードを長く待たない。
fn schedule_after(&self, delay: Duration, job: Box<dyn FnOnce() + Send>) -> Option<Box<dyn FnOnce() + Send>>;

/// 呼び手とも時計の文脈とも違う host の文脈で、`job` をすぐ走らせる。job は
/// 利用者のコードを呼んでよい。そういう文脈が無い host は、job を返す。
fn run_detached(&self, job: Box<dyn FnOnce() + Send>) -> Result<(), Box<dyn FnOnce() + Send>>;
```

- 形は、S9 で kernel の ask の protocol が受け取る `AskTimer`（2つの関数）と同じにしてある。S10 では、`AskTimer` を host の2つのメソッドから組むだけに差し替える。
- 止める口に新しい型を足さず、`Box<dyn FnOnce() + Send>` にする。port の `host` のまとまりは型が1つなので、型を足すと S6c の形で `fraktor_actor_port::ExecutionHost` のパスが変わるためである。
- 取り消しと実行は排他にする（S8 の Cursor Bugbot の指摘で直した、待ち・取り消し・実行の3つの状態）。止める関数が job を止めたら、job は走らない。
- std の実装は、S8 の `adaptor/ask_timer.rs`（時計のスレッド1本、配達のスレッド2本）を adaptor-std に移して、`StdExecutionHost` の2つのメソッドにする。

## 2. 既存の host のときの既定の値と、期限に対応しないときの結果

推奨：既定つき。

| メソッド | 既定 | 既定のときの呼び出し側の結果 |
|:--|:--|:--|
| `schedule_after` | job を捨てて `None` | 期限つきの ask の一時的な返事先を watch した時点で、kernel が panic する（「この host は実時間の期限を持たない」という文）。黙って通知を捨てない。boundary の時計で代わりに撃たない |
| `run_detached` | `Err(job)` | 呼び手がその場で job を走らせる。通知は遅れるだけで消えない |

- 既存の host：std の `StdExecutionHost` は両方を実装する。no_std の noop の host は既定のまま（ask は std のときだけ組まれるので、既定には届かない）。`tools/execution-host-link-check` の fixture は既定のまま組める。
- 届くのは、std で自前の host を定める利用者だけである。その扱いは #953 の範囲である。
- 既定なしにする案：すべての host が対応するかを明示する。既存の実装は2つのメソッドを書くまで組めなくなる（fixture と、利用者の自前の host）。互換を保つ #931 の条件から、既定つきを推す。

## 3. ask の9つの型の旧いパスを保つ方法

| 案 | 中身 | 旧いパス | 型の同一性 | 呼び方 | 判定 |
|:--|:--|:--|:--|:--|:--|
| a（推奨） | 定義を kernel の crate に置き、バンドルの `src/adaptor.rs` が9つを再公開する | 保つ | 保つ | 変わらない | module-wiring の例外が9件要る（オーナーの承認） |
| b | 型をバンドルに残す | 保つ | 保つ | — | 固有メソッドが kernel の crate に移るので、戻り値の型をバンドルに置けない。成り立たない |
| c | バンドルに拡張 trait（`AskExt` など）を置く | 保つ | 保つ | 変わる | 利用者が trait を import しないと `actor_ref.ask(…)` を呼べない。互換が崩れる |
| d | バンドルに newtype を置く | 保つ | 崩れる | 変わらない | 固有メソッドの戻り値は kernel の型なので、`fraktor_actor::adaptor::AskFuture` と別の型になる |
| e | 旧いパスを廃止し、移行の文書を書く | 失う | — | — | #931 の完了の条件（既存の公開のパスを保つ）に反する |

- オーナーの方針「再エクスポートは利用者向けの機能であって、ライブラリ開発者自身が使う機能ではない」との関係：案 a の9件は、利用者の旧いパスを保つためだけのものである。ライブラリの中（kernel、バンドルの中の試験）は、定義の元のパス（kernel の crate の `pattern` など）を使い、再公開のパスは使わない（S7 の `TerminationWaitError` と同じ扱い）。再公開の定義をいつ決めるかはオーナーの判断で、S10 の前に、この9件を1つずつ承認するか、まとめて扱うかを決めてもらう。
- 案 a の9件は、S7 の1件と同じく、ファイルとパスの全体の完全一致で通し、拒否の対照を付ける。例外を外すことは #1045 で追う。
- 決まらないまま S10 に入る場合は、S10 のうち、この6つのメソッドと9つの型の移動だけを後回しにし、ほかの移動（kernel の crate の分割の残り）を先に進める。

## 補足（オーナー確認）

### 4. 既定に届く host の構成

前提：#953 の公開の本文が対象にするのは、no_std の自前の host である。今の std のバンドルは、adaptor-std の `StdExecutionHost` をリンクする（記号を定めるのはバンドルだけで、`links` が版の違うバンドルの併用を拒む。#999）。

| 構成 | host | ask と watch の期限 | 既定に届くか | 確かめ |
|:--|:--|:--|:--|:--|
| 今：std のバンドル（既定） | adaptor-std の `StdExecutionHost` | 組まれる。S10 では host の2つのメソッドを使う | 届かない（両方を実装する） | 今の ask の試験（受け入れの試験5本、止まった watcher）が通る。S10 では同じ試験を host の口で流す |
| 今：`--no-default-features` のバンドル | バンドルの noop の host | 組まれない（ask は std のときだけ） | 届かない | `tools/no-test-support-verify` の `--no-default-features` で、ask の公開の口が無いことを compile_fail（エラーコードつき）で確かめる（S10 で足す） |
| 今：no_std の自前の host（#953） | 利用者の host | 組まれない | 届かない | 同上 |
| S10 で足す：kernel の crate を直に使い、feature `blocking-api` を有効にして、自前の host を定める | 利用者の host | 組まれる | 届く（2つのメソッドを書かなければ） | S10 の段で、既定の host の試験で、watch の時点の結果（下の5）を確かめる |

- 今の利用者が選べる構成では、既定には届かない。届くのは S10 で足す構成（kernel の crate を直に使う利用者）だけである。
- S10 の構成の確かめは、kernel の crate ができてからでないと組めない。承認の範囲のコマンド（kernel の crate の単体試験）で、S10 の段で流す。

### 5. 既定のときの振る舞いと、今の期限の振る舞いとの照合

| 場合 | 今の振る舞い（std） | 既定のときの振る舞い | 照らし合わせ |
|:--|:--|:--|:--|
| `schedule_after` に対応しない host で、期限つきの ask の返事先を watch する | 期限の時刻に、watcher へ通知が出る | watch を処理する時点で kernel が panic する | watcher の系の駆動の中で panic が起きるので、同じ駆動の中の別の watcher の処理も止まる。黙って通知が消えることと、boundary の時計で代わりに撃つことは避けられるが、別の watcher に影響する |
| `schedule_after` だけを実装し、`run_detached` が既定（`Err(job)`）の host | 期限の判定は時計のスレッドで、通知の配達は別のスレッドで行う。止まった watcher があっても、別の ask の期限は遅れない | 配達が、時計の文脈でその場で走る | 止まった watcher が時計の文脈を止め、別の ask の期限の判定と通知が遅れる。`a_blocked_ask_watcher_does_not_delay_another_ask_deadline` が守る性質に反する |

この照合から、2の推奨を次のように改める。

- 2つのメソッドは、片方だけを実装できない形にする。案：`schedule_after` の既定だけを持ち、`run_detached` は「`schedule_after` を実装する host は必ず実装する」ことを契約に書き、kernel は `schedule_after` が `Some` を返したのに `run_detached` が `Err` を返したら、その場で配達せずに panic する。または、1つのメソッドにまとめる（`schedule_after(delay, decide, deliver)` のように、判定の job と配達の job を一緒に渡し、host が配達を時計の文脈の外で行うことを契約にする）。
- `schedule_after` に対応しない host で watch するときの panic は、別の watcher に影響する。代わりに、watch を受けた時点では panic せず、その ask の期限の通知を「答えを受けたとき、または待ちが期限を見たとき」に出す（期限の時刻には出ない）形もある。これは通知が遅れるが消えない形で、今の振る舞い（期限の時刻に出る）とは違う。どちらを採るかは、オーナーの判断にする。

### 6. ask の9つの型：再公開の元の完全なパスと feature（案 a のとき）

S10 では、kernel の crate の根に `pub mod kernel` を置く（設計 D5）。定義の置き場所は、S7〜S9 の表（s7-s9-reexports）と Pekko の名前空間に合わせる。

| 型 | 旧いパス（保つ） | 再公開の元（kernel の crate） | feature |
|:--|:--|:--|:--|
| `AskFuture` | `fraktor_actor::adaptor::AskFuture` | `fraktor_actor_kernel::kernel::pattern::AskFuture` | kernel の crate の `blocking-api`（バンドルの `std` が有効にする） |
| `AskError` | `fraktor_actor::adaptor::AskError` | `fraktor_actor_kernel::kernel::pattern::AskError` | 同上 |
| `StatusAskFuture` | `fraktor_actor::adaptor::StatusAskFuture` | `fraktor_actor_kernel::kernel::pattern::StatusAskFuture` | 同上 |
| `StatusAskError` | `fraktor_actor::adaptor::StatusAskError` | `fraktor_actor_kernel::kernel::pattern::StatusAskError` | 同上 |
| `StatusReply` | `fraktor_actor::adaptor::StatusReply` | `fraktor_actor_kernel::kernel::pattern::StatusReply` | 同上 |
| `StatusReplyAck` | `fraktor_actor::adaptor::StatusReplyAck` | `fraktor_actor_kernel::kernel::pattern::StatusReplyAck` | 同上 |
| `ErrorMessage` | `fraktor_actor::adaptor::ErrorMessage` | `fraktor_actor_kernel::kernel::pattern::ErrorMessage` | 同上 |
| `ResolveOneFuture` | `fraktor_actor::adaptor::ResolveOneFuture` | `fraktor_actor_kernel::kernel::actor::ResolveOneFuture` | 同上 |
| `ActorNotFound` | `fraktor_actor::adaptor::ActorNotFound` | `fraktor_actor_kernel::kernel::actor::ActorNotFound` | 同上 |

- `pattern` は Pekko の `org.apache.pekko.pattern`（`ask`、`StatusReply`、`AskTimeoutException`）に、`actor` は `org.apache.pekko.actor`（`ActorSelection.resolveOne`、`ActorNotFound`）に合わせた。
- `StatusReply`、`StatusReplyAck`、`ErrorMessage` は no_std でも成り立つ値の型だが、今は std のときだけ公開されている。公開の範囲を広げないために、同じく `blocking-api` の下に置く（広げるなら別に判断する）。
- 9件とも、再公開はバンドルの `src/adaptor.rs` のトップレベルで、ファイルとパスの全体の完全一致で許す（S7 の1件と同じ）。ライブラリの中は、再公開のパスでなく、上の定義の元を使う。

## 補足2（オーナー確認）

### 7. 第一候補：期限の判定と配達を1つのメソッドで受ける

```rust
/// `delay` の後に、host の待ちの時計で、host の時計の文脈で `decide` を1回走らせる。
/// `decide` は期限の判定だけをし、配る仕事があれば返す。host は返された仕事を、
/// 時計の文脈の外の、host の配達の文脈で走らせる。まだ走っていない `decide` を
/// 止める関数を返す。host が実時間の期限を持たないときは `None`（`decide` は捨てる）。
fn schedule_after(
  &self,
  delay: Duration,
  decide: Box<dyn FnOnce() -> Option<Box<dyn FnOnce() + Send>> + Send>,
) -> Option<Box<dyn FnOnce() + Send>>;
```

- 公開する型：新しい名前の型は足さない。引数と戻り値は `Box<dyn FnOnce…>` だけである（port の `host` のまとまりは型が1つで、型を足すと `fraktor_actor_port::ExecutionHost` のパスが変わるため）。前の案の `run_detached` は無くなり、片方だけを実装する host は生じない。
- 取り消しが成り立つ条件：止める関数と、時計が `decide` を走らせることは、待ちからの1回の遷移（`compare_exchange`）だけで決まる（S8 の Bugbot の指摘で直した、待ち・取り消し・実行の3つの状態）。止める関数が `decide` を止めたら、`decide` も配達も走らない。`decide` が走った後は、止める関数は何もせず、その `decide` が返した配達は止まらない（配達は判定の結果で、判定の後に止める理由は無い）。
- watcher が止まっても別の期限を止めないこと：`decide` は時計の文脈で走り、利用者のコードを呼ばない。利用者のコードを呼ぶ配達は、時計の文脈の外で走る。止まった配達は時計の文脈を止めないので、別の ask の `decide` は期限の時刻に走る。
  - 対照：std の実装で、返された配達を時計の文脈でその場で走らせる版を作り、`a_blocked_ask_watcher_does_not_delay_another_ask_deadline` が落ちることを示す（S8 の C' の時計で同じ形の対照を取れる。S10 の段で、host の口の実装に対して流す）。
- std の実装：S8 の `adaptor/ask_timer.rs` を adaptor-std に移す。時計のスレッドが `decide` を走らせ、返された配達を配達のスレッド2本に渡す。

### 8. 対応しない host：遅らせる案と panic の案

| | 遅らせる案 | panic の案 |
|:--|:--|:--|
| `schedule_after` が `None`（実時間の期限が無い） | watch を受けても期限の仕事を積まない。watcher への通知は、ask が答えを受けたとき、または待ち（`try_await_result`、`is_completed`）が期限を見たときに出る。期限の時刻には出ない | 期限つきの ask の返事先を watch した時点で panic する |
| 別の watcher への影響 | 無い（各 watcher の通知が遅れるだけ） | watcher の系の駆動の中で panic するので、同じ駆動の別の watcher の処理も止まる |
| 通知が消えるか | 誰も ask を見ず、答えも来なければ、通知は出ない（消えたのと同じに見える） | 消えない（その前に止まる） |
| `wait_time` も `None`（単調な実時間も無い） | ask の期限は、その host では「すぐ過ぎた」とみなす（S7 の `WaitDeadline::NoClock` と同じ）。期限つきの ask は、最初に見たときに期限切れになり、そのときに通知が出る | `ask_with_timeout` を呼んだ時点で panic する（期限を測れないので） |
| 今の振る舞いとの差 | 期限の時刻に通知が出る、という Pekko の振る舞いからずれる | 対応しない構成では ask の期限そのものが使えない |

- どちらも、今の利用者が選べる構成では起きない（4）。起きるのは、S10 で足す「kernel の crate を直に使い、自前の host を定める」構成だけである。
- 推奨：panic の案。対応しない host で、Pekko と違う時刻に黙って通知が出るより、その構成では期限つきの ask の watch を使えないことを、最初の利用で示すほうが、利用者が気づける。panic の文は「この execution host は実時間の期限を持たない（`ExecutionHost::schedule_after`）」とする。

### 9. 9つの型を実際に確かめた結果（fb14591bf、`tests/ask_type_names.rs`）

`cargo test -j 4 -p fraktor-actor --test ask_type_names -- --nocapture`：終了値 0、3 passed。

- 旧いパスからの構築：9つとも、利用者と同じく `fraktor_actor::adaptor::<型>` で組めた。`ErrorMessage` と `ActorNotFound` は公開の構築子が無いので、`StatusReply::error_message` の誤りと、`resolve_one` の失敗から得た。
- 型の同一性：今は定義が1つ（バンドルの adaptor）なので、kernel の crate ができる前は確かめられない。S10 で定義を移すとき、`tools/no-test-support-verify` に、旧いパスの型を新しい定義の型として受ける const を置いて確かめる（S6b、S7 と同じ形）。
- 型名の表示（今と、S10 の案 a の後の見込み）：

| 型 | 今の `type_name`（実測） | S10 の後（見込み） |
|:--|:--|:--|
| `AskFuture` | `fraktor_actor::adaptor::ask_future::AskFuture` | `fraktor_actor_kernel::kernel::pattern::ask_future::AskFuture` |
| `AskError` | `fraktor_actor::adaptor::ask_error::AskError` | `fraktor_actor_kernel::kernel::pattern::ask_error::AskError` |
| `StatusAskFuture` | `fraktor_actor::adaptor::status_ask_future::StatusAskFuture` | `fraktor_actor_kernel::kernel::pattern::status_ask_future::StatusAskFuture` |
| `StatusAskError` | `fraktor_actor::adaptor::status_ask_error::StatusAskError` | `fraktor_actor_kernel::kernel::pattern::status_ask_error::StatusAskError` |
| `StatusReply` | `fraktor_actor::adaptor::status_reply::StatusReply` | `fraktor_actor_kernel::kernel::pattern::status_reply::StatusReply` |
| `StatusReplyAck` | `fraktor_actor::adaptor::status_reply_ack::StatusReplyAck` | `fraktor_actor_kernel::kernel::pattern::status_reply_ack::StatusReplyAck` |
| `ErrorMessage` | `fraktor_actor::adaptor::error_message::ErrorMessage` | `fraktor_actor_kernel::kernel::pattern::error_message::ErrorMessage` |
| `ResolveOneFuture` | `fraktor_actor::adaptor::resolve_one_future::ResolveOneFuture` | `fraktor_actor_kernel::kernel::actor::resolve_one_future::ResolveOneFuture` |
| `ActorNotFound` | `fraktor_actor::adaptor::actor_not_found::ActorNotFound` | `fraktor_actor_kernel::kernel::actor::actor_not_found::ActorNotFound` |

- `payload_type_name`（実測）：`StatusReply` は `fraktor_actor::adaptor::status_reply::StatusReply`、`StatusReplyAck` は `fraktor_actor::adaptor::status_reply_ack::StatusReplyAck`。どちらも `type_name` と一致した。
- dead letter の実際の行（実測）：`Message [fraktor_actor::adaptor::status_reply::StatusReply] from Actor[pekko://AskTypeDeadLetter/system/testActor-0#7] to Actor[pekko://AskTypeDeadLetter/user/$0#9] was not delivered. [1] dead letters encountered`
- 案 a で再公開しても、型名の表示は定義の元の名前に変わる（`kernel::util` を解いたときと逆向きの変化）。ログの型名を完全一致で照合する外部のフィルターに影響するので、S10 で `docs/migration.md` に書く。表示を今のまま保つ方法は、定義をバンドルに残すことだけで、それは固有メソッドの移動と両立しない（3 の案 b）。

## 補足3（オーナー確認）：未対応の host を、期限つきの ask を使う前に示す形

前提：host は型の引数ではなく、最終のバイナリがリンクする記号である（H4、設計 §2.8）。kernel は `execution_host()` で `&'static dyn ExecutionHost` を得るだけで、host の具体の型を知らない。だから、host が期限に対応するかを `ActorSystem` や `ActorRef` の型で表すことはできない。示す場所は、host を定める側か、リンクか、系を組み立てるときである。

### 10. 比べる形

| 形 | 中身 | 未対応が分かる時点 | std のバンドル | no_std | 既存の自前の host |
|:--|:--|:--|:--|:--|:--|
| A1：必須のメソッド | 7 の `schedule_after` を既定なしにする | 自前の host を定める crate のコンパイル | adaptor-std の host が実装する。変わらない | noop の host も実装が要る（「対応しない」を返す実装を書く）。返した後の扱いは実行時に残る | すべてが組めなくなり、メソッドを書く必要がある（#953 の no_std の利用者を含む） |
| A2（推奨）：期限の記号を別に定める | port に、期限の時計の口の trait と、その記号の宣言を置く（H4 と同じ形）。host を定めるマクロに「期限にも対応する」を書くと、2つ目の記号も定まる。kernel の期限つきの ask（`blocking-api`）だけが、2つ目の記号を参照する | 期限つきの ask を使うバイナリのリンク。記号の名前つきのリンクの誤りになる（#999 で、記号の欠落はどの OS とどの profile でもリンクの誤りになると測った） | バンドルが2つとも定める。変わらない | `blocking-api` が無いので2つ目の記号を参照しない。変わらない | 変わらない（`blocking-api` を使わない限り）。kernel の crate を直に使い、`blocking-api` を有効にする自前の host だけが、2つ目を定める必要がある |
| B：系を組み立てるときのエラー | host に「期限に対応するか」を答えるメソッド（既定は対応しない）を足し、`blocking-api` のとき、系を作る時点で確かめる | 系を作る時点（実行時） | 対応すると答える。変わらない | `blocking-api` が無いので確かめない。変わらない | 変わらない（`blocking-api` を使わない限り）。使う自前の host は、系を作る時点で失敗する |

- A2 の公開の型：port に期限の時計の口の trait を1つ足す。port の `host` のまとまりが型2つになるので、S6c の形では `fraktor_actor_port::ExecutionHost` が `fraktor_actor_port::host::ExecutionHost` に変わる。port は `publish = false` で、使うのは repo の中だけである（S6c と同じ判断になる）。trait をまとまりの外（たとえば `scheduler` のまとまり）に置けば、パスは変わらない。
- A2 の対照：`tools/execution-host-link-check` に、期限の記号を定めない host で期限つきの ask を使う構成を足し、記号の名前つきのリンクの誤りになることを示す（#999 の欠落の行と同じ形）。
- B の制約：`ActorSystem::new` などは `Self` を返すので、エラーを返すには新しい組み立ての口が要る。今の口のままでは、系を作る時点の panic になる（watch の途中よりは早いが、実行時である）。
- 推奨は A2：未対応が実行の前（リンク）に分かり、今の利用者が選べる構成も、既存の自前の host も変わらず、H4 と同じ仕組みで足せる。B は API を足すか、組み立ての時点の panic になる。A1 は既存の host をすべて壊す。

## 補足4（オーナー確認）：A2 を次の設計の候補として詰める

### 11. 固定の候補

- 2つの記号を1つのマクロで提供する：host を定める `define_execution_host!` が、期限の記号も一緒に定める形にする。`define_execution_host!(Host)` は今と同じく host の記号だけを定める。`define_execution_host!(Host, deadlines)` は、同じ `Host` の値で、host の記号と期限の記号の両方を定める。期限の記号を単独で定めるマクロは置かない。だから、2つの記号は必ず同じ呼び出し（同じ提供元）から定まり、別々の提供元から選ばれることは無い。
- 公開名：
  - trait `fraktor_actor_port::DeadlineTimer`（新しいまとまり `deadline` の、型が1つの末端のモジュールに置き、根から再公開する。port の `host` のまとまりは型が1つのままなので、`fraktor_actor_port::ExecutionHost` のパスは変わらない）。
  - 関数 `fraktor_actor_port::deadline_timer() -> &'static dyn DeadlineTimer`（`execution_host()` と同じく、リンクされた記号を返す）。
  - メソッド（7 の1つの口）：`fn schedule_after(&self, delay: Duration, decide: Box<dyn FnOnce() -> Option<Box<dyn FnOnce() + Send>> + Send>) -> Box<dyn FnOnce() + Send>`。記号があることがリンクで保証されるので、戻り値は `Option` にしない。返す関数は、まだ走っていない `decide` を止める。
- 記号と port の版：`__fraktor_actor_port_deadline_timer_v<版>`。host の記号と同じく port の版を名前に持たせ、版の違う port が混ざると欠落のリンクの誤りになる（#999 の版の不一致の行と同じ）。
- feature の境界：kernel の中で `deadline_timer()` を呼ぶのは、期限つきの ask の watch の期限を積むコードだけで、`blocking-api`（S7〜S9 は cfg `fraktor_blocking_api`）の下にある。`blocking-api` が無い組み立ては、期限の記号を参照しない。
- 1つの口の契約：`decide` は host の時計の文脈で走り、期限の判定だけをして、利用者のコードを呼ばない。返された配達の仕事は、host が時計の文脈の外で走らせる。止める関数と `decide` を走らせることは、待ちからの1回の遷移だけで決まる（S8 の3つの状態）。
- 既存の `ExecutionHost` の公開のパス（`fraktor_actor_port::ExecutionHost`、`execution_host`、`define_execution_host!`）は保つ。`define_execution_host!` の1つの引数の呼び方も今のまま使える。

### 12. 既存のリンクの対照（`tools/execution-host-link-check`）で確かめること

| 対照 | 構成 | 期待 |
|:--|:--|:--|
| 標準の std | バンドルの std（`define_execution_host!(StdExecutionHost, deadlines)`）で、期限つきの ask の watch を使う | リンクし、期限の時刻に通知が出る |
| 既存の no_std と自前の host | no_std の noop の host、利用者の自前の host（`define_execution_host!(Host)`、期限なし）。`blocking-api` なし | 今と同じくリンクし、動く |
| 期限の記号の欠落 | `blocking-api` ありで、期限なしの host（`define_execution_host!(Host)`）で、期限つきの ask の watch を使う | 期限の記号の名前つきのリンクの誤り（ubuntu、macOS の debug と release） |
| 2つの提供元が混ざる | 期限の記号だけを、別の crate が `#[export_name]` で手書きで定める（マクロを使わない） | 期待：記号の重複か欠落のどちらかでリンクの誤り。#999 で、重複はリンカが黙って片方を選びうると分かっているので、実測して記録する。マクロの外で記号を定めることは、#953 と同じくサポートの外とする |
| feature を有効にして、期限つきの ask を呼ばない | `blocking-api` ありで、期限なしの host、ask を1度も呼ばない | 実測する。リンカが未使用の関数の参照を捨てればリンクし、捨てなければ欠落の誤りになる（debug と release、ubuntu と macOS で違いうる）。結果によって、「期限なしの host では `blocking-api` を有効にできない」と契約に書くか、参照を ask の watch の経路だけに閉じ込めるかを決める |

- 期限の公開の契約は、この候補と対照の結果がそろってから判断される。対照は S10 の段で、承認の範囲のコマンド（`execution-host-link-check` のジョブ）で流す。

## 補足5（オーナー確認）：A2 の提供元の唯一性

### 13. 同じマクロの呼び出しと、最終のリンクで選ばれる提供元の差

- `define_execution_host!(Host, deadlines)` の1つの呼び出しは、2つの記号の定義を揃える。しかし、別の crate が `define_execution_host!(HostA)`（host の記号だけ）を定め、さらに別の crate が `define_execution_host!(HostB, deadlines)`（host と期限の2つ）を定めると、最終のバイナリには host の記号の定義が2つ（HostA と HostB）、期限の記号の定義が1つ（HostB）ある。#999 で測ったとおり、host の記号の重複は、リンカが黙って片方を選びうる（Linux の release、macOS）。HostA の host と HostB の期限の時計が組み合わさることがありうる。
- だから、マクロで揃えるだけでは、最終のリンクで2つが同じ提供元から選ばれることは保証できない。

### 14. 値で提供元を識別する

- 2つの記号の値に、提供元の印を持たせる。案：`define_execution_host!` が、呼び出しごとに1つの印を作り、host の記号と期限の記号の両方の値に同じ印を持たせる。印は、呼び出しが定める `static` のアドレス（`static PROVIDER: u8 = 0;` の `&PROVIDER`）とし、kernel は `core::ptr::eq` で比べる。別の `static` は別のアドレスを持つので、同じ名前の crate の別の版が同じモジュールと行で呼んでも、印は一致しない。呼び出しの場所から作る文字列（`concat!(module_path!(), ":", line!())`）は、この場合に一致してしまうので使わない（#1065 のレビュー）。`ExecutionHost` と `DeadlineTimer` に印を返す隠しメソッドを足すのではなく、記号が返す値を「印と trait object の組」にする。
- kernel は、期限つきの ask の watch の期限を最初に積むとき、`execution_host()` と `deadline_timer()` の印を比べ、違えば「host と期限の時計の提供元が違う（記号の重複）」という文で panic する。
- 印は、記号の値の型を変えるので、port の版を上げて記号の名前を変える（`_v0_0_0` から次の版へ）。版の違う port が混ざると、欠落のリンクの誤りになる（#999）。

### 15. 提供元の唯一性を保証できる構成

| 構成 | host の記号を定める crate | 唯一か | 根拠 |
|:--|:--|:--|:--|
| バンドルだけ（std、no_std） | バンドル `fraktor-actor`（`links = "fraktor_actor_execution_host"`） | 唯一 | 定めるのはバンドルの `lib.rs` だけで、feature の cfg で排他。版の違うバンドルの併用は `links` で Cargo が拒否する（#999 の試作 B） |
| バンドルと、自前の host を定める利用者の crate | バンドルと利用者 | 唯一でない | 利用者の自前の定義は `links` では防げず、リンカが黙って選びうる（#953） |
| kernel の crate を直に使い、自前の host を1つ定める | 利用者の crate 1つ | 唯一（利用者が1つだけ定める限り） | 利用者の crate に `links = "fraktor_actor_execution_host"` を付けることを契約にすれば、バンドルとの併用を Cargo が拒否する |
| kernel の crate を直に使い、複数の crate が定める | 複数 | 唯一でない | 14 の印で、期限つきの ask の最初の watch で検出する |

- 唯一性を構造で保証できるのは、バンドルだけが定める構成と、`links` を付けた利用者の crate が1つだけ定める構成である。それ以外は 14 の印で、実行の時点に検出する。

### 16. 対照（§12 に足す）

| 対照 | 構成 | 期待 |
|:--|:--|:--|
| 2つの提供元が混ざる（マクロどうし） | crate A が `define_execution_host!(HostA)`、crate B が `define_execution_host!(HostB, deadlines)` を定め、利用側が両方に依存して、期限つきの ask の watch を使う | 結果はリンカがどちらの host を選ぶかで分かれ、次の3つのどれかになる。(1) B の host が選ばれる：host と期限の時計がどちらも B から来て、印が一致し、ask は成功する。(2) A の host が選ばれる：期限の時計は B から来るので、14 の印の比べで panic し、文が「提供元が違う」を示す。(3) host の記号の重複がリンクの誤りになる（#999 では Linux の debug）。3つとも期待どおりとし、それ以外（A が選ばれたのに panic しない、など）を失敗にする。どの OS と profile で、どの提供元が選ばれ、どれになったかを記録する（補足6） |
| `blocking-api` ありで ask を呼ばない | 期限なしの host、ask を1度も呼ばない | §12 の5行目のとおり実測し、その結果で公開の契約を決める |

## 補足6：A2 の試作と対照の実測

状態：試作（計測のため。マージしない）。ブランチ `j5ik2o/issue-950-s10-3-a2`、元は S10-2 の 872e4adf2。オーナーの追加の要件と #1065 のレビューを入れた。ローカルの実測は macOS（Darwin arm64）だけで、Linux と Windows は未測である（ブランチの CI で流す）。

### 17. 試作の中身

§14 は1点改める：提供元の印は文字列でなく、`define_execution_host!` の呼び出しごとに定める `static PROVIDER: u8 = 0;` の番地にし、`core::ptr::eq` で比べる。同じ名前の crate の版違いが同じモジュールと行で呼ぶと、`module_path!()` と `line!()` の文字列は一致してしまうためである。

host の記号の型について、2つの案を両方作った。本物の crate には案 b を入れ、案 a は fixture の port で組んだ。

| | 案 a：組を返し、記号の版を上げる | 案 b：host の記号を変えず、印を別の記号に置く |
|:--|:--|:--|
| host の記号 | `__fraktor_actor_port_execution_host_v0_1_0` が `(&'static u8, &'static dyn ExecutionHost)` を返す | `__fraktor_actor_port_execution_host_v0_0_0` が今と同じ `&'static dyn ExecutionHost` を返す |
| 印 | host の記号と期限の記号の値に入る | 3つ目の記号 `__fraktor_actor_port_execution_host_provider_v0_0_0`（`&'static u8`）。`define_execution_host!` の2つの形がどちらも定める |
| 期限の記号 | `__fraktor_actor_port_deadline_timer_v0_1_0` が `(&'static u8, &'static dyn DeadlineTimer)` を返す | `__fraktor_actor_port_deadline_timer_v0_0_0` が同じ組を返す |
| 版 | port の版を 0.1.0 に上げる。名前の違う記号なので、A2 の前の定義と混ざらない | 0.0.0 のまま。Cargo.lock は変わらない |
| 置き場所 | `tools/execution-host-link-check/deadline/port-v0-1-0`（fixture） | `crates/fraktor-actor-port`（本物） |

本物の crate の変更（案 b）：

- port（cb90caab8）：`src/deadline.rs`（型が1つの末端のモジュール）に trait `DeadlineTimer`、関数 `deadline_timer()`、型の別名 `DeadlineDecision`、`DeadlineJob` を置き、根から再公開する（`host` と同じ配線）。`define_execution_host!` に `(Host, deadlines)` の形を足した。2つの形は内部の1つの腕を通るので、呼び出し1回に `PROVIDER` は1つだけである。`deadline_timer()` は印を比べ、違えば panic する。`execution_host()` と同じく `#[inline]` にし、期限の記号の参照が、呼ぶ crate の目的のファイルにだけ入るようにした。
  - 型の別名2つは、§11 の「新しい名前の型は足さない」から外れる。`schedule_after` の引数の型を書き下すと clippy の `type_complexity` が `-D warnings` で落ち、抑制は人間が決めることなので、別名を足した。別名は型ではないので type-per-file には数えない。
- adaptor-std と バンドル（ea57df8c4）：S8 の C' の時計（`adaptor/ask_timer.rs`、時計のスレッド `fraktor-ask-timer` 1本、配達のスレッド `fraktor-ask-death-watch` 2本、static 2つ）を `fraktor-actor-adaptor-std/src/deadline.rs` に移し、`impl DeadlineTimer for StdExecutionHost` にした。スレッドの名前と数は変えていない。時計のスレッドは `decide` をキューの錠を放して走らせ、返された配達を配達のスレッドに渡す。バンドルは `define_execution_host!(fraktor_actor_adaptor_std::StdExecutionHost, deadlines)` を呼ぶ。
- kernel の ask の protocol：`AskTimer` を1つの口（`schedule_after: fn(Duration, TimerDecision) -> TimerCancel`）にし、`decide` が配達を返す形にした（§7）。`AskTimer::LINKED` が `deadline_timer()` を呼ぶ。バンドルの `ask_future.rs` の非公開の `ASK_TIMER` は消え、6つの固有メソッドは `AskTimer::LINKED` を渡す。`AskTimer::LINKED` は kernel の中だけで組めるので、S10-3 で固有メソッドを kernel の crate に移せる。
- 試験の変更：`ask_protocol_test.rs` の `NO_DEADLINES` は `AskTimer` の形に合わせて書き換えた（試験の本体は変えていない）。`ask_timer_test.rs` は adaptor-std の `deadline_test.rs` に移し、job が `None` を返すようにした（確かめることは同じ）。配達が時計のスレッドの外で走り、止まった配達が次の期限を遅らせないことを確かめる試験を1本足した。
- 試作で守ったこと：`syn-check` の抑制と例外の一覧は足していない。製品のコードに試験専用の切り替えは置いていない（試験のモジュールの宣言は今までと同じ `#[cfg(test)] #[path = "…_test.rs"] mod tests;`）。利用者向けの再公開は足していない（port の根の再公開は、`host` と同じ port の中の配線である）。

### 18. 試験の結果

どれも macOS、`-j 4`、2026-12-05。どれも ef3fd0cff（crate の中身は ea57df8c4 から変わっていない）で流した。

| SHA | 開始 | 時間 | 終了値 | コマンド | 結果 |
|:--|:--|:--|:--|:--|:--|
| ef3fd0cff | 01:27:13 | 1s | 0 | `cargo test -p fraktor-actor --lib adaptor::ask` | 15 passed、2 ignored（quint）。元の `adaptor::ask_timer` の2本は adaptor-std に移った |
| ef3fd0cff | 01:27:14 | 0s | 0 | `cargo test -p fraktor-actor --lib pattern` | 8 passed、1 ignored |
| ef3fd0cff | 01:27:00 | 0s | 0 | `cargo test -p fraktor-actor-adaptor-std --lib` | 88 passed（`deadline` の3本を含む） |
| ef3fd0cff | 01:27:14 | 0s | 0 | `cargo test -p fraktor-actor-port --lib` | 57 passed（`deadline` の3本を含む） |
| ef3fd0cff | 01:26:53〜01:26:59 | 0〜2s | 0 | `--test` の `actor_selection_ask_spec`、`actor_status_ask_spec`、`cross_system_death_watch_test`、`identify_auto_receive_test`、`actor_system_spec`、`ask_type_names` | 12、11、10、11、15、3 passed（初めの5つで 59 本。S8 の記録と同じ数） |
| ef3fd0cff | 01:27:00 | 1s | 0 | `cargo check -p fraktor-actor --no-default-features` | 通った |
| ef3fd0cff | 01:27:01 | 0s | 0 | 同上 `--target thumbv7em-none-eabihf` | 通った |
| ef3fd0cff | 01:27:01 | 0s | 0 | `cargo check -p fraktor-actor-port --target thumbv7em-none-eabihf` | 通った |
| ef3fd0cff | 01:27:01 | 1s | 0 | `cargo clippy -p fraktor-actor-port -p fraktor-actor-adaptor-std -p fraktor-actor --all-targets -- -D warnings` | 通った |
| ef3fd0cff | 01:27:02 | 1s | 0 | `cargo fmt --check` | 通った |
| ef3fd0cff | 01:27:03〜01:27:04 | 0s | 0 | syn-check（`crates/fraktor-actor-port`、`crates/fraktor-actor-adaptor-std`、`crates/fraktor-actor`） | 違反 0、抑制 0 |
| ef3fd0cff | 01:27:14 | 0s | 0 | `python3 tools/execution-host-link-check/check_test.py` | 24 passed |
| ef3fd0cff | 01:27:14 | 13s | 0 | `python3 tools/execution-host-link-check/check.py` | 92 行（期限の行 44）、unexpected 0、記録だけ 8（期限の行） |

（時間の 0s はビルドが温まっていたため。最初の `adaptor::ask` の組み立ては 51s だった。）

- 未測：`RUSTFLAGS="--cfg fraktor_blocking_api"` を付けた thumbv7em の check（CI の「blocking waits」の段。許可されたコマンドの外）。ワークスペースの全試験と MBT（CI で流す）。
- 案 a は fixture だけで、本物の ask の試験には通していない（未測）。

### 19. 対照の実測（`tools/execution-host-link-check/deadline/`、macOS）

既存の行（std、no_std、thumbv7em、欠落、重複、版の不一致、single-definer）は、port の変更の後も前と同じ結果だった（unexpected 0）。期限の行は次のとおり。debug と release は同じ結果だった。「選ばれた host」は、kernel が `execution_host()` で得た host である。

| 対照 | 構成 | 案 b（本物の port） | 案 a（port 0.1.0） | Linux、Windows |
|:--|:--|:--|:--|:--|
| 標準 | B（`(Host, deadlines)`）だけ、ask を呼ぶ | B が選ばれ、期限が来た | 同じ | 未測 |
| 基準 | A（`(Host)`）だけ、`blocking-api` なし | A が選ばれた。期限の記号の定義 0 | 同じ | 未測 |
| (i) 期限の記号の欠落 | A だけ、`blocking-api` あり、ask を呼ぶ | リンクの誤り（`___fraktor_actor_port_deadline_timer_v0_0_0` の Undefined symbols） | 同じ（`…_v0_1_0`） | 未測 |
| (ii) マクロどうしの混在 | A と B、ask を呼ぶ | B が選ばれ、期限が来た | 同じ | 未測 |
| (ii) A の目的のファイルを先に取らせる | 利用側が A の関数 `pull_first` を呼ぶ（nm で、`pull_first` と A の host の記号は同じ目的のファイルにあった） | B が選ばれ、期限が来た | 同じ | 未測 |
| (ii) A を利用側のバイナリの中で定める | バイナリが `define_execution_host!(HostA)` | A が選ばれ、印の比べで panic（「come from different invocations of `define_execution_host!`」） | 同じ | 未測 |
| (iii) `blocking-api` ありで ask を呼ばない | A だけ | リンクし、A で動いた（期限の記号の定義 0）。kernel の rlib には期限の記号への未解決の参照がある。release ではその参照は `execution_context`（バイナリが必ず使う）と同じ目的のファイルにあり、debug では別の目的のファイルにあった | 同じ | 未測 |
| A2 の前の host と B | 手書きの v0_0_0 の host の記号だけ（印なし）と B | B が選ばれ、期限が来た（記録だけ） | B が選ばれ、期限が来た | 未測 |
| A2 の前の host を先に取らせる | 利用側が古い host の関数 `pull_first` を呼ぶ（同じ目的のファイルにあった） | **古い host が選ばれ、期限は B の時計で来た。panic しない（黙った混在）**（記録だけ） | B が選ばれ、期限が来た | 未測 |
| A2 の前の host だけ、新しい kernel、ask を呼ばない | 古い host だけ | 古い host で動いた | リンクの誤り（`…_execution_host_v0_1_0` の欠落） | 未測 |
| port の版の不一致 | B が port 0.99.0 で定める | リンクの誤り（期限と印の記号の欠落） | リンクの誤り（host と期限の記号の欠落） | 未測 |

- (ii) は、#1065 のレビューのとおり、B が選ばれて成功、A が選ばれて panic、重複のリンクの誤りの3つを期待どおりにし、それ以外を失敗にしている。macOS では、A と B がどちらも rlib のときは B が選ばれ、A が利用側のバイナリにあるときは A が選ばれて panic した。重複のリンクの誤りは macOS では起きなかった。
- (iii) の fixture の kernel は、本物の kernel と同じく、公開の ask を generic にし、期限の記号を参照する関数を generic でない非公開の関数にした。check.py は、kernel の rlib が期限の記号を未解決で参照するか、その目的のファイルが `execution_context` と同じかを nm で行に書く。release の macOS では、取り込まれる目的のファイルに未解決の参照があってもリンクした（ld64 の `-dead_strip` が使われない参照を捨てたとみられる。原因は未測）。debug は参照のある目的のファイルが取り込まれたかを確かめていない。目的のファイルの分け方は fixture のもので、本物の kernel の crate のものではない。本物の kernel の crate では S10-3 で同じ行を足して確かめる（未測）。
- 「先に取らせる」行：A の関数を呼んで A の目的のファイルを取り込ませても、A と B がどちらも rlib のときは B が選ばれた。古い host では同じやり方で古い host が選ばれた。差の原因は未測である（リンカに渡る rlib の順などが考えられる）。
- 印の番地の一致：2つの `PROVIDER` は同じ値の読み出し専用の static である。リンカが同じ中身のデータを1つにまとめる（Windows の release の `/OPT:ICF` など）と、別の呼び出しの印が同じ番地になり、比べが混在を見逃す。どの OS でも未測である。
- 案 b の弱さ：host の記号と印の記号は別の記号なので、リンカは別々に選べる。A2 の前の host（印の記号を定めない）が先に取られると、host は古い host、印と期限の時計は B になり、印は一致して panic しない。案 a では、古い host の記号は名前が違うので、新しい kernel が古い host を選ぶことは無い。
- Windows は `check.py` の CI の行列（ubuntu、macOS）に無いので、ブランチの CI でも未測のままである。

### 20. 公開の契約で決めること

1. 記号の型：案 a（組を返し、port の版を上げる）か、案 b（host の記号を変えず、印を3つ目の記号に置く）か。
   - 案 a：A2 の前と後の定義が混ざっても、黙って組み合わさらない（19 の実測）。代わりに port の版を上げるので、port を名指す Cargo.lock 8つ（ルートと、`tools/` の7つ。この試作の `deadline/` を含む）の版を書き換え、`the_link_name_carries_the_crate_version` の名前も変わる。本物の crate での試作と試験は未測。
   - 案 b：版も Cargo.lock も変わらない。A2 の前の host と混ざると、黙って組み合わさりうる（macOS で実測）。
2. 公開名（どちらの案でも同じ）。
   - 作った形：`fraktor_actor_port::DeadlineTimer`、`fraktor_actor_port::deadline_timer`、`fraktor_actor_port::DeadlineDecision`、`fraktor_actor_port::DeadlineJob`。定義は末端のモジュール `deadline` にあり、根から再公開する（`host` と同じ配線で、`fraktor_actor_port::ExecutionHost` のパスは変わらない）。
   - もう1つの形：`fraktor_actor_port::deadline::{DeadlineTimer, deadline_timer, …}`。`deadline` を `pub mod` にするには、module-wiring の規則（末端のモジュールの `pub mod` は違反）から、`deadline` の下に子のモジュールを置く必要がある。作っていない。
   - 型の別名2つ（`DeadlineDecision`、`DeadlineJob`）を公開の名前にするか（17 のとおり clippy から要る）。
3. マクロの形：`define_execution_host!(Host, deadlines)`。`Host` は `ExecutionHost` と `DeadlineTimer` の両方を実装する1つの値の式で、`deadlines` は決まった語である。期限の記号だけを定める形は無い。`define_execution_host!(Host)` は今と同じに使え、案 b では印の記号も定める。マクロは `#[doc(hidden)]` のままにするか。
4. `blocking-api` を有効にして期限つきの ask を呼ばないときのリンク：macOS では、案 a と案 b、debug と release のどれでもリンクした（fixture の kernel）。Linux は §22。次から選ぶ。
   - (α) 「`blocking-api` を有効にする host は `deadlines` を定める」と契約に書く。リンカの振る舞いに依らない。
   - (β) 「期限つきの ask を呼ばなければリンクする」と契約に書く。Linux の CI と、本物の kernel の crate での同じ対照（S10-3）の両方がリンクを示したときだけ選べる。
5. 提供元の混在の扱い：(ii) の3つの結果（B で成功、A で panic、重複のリンクの誤り）を契約として受け入れるか。panic の文は「the execution host and the deadline timer come from different invocations of `define_execution_host!`: more than one crate of the binary defines the execution host」。

### 21. 構成ごとに保証されること

オーナー方針：案 a（版つきの記号）を採り、`blocking-api` を有効にした組み立ては必ず期限の host を定める。バイナリの提供元はちょうど1つ。この表は、その方針で本物の crate に入れた形（案 a ＋ 系の開始での参照、§24）と、比べるための案 c（1つの登録の記録、§26）を並べる。案 b の列は 3edd7c2cc の版にあり、測った結果は §22 に残る。「macOS」はローカル（4d5d344df）、「CI 待ち」はブランチの CI で測る。

| 構成 | 案 a ＋ 期限の host を必須（本物の crate） | 案 c（記録の fixture） | 根拠 |
|:--|:--|:--|:--|
| バンドルだけ（std） | host と期限の時計は、バンドルの1回の呼び出し（`StdExecutionHost, deadlines`）から来る。系の開始で印を比べ、一致する。ask の期限は今と同じ時刻に来る | 同じ（印は無く、1つの記録から読む） | 案 a：本物の ask の試験と結合試験（§25、macOS のローカル）。fixture の「host with deadlines, ask」の行は Linux、macOS、Windows（MSVC、`/OPT:ICF` も）の debug と release で期限が来た（§28）。本物の crate のワークスペースの全試験は、CI の `check` のジョブが aislop で止まったので未測 |
| バンドルだけ（no_std） | `blocking-api` が無いので、期限の記号を参照しない。今と同じくリンクする | 同じ | 本物：`--no-default-features` の check と thumbv7em の check（macOS のローカル）、既存の no_std と thumbv7em の行（macOS のローカル）。fixture：「host only, no blocking-api」の行が3つの OS の debug と release で host only で動いた（§28）。`blocking-api` の cfg を付けた thumbv7em の check は未測（`check` のジョブが止まったため） |
| バンドルと、自前の host を定める利用者（#953） | Linux（rust-lld）と Windows（MSVC）は、両方の目的のファイルが取り込まれると host の記号の重複でリンクの誤り。macOS は黙って片方を選び、利用者の host が選ばれると、系の開始で印の比べが panic する（ask を呼ばなくても）。期限の時計と別の提供元の host で動くことは、どの OS でも無かった | Linux と Windows は同じく重複の誤り。macOS では、`blocking-api` の kernel は記録だけを読むので、利用者の host は使われない（黙って無視される） | 「(ii) A を利用側のバイナリの中で定める」の行（§28：Linux と Windows は重複、macOS は案 a で panic、案 c で B） |
| kernel を直に使い、定める crate が1つ | `blocking-api` を有効にして期限の host を定めないと、ask を呼ばなくても、期限の記号の名前つきのリンクの誤り | 同じ（記録の記号の名前つき） | 「control (iii)」と「control (i)」の行（§28：Linux、macOS、Windows、`/OPT:ICF` の debug と release で欠落）。本物の kernel の crate での同じ対照は S10-3 で測る（未測） |
| kernel を直に使い、定める crate が複数（どれもマクロ） | B で成功、A で panic（系の開始で）、重複のリンクの誤りのどれか。3つの OS で、黙った混在は無かった。MSVC の ICF（release、`/OPT:ICF`）は同じ中身の関数をまとめたが、2つの印の static はまとめなかった | host と時計は1つの記録から来るので、混在は構造で起きない。印を使わないので、まとめの影響も無い | (ii) の3行と marker probe の行（§28） |
| 版の混在（A2 の前のバンドルや host と、後のもの） | 古い host の記号は名前が違うので、新しい kernel は選ばない（古い host を先に取らせても、3つの OS で新しい host が選ばれた）。古い host だけなら、名前つきのリンクの誤り | 同じ（版 0.2.0 の名前） | 「old host」の3行と「port version mismatch」の行（§28：3つの OS の debug と release） |

### 22. ブランチの CI の結果（44d0a9734）

run 47376404713 の execution-host-link-check（ubuntu-latest のジョブ 145192564727、macos-latest のジョブ 145192565329）。どの行も、期待どおり（ok）か、記録のみ（recorded）で、期待に外れた行は無い。同じ版で、embedded-link-check（47376410453）、windows（47376415290）、kernel-no-std（47376424062）も通った。Windows では `check.py` を流していない（未測）。

| 対照 | 案 b | 案 a |
|:--|:--|:--|
| host with deadlines, ask | Linux：with_deadlines selected, deadline fired<br>macOS：with_deadlines selected, deadline fired | Linux：with_deadlines selected, deadline fired<br>macOS：with_deadlines selected, deadline fired |
| host only, no blocking-api | Linux：host_only selected<br>macOS：host_only selected | Linux：host_only selected<br>macOS：host_only selected |
| control (i) deadline symbol missing | Linux：missing symbol<br>macOS：missing symbol | Linux：missing symbol<br>macOS：missing symbol |
| control (ii) host-only and deadline macros mixed | Linux：with_deadlines selected, deadline fired<br>macOS：with_deadlines selected, deadline fired | Linux：with_deadlines selected, deadline fired<br>macOS：with_deadlines selected, deadline fired |
| control (ii) mixed, host A's object taken first | Linux：duplicate symbol<br>macOS：with_deadlines selected, deadline fired | Linux：duplicate symbol<br>macOS：with_deadlines selected, deadline fired |
| control (ii) mixed, host A defined in the binary | Linux：duplicate symbol<br>macOS：host_only selected, marker mismatch panic | Linux：duplicate symbol<br>macOS：host_only selected, marker mismatch panic |
| control (iii) blocking-api on, ask never called | Linux：host_only selected（記録のみ）<br>macOS：host_only selected（記録のみ） | Linux：host_only selected（記録のみ）<br>macOS：host_only selected（記録のみ） |
| old host (v0_0_0, before A2) and host with deadlines | Linux：duplicate symbol（記録のみ）<br>macOS：with_deadlines selected, deadline fired（記録のみ） | Linux：with_deadlines selected, deadline fired<br>macOS：with_deadlines selected, deadline fired |
| old host's object taken first, and host with deadlines | Linux：duplicate symbol（記録のみ）<br>macOS：old selected, deadline fired（記録のみ） | Linux：with_deadlines selected, deadline fired<br>macOS：with_deadlines selected, deadline fired |
| old host alone, new kernel, no ask | Linux：old selected<br>macOS：old selected | Linux：missing symbol<br>macOS：missing symbol |
| port version mismatch (host with deadlines on port 0.99.0) | Linux：missing symbol<br>macOS：missing symbol | Linux：missing symbol<br>macOS：missing symbol |

読み：
- Linux（rust-lld）は、host の記号が2つあると、debug でも release でも重複のリンクの誤りにする。黙って片方を選ぶことは無かった。macOS は黙って片方を選ぶ。
- 案 b の「A2 の前の host を先に取らせる」行は、macOS で古い host が選ばれ、B の期限の時計が撃たれた（印の比べは働かない）。黙った混在で、案 a と案 b が分かれる唯一の行である。Linux では重複のリンクの誤りになった。
- (iii)：`blocking-api` を有効にして期限つきの ask を呼ばないと、Linux と macOS の両方で、期限の記号なしにリンクして host だけで動いた。fixture の kernel での結果で、本物の kernel の crate では S10-3 で測り直す。
- (i)：期限の記号が欠けると、両方の OS と profile で、`__fraktor_actor_port_deadline_timer_v0_0_0`（案 a は `_v0_1_0`）を名指すリンクの誤りになった。

## 補足7（オーナー確認）：案 a を本物にし、期限の host を必須にする

ブランチ `j5ik2o/issue-950-s10-3-a2`、元は運用担当のコミット a09352200。この回のコミット：f9fdb198c（port を案 a に）、e7e45b1e0（系の開始で期限の時計を読む）、b06c9fdd1（対照の作り直し）、4d5d344df（Windows のジョブ）、5869103f3（印の探りの陽性の対照）。ローカルの実測は macOS（Darwin arm64）だけで、Linux と Windows は CI 待ちである。指示は「補足6 に節を足す」だったが、補足6 の §21 が構成の表で終わる形を保つため、この回の節は補足7 に分けた（§21 は書き換えた）。

### 23. この回の変更

- port（f9fdb198c）：案 b を外して案 a にした。host の記号は `__fraktor_actor_port_execution_host_v0_1_0` で、`(&'static u8, &'static dyn ExecutionHost)`（呼び出しの印と host）を返す。期限の記号は `__fraktor_actor_port_deadline_timer_v0_1_0` で、印と時計の組を返す。印の3つ目の記号は消した。port の版を 0.0.0 から 0.1.0 に上げ、port を名指す Cargo.lock 7つ（ルート、`tools/embedded-link-check`、`tools/execution-host-link-check`、その `single-definer`、`tools/kernel-source-tests`、`tools/no-std-reentry-verify`、`tools/no-test-support-verify`）の版を書き換えた（パスの依存なので、変わるのは版の1行と依存の名前だけ）。`deadline/` の lock は b06c9fdd1 で作り直した。
- kernel（e7e45b1e0）：`ActorSystem::start`（公開のどの構築子も通る、ただ1つの開始の口）の頭で、cfg `fraktor_blocking_api` のとき `fraktor_actor_port::deadline_timer()` を1回呼ぶ。期限の host の無いバイナリは、ask を呼ばなくてもリンクできず、提供元の違いは系の開始の時点で panic で分かる。
- 対照（b06c9fdd1）：fixture の port `deadline/port-v0-1-0` を消し、案 a は本物の port で組む。比べる案 c を `deadline/port-record`（0.2.0）として足した（§26）。fixture の kernel に `start()`（`ActorSystem::start` に当たる）を足し、選ばなかった仕組みを `start-reference-*` のつまみで替えられるようにした。`marker-probe-a`、`marker-probe-b` と `marker_probe` で、印の static がまとめられるかを測る。
- check.py：`--only deadline`、`--profiles`、`--label` を足した。Windows では `.exe` を付け、`nm` を使わない（記号の数と目的のファイルの検査は飛ばし、行に「nm skipped on Windows」と書く）。MSVC の `LNK2019`（unresolved external symbol）と `LNK2005`（already defined in）を、欠落と重複として読む。
- CI（4d5d344df）：このブランチだけのジョブ `execution-host-link-check-windows` を足した（workflow_dispatch の値 `execution-host-link-check-windows` のときだけ動く。既存の `windows` のジョブは変えていない）。

### 24. 期限の host を必須にする仕組み（対照 (iii)）

「CI 待ち」とした欄の結果は §28 にある。

`blocking-api` ありで期限の host が無く、ask を呼ばないバイナリ（`no_ask`、host only）。fixture の kernel の `start()` の中身だけを替えて測った（4d5d344df、macOS）。

| 仕組み | macOS debug | macOS release | Linux（rust-lld、`--gc-sections`） | Windows（MSVC） | 扱い |
|:--|:--|:--|:--|:--|:--|
| 参照なし（前の回の kernel） | リンクし、host only で動いた | 同じ | リンクした（§22） | CI 待ち | 記録だけの行 |
| `#[used]` の static に accessor の番地を持たせる | 期限の記号の名前つきの欠落 | 同じ | CI 待ち | CI 待ち | 記録だけの行（選ばない） |
| 系の開始で `black_box` を通して accessor の番地を取る（呼ばない） | 期限の記号の名前つきの欠落 | 同じ | CI 待ち | CI 待ち | 記録だけの行（選ばない） |
| **系の開始で `deadline_timer()` を1回呼ぶ（選んだ形）** | **期限の記号の名前つきの欠落** | **同じ** | CI 待ち（期待：欠落） | CI 待ち（期待：欠落） | 期待どおりを確かめる行（`control (iii)`、外れると失敗） |

選んだ理由：

- 呼び出しは、必ず走るコード（系の開始）からの参照なので、リンカのどの不要な部分の削り（`--gc-sections`、`-dead_strip`、`/OPT:REF`）でも消えない。`#[used]` は、static が目的のファイルに残ることをコンパイラに約束させるだけで、その目的のファイルがリンクに取り込まれることも、リンカがその節を残すことも保証しない（stable で選べるのは `#[used]` だけで、リンカにまで残させる `#[used(linker)]` は nightly だけである。Linux で `--gc-sections` が節を残すかは CI 待ち）。`black_box` の番地は呼び出しと同じく必ず走るコードからの参照だが、印の比べをしない。
- 呼べば、印の比べ（`deadline_timer` の中）も系の開始で走る。提供元が2つ混ざった macOS のバイナリは、ask を待たずに最初の系の開始で panic する（ちょうど1つの提供元の方針を、実行の最初に確かめる）。
- 代価：系を作るたびに、extern の関数の呼び出しが2つと比べが1つ増える。no_std と `blocking-api` の無い組み立てには入らない（cfg の下）。

### 25. 本物の crate の対照と試験（案 a、4d5d344df、macOS）

| 対照 | 試験・確かめ | 結果 |
|:--|:--|:--|
| 系を誰も回さなくても、watcher に期限の時刻に通知が出る | `adaptor::ask_future::tests::a_watcher_gets_its_notice_at_the_deadline_without_a_drive`（S8） | ok |
| ClocklessBoundary の系が、boundary の時計を読まずに実時間で通知を受ける | `adaptor::ask_future::tests::a_clockless_system_gets_the_notice_in_real_time_without_reading_its_clock`（S8） | ok |
| 止まった watcher が、別の ask の期限を遅らせない | `adaptor::ask_future::tests::a_blocked_ask_watcher_does_not_delay_another_ask_deadline`（S8）と、adaptor-std の `deadline::tests::a_delivery_runs_off_the_timer_thread_and_a_blocked_one_does_not_delay_the_next_deadline` | ok、ok |
| 返信と期限の競合、取り消し、時計の範囲を越える期限 | `a_reply_racing_the_deadline_gives_the_watcher_one_notice`、`a_reply_before_a_long_deadline_gives_one_notice_and_cancels_the_deadline`、`a_deadline_beyond_the_clock_s_range_gives_no_notice_until_the_reply` | ok |
| 取り消しと実行の排他 | adaptor-std の `deadline::tests::a_cancel_before_the_deadline_stops_the_job`、`a_job_that_ran_cannot_be_cancelled_afterwards` | ok |
| 1回の呼び出しの時計の印が host の印と一致する | port の `deadline::tests::one_invocation_links_a_timer_whose_marker_matches_the_host` | ok |
| 記号の名前が port の版を持つ | port の `host::tests::the_link_name_carries_the_crate_version`、`deadline::tests::the_deadline_link_name_carries_the_crate_version` | ok |
| std の組み立て | `cargo check -p fraktor-actor`、上の試験、結合試験6つ | ok |
| no_std の組み立て | `cargo check -p fraktor-actor --no-default-features`（ホストと thumbv7em）、`cargo check -p fraktor-actor-port --target thumbv7em-none-eabihf`、check.py の no_std と thumbv7em の行 | ok（`blocking-api` の cfg を付けた thumbv7em の check は CI 待ち） |
| 既存の自前の host（1つの引数のマクロ）が、`blocking-api` なしで動く | バンドルの no_std の noop の host（`define_execution_host!(NoopExecutionHost)`）：check.py の no_std と thumbv7em の行。`tools/kernel-test-host`（`define_execution_host!(KernelTestHost)`）：CI の kernel-no-std のジョブ（CI 待ち）。fixture の「host only, no blocking-api」の行 | ok（kernel-test-host は CI 待ち） |
| `blocking-api` ありで ask を呼ばない、期限の host を必須にできるか | 本物のバンドルは std のとき必ず期限の host を定めるので、欠けた構成は repo の中で組めない。本物の kernel の `ActorSystem::start` の参照は、std のすべての試験（系を作るたびに `deadline_timer()` を呼び、印を比べる）で通った。リンクの誤りになることは fixture の `control (iii)` の行（§24） | ok。本物の kernel の crate での欠けた構成は S10-3 で測る（未測） |

| SHA | 開始 | 時間 | 終了値 | コマンド | 結果 |
|:--|:--|:--|:--|:--|:--|
| 4d5d344df | 2026-12-05T01:55:12+0900 | 0s | 0 | `cargo test -j 4 -p fraktor-actor --lib adaptor::ask` | 15 passed、2 ignored（quint） |
| 4d5d344df | 01:55:12 | 1s | 0 | `cargo test -j 4 -p fraktor-actor --lib pattern` | 8 passed、1 ignored |
| 4d5d344df | 01:55:13 | 0s | 0 | `cargo test -j 4 -p fraktor-actor-adaptor-std --lib` | 88 passed（`deadline` の3本を含む） |
| 4d5d344df | 01:55:13 | 0s | 0 | `cargo test -j 4 -p fraktor-actor-port --lib` | 56 passed（印の記号の名前の試験を消したので1本減った） |
| 4d5d344df | 01:55:18〜01:55:21 | 0〜2s | 0 | `--test` の `actor_selection_ask_spec`、`actor_status_ask_spec`、`cross_system_death_watch_test`、`identify_auto_receive_test`、`actor_system_spec`、`ask_type_names` | 12、11、10、11、15、3 passed |
| 4d5d344df | 01:55:22 | 1s | 0 | `cargo check -j 4 -p fraktor-actor` | 通った |
| 4d5d344df | 01:55:23 | 1s | 0 | `cargo check -j 4 -p fraktor-actor --no-default-features` | 通った |
| 4d5d344df | 01:55:25 | 0s | 0 | 同上 `--target thumbv7em-none-eabihf` | 通った |
| 4d5d344df | 01:55:25 | 0s | 0 | `cargo check -j 4 -p fraktor-actor-port --target thumbv7em-none-eabihf` | 通った |
| 4d5d344df | 01:55:25 | 0s | 0 | `cargo clippy -j 4 -p fraktor-actor-port -p fraktor-actor-adaptor-std -p fraktor-actor --all-targets -- -D warnings` | 通った |
| 4d5d344df | 01:55:25 | 2s | 0 | `cargo fmt --check` | 通った |
| 4d5d344df | 01:55:27 | 0〜1s | 0 | syn-check（`crates/fraktor-actor-port`、`crates/fraktor-actor-adaptor-std`、`crates/fraktor-actor`） | 違反 0、抑制 0 |
| 5869103f3 | 02:02:30 | 0s | 0 | `python3 tools/execution-host-link-check/check_test.py` | 27 passed |
| 5869103f3 | 02:02:30 | 20s | 0 | `python3 tools/execution-host-link-check/check.py` | 100 行、unexpected 0、記録だけ 8（期限の行のうち） |

- 時間が 0s の行は、前のビルドが温まっていたため。5869103f3 は、4d5d344df に対照の探りと CI の段の変更を足しただけで、crate の中身は同じである。
- 系の開始の参照は、std のすべての系の構築に入る。ローカルで流したのは、上の ask の2つの絞り込み、adaptor-std と port の単体試験、結合試験6つだけである。ワークスペースの全試験は CI の `check` のジョブで流す（CI 待ち）。

### 26. 案 c（1つの登録の記録）と、印のまとめの探り

「CI 待ち」とした欄の結果は §28 にある。

§22 の案 b の行（macOS で A2 の前の host を先に取らせると、host と時計が別の提供元から黙って組み合わさった）が、オーナーの要件3の条件に当たるので、案 c を fixture で作り、同じ行を流した。

- 案 c の形：`define_execution_host!(Host)` は host だけの記号 `__fraktor_actor_port_execution_host_v0_2_0` を定める。`define_execution_host!(Host, deadlines)` はそれに加えて、host と時計の組を1つの値で返す記録の記号 `__fraktor_actor_port_execution_host_with_deadlines_v0_2_0` を定める。port の feature `deadlines`（kernel の `blocking-api` が有効にする）のとき、port は host も時計も記録の記号から読み、host だけの記号を読まない。印は無い。
- 結果（macOS、debug と release で同じ）：

| 行 | 案 a（本物） | 案 c（記録） |
|:--|:--|:--|
| host with deadlines, ask | B、期限が来た | B、期限が来た |
| host only, no blocking-api | host only。どの rlib も期限の記号を参照しない | 同じ（記録の記号を参照しない） |
| (i) 期限の記号の欠落 | `…deadline_timer_v0_1_0` の欠落 | `…execution_host_with_deadlines_v0_2_0` の欠落 |
| (ii) 混在（ライブラリどうし） | B、期限が来た | B、期限が来た |
| (ii) A の目的のファイルを先に取らせる | B、期限が来た | B、期限が来た |
| (ii) A を利用側のバイナリで定める | A、系の開始で印の比べが panic | B、期限が来た（A の host は使われない） |
| (iii) blocking-api あり、ask を呼ばない | 期限の記号の欠落 | 記録の記号の欠落 |
| A2 の前の host と B | B、期限が来た | B、期限が来た |
| A2 の前の host を先に取らせる | B、期限が来た | B、期限が来た |
| A2 の前の host だけ | `…execution_host_v0_1_0` の欠落 | `…execution_host_v0_2_0` の欠落 |
| port の版の不一致 | 欠落 | 欠落 |

- 印のまとめの探り（`deadline: marker probe`）：2つの crate の `static PROVIDER: u8 = 0;` の番地と、陽性の対照として、同じ中身の関数 `twin` 2つの番地を比べる。関数がまとめられていれば、まとめ（ICF）が効いていたと分かり、そのとき印が別の番地なら、まとめは印を分けたままにしたと言える。関数もまとめられていなければ、印については何も言えない（未測）。
  - macOS（ld64）：debug と release とも、印も関数も別の番地だった（`markers distinct, functions distinct`）。まとめが効いていないので、印については未測。
  - Linux、Windows（debug、release、`/OPT:ICF` を明示した debug と release）：CI 待ち。rustc は MSVC の最適化の組み立てに自分で `/OPT:REF,ICF` を渡し、最適化しない組み立てには `/OPT:REF,NOICF` を渡す、と記憶している（未確かめ）。そうなら、明示の段で意味が変わるのは debug の行で、陽性の対照がその違いを示す。
  - まとめられた場合、案 a の印の比べは混在を見逃すが、案 c は影響を受けない。
  - Linux と Windows の混在の行がどれも重複のリンクの誤りになるなら、印の比べが実際に走るのは macOS だけで、まとめの問題はこの探りでしか確かめられない。
- 案 c の代価：port に feature（`deadlines`）が要り、kernel の `blocking-api` がそれを有効にする。host だけの記号と記録の記号の2つを、期限つきの host が両方定める。`blocking-api` の kernel は host だけの記号を読まないので、利用者の自前の host（1つの引数のマクロ）がバンドルと並ぶと、黙って使われない（案 a では macOS で panic、Linux で重複の誤り）。

### 27. ブランチの CI で流すジョブと、出るはずのもの（a1255b9db 以降の head）

オーナーに頼むのは `all` と `execution-host-link-check-windows` の2つの run である（Windows のジョブは `all` に入らない）。

| workflow_dispatch の値 | 何が動くか | 出るはずのもの |
|:--|:--|:--|
| `all` のうち `execution-host-link-check` | ubuntu と macOS で、`check.py` の全行（既存の行、single-definer、期限の行 52） | unexpected 0。Linux の `control (iii)` は案 a、案 c とも欠落（選んだ仕組み）。選ばなかった仕組みの3行は記録だけで、Linux の `#[used]` の行が欠落になるかリンクするかを記録する。(ii) は Linux で重複の誤りか B。marker probe の Linux の結果を記録する |
| `all` のうち `check` | ワークスペースの全試験、clippy、fmt、`blocking-api` の cfg を付けた thumbv7em の check | port の 0.1.0 と系の開始の参照で、全試験が通る |
| `all` のうち `kernel-no-std` | `tools/kernel-source-tests`（手で書き換えた lock）で、kernel のソースを `tools/kernel-test-host`（1つの引数のマクロ）で std 無しで試験 | 通る（`blocking-api` なしなので期限の記号を参照しない） |
| `all` のうち `embedded-link-check` | `tools/embedded-link-check`（手で書き換えた lock）で、本物のバンドルを no_std で thumbv7em にリンク | 通る。名前の変わった host の記号での、本物の no_std のリンクはここだけ |
| `all` のうち `no-std-reentry` と、`check` の no-test-support verify | `tools/no-std-reentry-verify`、`tools/no-test-support-verify`（手で書き換えた lock、`--locked`） | 通る |
| `all` のうち `windows` | 既存の Windows のジョブ（変えていない） | 通る |
| `execution-host-link-check-windows` | windows-latest（MSVC）で、`check_test.py`、`check.py --only deadline` を debug と release、さらに pwsh から `RUSTFLAGS=-C link-arg=/OPT:ICF` で debug と release（行の OS の欄は `Windows OPT-ICF`、表の頭に RUSTFLAGS を出す） | 各行に、選ばれた提供元と結果（期限が来た、印の比べの panic、欠落、重複）が出る。`nm` の検査は飛ばす。marker probe が `functions folded` のときだけ印の結果に意味がある。(ii) で A が選ばれたのに panic しない行が出れば失敗になる |

### 28. ブランチの CI の結果（9dc01afc2・7597cd763）

- Linux：run 47382915711 の execution-host-link-check（ubuntu-latest、ジョブ 145215517563）、9dc01afc2。
- macOS：run 47386725186 の execution-host-link-check（macos-latest、ジョブ 145228914431）、7597cd763。47382915711 の macOS は runner が付かずに取り消され、これが1回の流し直しである。
- Windows（MSVC）：run 47382922790 の execution-host-link-check-windows（windows-latest、ジョブ 145215539056）、9dc01afc2。debug と release、さらに `RUSTFLAGS=-C link-arg=/OPT:ICF` で debug と release（行の OS の欄は `Windows OPT-ICF`）。
- 期限の行は 4 つの組み立て × 26 行 × debug と release の 208 行で、どれも ok か記録だけ、期待に外れた行は 0 である。debug と release は、Windows の marker probe を除いて同じ結果だったので、下の表は1つにまとめ、違うところだけ分けて書く。
- 同じ run の `check` のジョブは、aislop（`tools/execution-host-link-check/check.py` が 400 行を越える file-too-large）で止まった。check.py は 6ebdd10cb で4つのファイルに分けた。ワークスペースの全試験、clippy、`blocking-api` の cfg を付けた thumbv7em の check は、このジョブが止まったので未測で、次の run で流す。

| 行 | Linux（rust-lld） | macOS（ld64） | Windows（MSVC） | Windows（MSVC、`/OPT:ICF`） |
|:--|:--|:--|:--|:--|
| deadline: marker probe, two `static PROVIDER: u8 = 0` of two crates | markers distinct, functions distinct（記録だけ） | markers distinct, functions distinct（記録だけ） | debug：markers distinct, functions distinct<br>release：markers distinct, functions folded（記録だけ） | markers distinct, functions folded（記録だけ） |
| deadline (a): host with deadlines, ask | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired |
| deadline (a): host only, no blocking-api | host_only selected | host_only selected | host_only selected | host_only selected |
| deadline (a): control (i) deadline symbol missing | missing symbol | missing symbol | missing symbol | missing symbol |
| deadline (a): control (ii) host-only and deadline macros mixed | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired |
| deadline (a): control (ii) mixed, host A's object taken first | duplicate symbol | with_deadlines selected, deadline fired | duplicate symbol | duplicate symbol |
| deadline (a): control (ii) mixed, host A defined in the binary | duplicate symbol | host_only selected, marker mismatch panic | duplicate symbol | duplicate symbol |
| deadline (a): control (iii) blocking-api on, ask never called | missing symbol | missing symbol | missing symbol | missing symbol |
| deadline (a): old host (v0_0_0, before A2) and host with deadlines | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired |
| deadline (a): old host's object taken first, and host with deadlines | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired |
| deadline (a): old host alone, new kernel, no ask | missing symbol | missing symbol | missing symbol | missing symbol |
| deadline (a): port version mismatch (host with deadlines on port 0.99.0) | missing symbol | missing symbol | missing symbol | missing symbol |
| deadline (a): control (iii) mechanism not chosen: no reference at the start | host_only selected（記録だけ） | host_only selected（記録だけ） | missing symbol（記録だけ） | missing symbol（記録だけ） |
| deadline (a): control (iii) mechanism not chosen: a #[used] static holding the accessor | missing symbol（記録だけ） | missing symbol（記録だけ） | missing symbol（記録だけ） | missing symbol（記録だけ） |
| deadline (a): control (iii) mechanism not chosen: the accessor's address through black_box | missing symbol（記録だけ） | missing symbol（記録だけ） | missing symbol（記録だけ） | missing symbol（記録だけ） |
| deadline (c): host with deadlines, ask | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired |
| deadline (c): host only, no blocking-api | host_only selected | host_only selected | host_only selected | host_only selected |
| deadline (c): control (i) deadline symbol missing | missing symbol | missing symbol | missing symbol | missing symbol |
| deadline (c): control (ii) host-only and deadline macros mixed | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired |
| deadline (c): control (ii) mixed, host A's object taken first | duplicate symbol | with_deadlines selected, deadline fired | duplicate symbol | duplicate symbol |
| deadline (c): control (ii) mixed, host A defined in the binary | duplicate symbol | with_deadlines selected, deadline fired | duplicate symbol | duplicate symbol |
| deadline (c): control (iii) blocking-api on, ask never called | missing symbol | missing symbol | missing symbol | missing symbol |
| deadline (c): old host (v0_0_0, before A2) and host with deadlines | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired |
| deadline (c): old host's object taken first, and host with deadlines | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired | with_deadlines selected, deadline fired |
| deadline (c): old host alone, new kernel, no ask | missing symbol | missing symbol | missing symbol | missing symbol |
| deadline (c): port version mismatch (host with deadlines on port 0.99.0) | missing symbol | missing symbol | missing symbol | missing symbol |

読み：

- 重複の扱い：Linux（rust-lld）と MSVC は、2つの提供元の目的のファイルがどちらもリンクに取り込まれると（A の目的のファイルを先に取らせる、A を利用側のバイナリで定める）、host の記号の重複でリンクの誤りにした。macOS（ld64）だけが黙って片方を選んだ（A をバイナリで定めると A を選び、案 a では系の開始で印の比べが panic した）。どちらも rlib で、何も A の目的のファイルを取り込ませない構成（「host-only and deadline macros mixed」）では、3つの OS とも A の目的のファイルを取り込まず、B が選ばれた。これは混在ではない。
- 版の混在：案 a では、A2 の前の host を先に取らせても、3つの OS とも新しい host が選ばれ、期限が来た。古い host だけでは、`…execution_host_v0_1_0` の名前つきの欠落になった。
- 対照 (iii)（`blocking-api` あり、期限の host なし、ask を呼ばない）：選んだ仕組み（系の開始で `deadline_timer()` を呼ぶ）は、3つの OS とも、期限の記号の名前つきのリンクの誤りになった。選ばなかった仕組みのうち、「参照なし」は Linux と macOS ではリンクして host only で動いたが、Windows（MSVC）では欠落のリンクの誤りになった。MSVC は、使われない関数の中の未解決の参照も誤りにする。`#[used]` の static と `black_box` の番地は、3つの OS とも欠落になった。
- marker probe：Linux と macOS は、印も関数も別の番地だった（まとめが効いていないので、印については何も言えない）。MSVC の debug（`/OPT:ICF` なし）も同じ。MSVC の release と、`/OPT:ICF` を明示した debug と release では、同じ中身の関数2つがまとめられたが、2つの `static PROVIDER: u8 = 0` は別の番地のままだった。ICF は印をまとめなかった。release で明示なしでもまとめが効いたことは、rustc が最適化の組み立てに `/OPT:REF,ICF` を渡すという §26 の記憶と合う。
- 印の比べが実際に走った（A が選ばれた）のは macOS だけである。Linux と Windows では、混在はどれもリンクの誤りで止まった。
