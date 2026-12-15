# 設計：#714 decider と再起動のフックが受け取る原因の値

[English](./issue-714-failure-cause.md) | 日本語

[Issue #714](https://github.com/fraktor-io/fraktor-rs/issues/714) の設計である。Pekko v2.0.0 の `Decider` が受け取る `Throwable` と、`Actor.preRestart(reason, message)`・`Actor.postRestart(reason)` の `reason` を、Rust でどう表すかを決める。前の担当の試作（ブランチ `proto/issue-714-a`）の設計案を、今の main に合わせて書き直した。

固定した版：

- fraktor-rs：main `89827d88e`（crate 分割の後。監督は `crates/fraktor-actor-kernel` にある。#1150 の `FailureKind::NonException` を含む）
- Pekko：`v2.0.0`（`9fbd2283b1cf701c90a1223bf621942c191db61f`）

結論を先に書く。原因の値を表す公開の型 `FailureCause` を `kernel::supervision` に足し、原典と一対一の口にする（オーナー裁定、2026-12-05）。`Decider` を `Fn(&ActorRef, &FailureCause) -> Directive` に、`Actor::post_restart` に `reason: &FailureCause` を足し、`Actor::pre_restart` の `reason` を `&FailureCause` にする。すべての crate が 0.x で `publish = false` なので、既存の公開シグネチャを変え、呼び出し元は置き換えの道具で一度に移す。PR は 2 本に分ける。1 本目が `FailureCause` と `Decider`、2 本目が `post_restart` と `pre_restart` である。

## 1. 原典

| 原典の面 | 定義（v2.0.0） | 受け取るもの |
|:---|:---|:---|
| `type Decider = PartialFunction[Throwable, Directive]` | `actor/FaultHandling.scala:251` | 子が投げた `Throwable`。`sender()` は失敗した子 |
| `SupervisorStrategy.handleFailure` | 同 `:365-389` | `decider.applyOrElse(cause, escalateDefault)` |
| `ActorCell.handleFailure` | `dungeon/FaultHandling.scala:305-316` | Escalate なら `throw f.cause`。上の親は同じ値を受け取る |
| `handleInvokeFailure` | 同 `:215-233` | `Failed(self, t, uid)` を親へ送る。decider が投げた値は、その親自身の失敗になる |
| `faultRecreate`・`finishRecreate` | 同 `:91-118`、`:278-302` | `preRestart(cause, message)`、`postRestart(cause)`、生き残りの子の `restart(cause)`。`finishRecreate` の失敗は `PostRestartException(self, e, cause)` |
| `Actor.preRestart(reason: Throwable, message: Option[Any])` | `Actor.scala:627` | 再起動の原因と、失敗したときのメッセージ |
| `Actor.postRestart(reason: Throwable)` | `Actor.scala:645` | 再起動の原因。既定は `preStart()` |
| `ActorInitializationException(actor, message, cause)` | `Actor.scala:198-213` | 初期化の失敗の包み |
| `PostRestartException(actor, cause, originalCause)` | `Actor.scala:247-252` | 再起動の中の失敗。元の原因を持つ |
| `ActorKilledException`、`DeathPactException(dead)` | `Actor.scala:177`、`:282` | `Kill` と、処理されなかった `Terminated` |

原典のテストが原因の値をどう使うかは、#202 の子（#721、#724、#725）と SupervisorHierarchySpec が前提にする。`PostRestartException(_, f: Failure, _)` から中の値を取り出す（SupervisorHierarchySpec L219-245）、`postRestart(reason)` が `reason.getMessage` を送る（SupervisorSpec L65-67）、decider が受け取った値の `getCause` を比べる（SupervisorSpec L518-546）などである。

## 2. fraktor の今（main `89827d88e`）

- `Decider` は `dyn Fn(&ActorRef, FailureKind) -> Directive + Send + Sync`（`supervisor_strategy.rs`）。値は渡らない。
- `Actor::pre_restart(context, reason: &(dyn Any + Send), message)` の `reason` には `Logging::Error` の事象が入る（`executor_value.rs` の `fault_recreate` と `failure_reason`）。
- `Actor::post_restart(context)` は原因を受け取らない。
- 内部の `Failure`（`dispatch/system_message.rs`）は、区分、原因の名前、文言、値（`Option<ErrorCause>`）、初期化の失敗の出どころ、再起動の失敗の元の原因（`restart_cause`）を持つ。`Recreate` は `RestartCause` を運び、文言の `CauseMessage` に原因の鎖を持つ。すべて `pub(crate)`。
- 値の入れ物 `ErrorCause`（`pub(crate)`）は、`&str` と `String` を `Arc<dyn Any + Send + Sync>` で共有し、ほかの値を 1 つの欄に入れて読む側が借りる。借りられている間の読みは `CauseReadBusy` を返す（#401）。

呼び出し元の数（`grep` で数えた。すべてこの workspace の中にある）：

| 口 | 数 | 置き場所 |
|:---|---:|:---|
| `with_decider(` | 161 | kernel の src 12・actor の tests 27・testkit の tests 3 ファイル |
| `fn post_restart(` | 95 | kernel の src 12・actor の tests 25・testkit 4 ファイル |
| `fn pre_restart(` | 81 | kernel の src 12・actor の tests 23・testkit 1 ファイル |

`pre_restart` の `reason` を読む実装は `actor_system_spec.rs` の 1 件だけで、`&str` への downcast は今も当たらない（事象が入っているため）。

## 3. 値の型：`FailureCause`

`crates/fraktor-actor-kernel/src/kernel/supervision/failure_cause.rs` に置き、`kernel::supervision::FailureCause` で公開する。

```rust
#[derive(Clone)]
pub struct FailureCause { chain: Arc<Vec<CauseLink>>, at: usize }

impl FailureCause {
  pub fn kind(&self) -> FailureKind;                       // defaultDecider の分類
  pub fn message(&self) -> &str;                           // Throwable.getMessage
  pub fn is<T: Any>(&self) -> bool;                        // case _: T
  pub fn with_ref<T: Any, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy>;
  pub fn cause(&self) -> Option<&FailureCause>;            // 包みの getCause
  pub fn original_cause(&self) -> Option<FailureCause>;    // PostRestartException.originalCause
  pub fn actor_path(&self) -> Option<&ActorPath>;          // 包みの getActor
}
```

作る関数（`thrown`、`from_chain`、`CauseLink`）は `pub(crate)` にする。原典でも `ActorInitializationException` と `PostRestartException` の構築は `private[pekko]` で、利用者は自分の値を投げるだけである。

決めた理由：

1. **原典の包みを型の階層でなく、区分と読み口で写す。** Scala の `case _: ActorInitializationException` は下位の型（`PostRestartException`）にも当たる。Rust には下位の型が無い。fraktor はすでに `FailureKind` でこの分類を公開しており、既定の decider もこれで判断する。包みを別の公開の型にすると、同じ分類を二重に持つことになる。`kind()` は `NonException` を含む `FailureKind` をそのまま返す。
2. **値の入れ物は `ErrorCause` を使い回す。** panic の値は `Box<dyn Any + Send>` で `Sync` を約束しないので、`Arc<dyn Any + Send + Sync>` には入らない。`with_ref` は `Logging::Error::with_cause_ref` と同じ約束にし、同じ値の読み方が 2 通りにならないようにする。
3. **値の同一性を保つ。** 原典は escalate でも `Recreate` でも同じ `Throwable` を渡す。`ErrorCause` は中で `Arc` を持つので、`Failure` の複製、escalate で上の親が受け取る値、`Recreate` が運ぶ値は、すべて同じ値を指す。
4. **`Kill` も値を持つ。** `DeathPact` の失敗はすでに `DeathPactException` の値を持つ。`Kill` の失敗は値を持たないので、`FailureCause` を作るときに `ActorKilledException` を入れ、`is::<ActorKilledException>()` で原典の `case _: ActorKilledException` と同じ判定ができるようにする。publish する事象は変えない。
5. **値を読めないことがある時点。** 実行器は原典の `handleFailure` と同じく、decider を呼んでから失敗を publish する（`handle_failed` の `choose_decision` の後に `log_supervision_failure`）。decider が読むときには、その値はまだ誰にも貸されていない。再起動のフックは publish の後に走るので、別のスレッドの event sink が同じ値をその瞬間に借りていれば `CauseReadBusy` になりうる。原典の `Throwable` はいつでも読めるので、これは Rust で `Sync` でない値を共有するための差である。今の単一スレッドの実行器では重ならない。

6. **原因の鎖を平たく持つ。** 再起動の失敗の原因（`PostRestartException.originalCause`）は入れ子になり、`PostRestart` を Restart し続ける decider の下では、失敗のたびに 1 つ長くなる。入れ子の値を型の入れ子で持つと、作るときと捨てるときにその長さだけ再帰する。`FailureCause` は鎖を `Vec<CauseLink>` で 1 つの `Arc` に並べて持ち、自分の位置を添字で指す。`original_cause()` は同じ鎖の次の位置を指す値を返す（参照でなく値を返すのはこのため）。作るのも捨てるのもループで、深さによらずスタックを使わない。
7. **入れ子の包みは自分の actor を指す。** `RestartCause` の包みのパスの欄（`actor_path`。初期化の失敗では元の actor、再起動の失敗では再起動に失敗した actor）に、再起動に失敗した actor のパスも入れる。子の再起動の失敗を親が Escalate し、親の再起動もまた失敗したとき、内側の包みの `actor_path()` と文言は子を指す。

`FailureCause` には `PartialEq` を付けない。原典の `Throwable` の比較は既定で同一性であり、値の比較は `with_ref` で行う。

no_std：`FailureCause` は `crate::kernel::sync::Arc` と `alloc::string::String` と `ErrorCause` だけを使う。どれも今の kernel が `no_std` で使っている。

## 4. 口の変更

| 口 | 変更 | 移し方 |
|:---|:---|:---|
| `Decider`、`with_decider`、`default_decider` | 2 つ目の引数を `&FailureCause` に | 区分で判断する本体は `cause.kind()` を読む。`default_decider` にはそのまま渡す |
| `Actor::post_restart` | `reason: &FailureCause` を足す（PR 2） | 引数を 1 つ足す。既定は今までどおり `pre_start` を呼ぶ |
| `Actor::pre_restart` | `reason` を `&FailureCause` に（PR 2） | 型を書き換える。`reason` を読む実装は `message()` か `with_ref` を使う |

置き換えは道具で行う（PR の本文に手順を書く）。名前の付いた 2 つ目の引数を持つ decider は、本体の中の値としての使い方を `cause.kind()` に書き換え、`default_decider` への受け渡しはそのまま残す。`FailureKind` を引数に取っていた関数は `&FailureCause` を取る。

kernel の外の試験は `FailureCause` を作れない（作る関数は `pub(crate)`）。区分ごとの既定の判断を直接確かめていた `death_pact_spec.rs` の r1 の 5 つの比較は、kernel の `supervisor_strategy_test.rs` に移した。

## 5. 実行器の変更

- `choose_decision` は `&Failure` を受け取り、`FailureCause` を 1 度だけ作って `decide_catching` に渡す。
- `Failure` から `FailureCause` を作る関数（`failure_cause`）と、`RestartCause` の鎖から元の原因を作る関数（`restart_cause_value`）を `executor_value.rs` に置く。包みの文言は、今 publish している文言（`initialization_cause_message`、`post_restart_cause_message`）と同じにする。
- 監督の判断の順、system message の順、publish する事象は変えない。
- PR 2 で、`RestartCause` から `FailureCause` を作り、`pre_restart` と `post_restart` に渡す。

## 6. MBT

新しい仕様 `crates/fraktor-actor/specs/failure_cause.qnt` を原典だけから書いた。祖父 g、子を保つ `preRestart` を持つ親 p、子 c の 3 つで、原因を「区分、値の番号、包む元の原因の番号」で表す。

- 不変条件：再起動のフックが見る原因は、どれかの decider が答えた原因である（`hooksSeeDecidedCauses`）。`PostRestart` の失敗は、c が通った再起動の原因を包む（`postRestartWrapsADecidedCause`）。
- 壊した版：`KindOnly`（decider が区分しか読めない。今の main の形）、`PostRestartWithoutCause`（`postRestart` が原因を受け取らない。今の main の形）、`DropsOriginal`（`PostRestart` の失敗が元の原因を失う）。

Rust の再生は `crates/fraktor-actor-kernel/src/kernel/executor/stage4a/failure_cause_mbt_test.rs` に置き、`mbt-replays.json` に載せた。PR 1 は decider が受け取った原因（`pDecider`、`gDecider`）を比べ、`KindOnly` と `DropsOriginal` を退ける。PR 2 で、フックが受け取った原因（`cPre`、`cPost`、`pPre`、`pPost`）の比較と `PostRestartWithoutCause` を足す。

## 7. 原典との残る差

- 原典の `Decider` は部分関数で、覆わない値は Escalate になる（`applyOrElse(cause, escalateDefault)`）。Rust のクロージャは全域なので、利用者が既定の分岐を書く。
- 原典の既定の decider は `Exception` でない `Throwable` を Escalate にする。Rust の panic には `Exception` と `Error` の区別が無く、fraktor は捕まえた panic を `MessageHandling` として扱う。`NonException` は実行器自身の assert の失敗だけに使う（#1150）。本書では変えない。
