# 設計：#1150 停止していない子に届いた Recreate

[English](./issue-1150-unsuspended-recreate.md) | 日本語

[Issue #1150](https://github.com/fraktor-io/fraktor-rs/issues/1150) の直し方を記す。原典は Pekko v2.0.0 である。

## 原典の流れと fraktor の対応

| 原典 | fraktor（直した後） |
|:---|:---|
| `dungeon/FaultHandling.scala:93-96`（インスタンスが無ければ `faultCreate`） | `fault_recreate` の `!cell.is_created()` の枝（変えない） |
| `:115-117`（`isNormal` でなければ `faultResume`） | `is_waiting` の枝（変えない） |
| `:102-111`（`preRestart`、失敗は `PreRestartException` を publish） | `pre_restart` と、その失敗の publish（変えない） |
| `:110`・`ActorCell.scala:737-740`（`clearActorFields`。`currentMessage` と `behaviorStack` を消し、`actor` は残す） | `set_failed_message(None)` と `restore_stack(old_stack)`（変えない） |
| `:113`（`assert(mailbox.isSuspended, ...)`） | ここに、停止していないかの確かめを置く。関数の先頭にあった `debug_assert!` は消す |
| `ActorCell.scala:542-543`（`systemInvoke` は `NonFatal` の `AssertionError` を `handleInvokeFailure(Nil, e)` に回す） | `handle_invoke_failure` に `FailureKind::NonException` の `Failure` を渡す。`finish_recreate` には進まない |
| `dungeon/FaultHandling.scala:215-234`（自分を suspend し、`currentMessage` が null なので perpetrator は自分、子を全部 suspend、親へ `Failed`） | `handle_invoke_failure`。失敗の記録は直前に消してあるので、perpetrator は自分になる |
| `actor/FaultHandling.scala:218-223・308・371`（`AssertionError` は `Exception` ではなく、`defaultDecider` に当たる枝が無いので Escalate） | `FailureKind::NonException` を足し、既定の答えを Escalate にする。`stopping_strategy`（`case _: Exception => Stop`）と `all_for_one`（`List(classOf[Exception])`）も Escalate を返す |

親が Restart を選ぶと、次の `Recreate` が届く。c1 はインスタンスを持ったままなので（`clearActorFields` は `actor` を消さない）、`faultCreate` には変わらない。古いインスタンスの `preRestart` がもう一度走り、今度は suspend 済みなので確かめを通って `finish_recreate` に進む。issue の本文の「次の `Recreate` は `faultCreate` に変わる」は誤りで、#1150 にコメントで訂正した。

## debug と release で同じ振る舞い

確かめは `cfg` の無い普通の `if !mailbox.is_suspended()` にする。どちらのビルドでも、c1 自身の失敗として親の判断へ進む。catcher の無い系（test-support の `without_failure_catcher`）では、`postRestart` の失敗の経路と同じく `panic!` する。どの失敗も catcher が無ければ呼び出し元へ抜ける系だからである。

失敗の message は、原典の `assert` と同じく `assertion failed: mailbox must be suspended during restart, status=<状態の語>` とする。状態の語は fraktor のメールボックスの値で、ビットの並びは原典と違う（`mailbox_status.rs` の説明のとおり）。

## 範囲の外

`faultCreate` の `assert(mailbox.isSuspended)`（`dungeon/FaultHandling.scala:158`）は写さない。今までの `debug_assert!` は `fault_recreate` の先頭にあり、インスタンスの無い枝も見ていた。仕様（`actor_termination.qnt`）では、停止していない actor で `faultCreate` が走ることは不変条件 `recreateWhileSuspended` が禁じており、quint のランダムな探索でも破れない。届く経路が見つかったときに別の issue で扱う。

## 仕様と再生

`actor_termination.qnt` の `aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest` を、原典どおり、c1 が失敗して p の判断で再起動する形に直す。不変条件は2つに分ける。

- `recreateWhileSuspended`：再起動の後半と `faultCreate` は、必ず suspend 済みの actor で走る。例外は無い。
- `recreateReachesASuspendedActor`：停止していない actor に `Recreate` が届くのは、古い `Failed` の封筒で `Suspend` を飛ばされたとき（#482）だけである。

壊れたモード `RecreateUnsuspended`（直す前の release の振る舞い）を足す。Rust の再生と負の対照は、#881 の再生の run を状態14 より先へ伸ばす形で足す。

#1278 で、`RecreateUnsuspended` のモードは `step` に入れない bug の action（`assertBugGoesOnRestarting`）に替え、assert の失敗を巻き戻しの action（`unwind`）に分けた（`docs/design/issue-1278-actor-termination-assert-unwind.md`）。
