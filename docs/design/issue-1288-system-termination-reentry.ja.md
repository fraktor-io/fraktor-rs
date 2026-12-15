# system_termination.qnt に、駆動の区間と、その中から系を呼ぶ再入を足す（#1288）

[English](./issue-1288-system-termination-reentry.md) | 日本語

#1265 の続きである。#1265 の手の型（区間・外部の呼び出し・再入を独立した action に分け、修正前の振る舞いを `step` に入れない bug の action として置く。`docs/design/issue-1265-qnt-lock-reentry-panic.md`）を、`crates/fraktor-actor/specs/system_termination.qnt` に当てる。製品のコードは変えない。

## 対象の bug

#688（std で受信中の同じスレッドから系に再入する）と #708（受信の中から呼んだ `terminate()` を外側の run の終わりまで延ばす。`docs/design/issue-708-terminate-from-receive.md`）である。#708 の前は、受信の中から呼んだ `terminate()` がその場で系を最後まで止め、呼んだアクターの `postStop` が走らず、終了の future が受信の途中で完了した。#689（no_std の再入）は同じ区間の再入を no_std で許したもので、振る舞いの形は #688 と同じである。

`terminate_from_receive.qnt`（#708）は受信と `terminate()` だけを持つ小さな仕様で、終了の順序・終了 callback・登録を持たない。この PR は、それらを持つ `system_termination.qnt` に区間と再入を足し、終了の順序と callback の中での再入を同じ仕様で確かめる。`terminate_from_receive.qnt` とその再生は変えない。

## 原典との対応

- `terminate()` は `terminating` を立てて `finalTerminate()` を呼び、`finalTerminate()` は user guardian を止めるだけである（`ActorSystem.scala:1120-1148`）。止める指示は system message の `Terminate` として呼んだアクターに届き、今の受信のあとで処理される（`dispatch/Mailbox.scala:287-290`）。そのため、受信の中で呼んだ終了は、受信が戻ってから走る。
- `registerOnTermination` は `TerminationCallbacks.add` に渡る。root が止まり終えると `ref` が `null` になり、以後の `add` は `RejectedExecutionException` で拒まれる（`ActorSystem.scala:1335-1363`）。callback は root が止まり終えた後に走るので、callback の中からの登録は拒まれる。

fraktor では、受信は系の駆動が実行許可（permit）を持つ間に走り、受信の中からの呼び出しはその permit を使い回す（#688）。受信の中の `terminate()` は `terminate_system` で予約だけを残し（`termination_reserved`）、最外の run の終わりの `settle_after_run` が予約を消費する（#708）。系の終了 callback は permit を返した後に走り（`with_permit` の `run_system_termination_callbacks`）、登録はその前に閉じている（`close_and_take`）。

## 足した状態と action

状態：`region`（利用者のコードの呼び出しのうち、今走っているもの。`"none"`・`"receive"`・`"callbacks"`）と `reserved`（受信の中の `terminate()` が残した予約）。

| 手 | action | `step` |
|---|---|---|
| 駆動が葉のアクターに受信させる（区間の開始） | `drive` | 入る |
| 受信の中からの `terminate()`（予約して戻る） | `reenterTerminate` | 入る |
| 受信の中からの `terminate()` がその場で終了を始める（修正前） | `reenterTerminateBugAtOnce` | 入らない |
| 受信の中・callback の中からの `registerOnTermination` | `reenterRegister(c)` | 入る |
| callback の中からの登録を受け付ける（壊した形） | `reenterRegisterBugAccepted(c)` | 入らない |
| 受信が戻る（区間の終了） | `release` | 入る |
| 駆動が予約を消費して終了を始める | `settleReserved` | 入る |
| callback が戻る（callback の区間の終了） | `callbacksReturn` | 入る |

`runCallbacks` は callback の区間を開く。`completeWhenTerminated` は区間の外でだけ取れる。外からの入力（`request`・`registerCallback`）も区間の外でだけ取れる。登録の中身は `register(c)` にまとめ、`registerCallback(c)` は区間の外、`reenterRegister(c)` は区間の中から呼ぶ。名前は #1265 の設計の `drive`・`release` にそろえた。

## 不変条件

`invariant` に次を足した。

- `endAfterTheReceive`：受信の区間の間は終了が始まっていない。受信を記録した run では、終了の記録（`postStop`、各アクターの終了、`whenTerminated`）は `receiveReturns` の後にある。
- `registrationClosedInCallbacks`：callback が始まった後は、受け付けた callback がすべて走っている。callback の中からの登録を受け付けると破れる。
- `region` の値、`callbacks` の区間は callback が走った後だけ、予約は終了が始まる前だけ。

既存の `invariant` は `0.to(i - 1)` を使うので `quint verify`（Apalache）が受け付けない。そこで受信の区間の部分を `receiveReentryInvariant` に分け、`quint-verify/system_termination.json` に載せた（`max_steps` 6、full は 8）。手元では 8 段で違反なし（約36秒）、`reenterTerminate` を修正前の形にした写しは2段目で違反を返した。

callback の区間は `runCallbacks` までに13段かかる。`registrationClosedInCallbacks` を 14 段で `quint verify` にかけると、手元で15分たっても終わらなかった。そのためこの不変条件は `quint verify` に載せず、run `registerFromACallbackTest`（`quint test`）と、CI の `quint run --invariant=invariant` のシミュレーションで確かめる。callback の中の登録を受け付ける写しは、20段・10000本のシミュレーションで毎回すぐ違反を返した（手元で3回）。

## run

- `terminateFromReceiveTest`：callback を1つ登録し、葉の受信の中で別の callback を登録して `terminate()` を呼ぶ。受信が戻ってから終了が進み、callback が逆順に走り、最後に走る callback の中からの登録は拒まれる。
- `terminateAtOnceInTheReceiveTest`：`reenterTerminateBugAtOnce` で、受信の中で終了が始まり、`postStop` が受信の戻りより先に記録されることを `expect(not(endAfterTheReceive) and not(invariant))` で示す。
- `registerFromACallbackTest`：`reenterRegisterBugAccepted` で callback の中からの登録を受け付けると、`expect(not(registrationClosedInCallbacks) and not(invariant))` で破れることを示す。

既存の run には、`runCallbacks` の後に `callbacksReturn` を足した。

## 再生と負の対照

再生は `crates/fraktor-actor/tests/system_termination_mbt_test.rs` である。

- `drive` は入力で、葉に1通送り、系を `WeakActorSystem` で駆動する。葉の受信は、run の `drive` と `release` の間にある `reenterRegister` と `reenterTerminate` を順に呼ぶ（`terminate()` は試験が共有する `ActorSystem` を取って呼ぶ）。`runCallbacks` と `callbacksReturn` の間の `reenterRegister` は、最初に登録した callback（最後に走る）が呼ぶ。区間の中の手と終了の手は系自身の仕事なので、入力の前と run の終わりで比べる。
- 負の対照 `terminate_at_once_in_the_receive`：`reenterTerminate` を修正前の形に替え、`release` を終了の後に動かした変異。変異は `postStop` を `receiveReturns` より先に期待し、実装は受信の戻りの後に `postStop` を記録するので、run の終わりで記録が食い違い、再生が退ける。
- 負の対照 `register_from_a_callback`：callback の中からの登録を受け付ける変異。実装は拒んで `refused:cbC` を記録するので、再生が退ける。

修正前（#708 の前）の実装では、受信の中の `terminate()` がその場で系を止め、葉の `postStop` が走らないので、正の再生は run の終わりで記録が食い違って落ちる。この PR は製品のコードを変えないので、修正前の形での確かめは負の対照の変異が担う。
