# #753：15 万のトップレベルのアクターで ask が 20 秒で切れる件

[English](./issue-753-top-level-actor-waves.md) | 日本語

[Issue #753](https://github.com/fraktor-io/fraktor-rs/issues/753)（親 [#729](https://github.com/fraktor-io/fraktor-rs/issues/729)）。原典は Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）の `actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:291-296`。基点は main `10d9b4806`。

## 結論

遅さの原因は、原典と振る舞いが違うことではなかった。性能の問題である。アクターが 1 つ止まるたびに、止まるアクターの数と同じ長さの表を 3 つ走査し、全体で O(n²) になっていた。

1. 実行キューの全体の作り直し（`take_runs_of`）
2. `/user` の子の表（`ParentEntry.children`）の線形の探索と、`Vec` の詰め直し
3. `ActorTree` の、親ごとの子の `Vec` の線形の探索と、詰め直し

3 つとも、表を「作られた順の番号をキーにした `BTreeMap`」と「索引」に替えるか、索引を先に引く形にして、1 件あたり O(log n) にした。状態遷移も、メッセージの順序も、子を読む順も変えていない。

## どう遅くなっていたか

ケース 11 は、3 つの `Waves` がそれぞれ受信の中で 5 万のトップレベルの `Terminator` を作る。キューは先入れ先出しなので、3 つの `Waves` の受信が先に全部走る。そのため `/user` の子は最大 15 万になり、キューには 15 万の `Terminator` の run が並ぶ。そのあと `Terminator` が作られた順に 1 つずつ止まる。

止まるたびに次の経路を通る（`executor_value.rs` の行は main `10d9b4806` のもの）。

| 箇所 | していたこと | 1 件あたり | 通る経路 |
|:--|:--|:--|:--|
| `finish_terminate`（`executor_value.rs:4949`）→ `queued_to_dead_letters`（`:5304-5316`）→ `ManualExecutor::take_runs_of`（`manual_executor.rs:206-222`） | 閉じた mailbox の run をキューから抜くため、キューを全部 `drain` して、新しい `VecDeque` に詰め直す | キューの長さ（最大 15 万） | 期限前。止まるたびに毎回通る |
| `finish_terminate` → `child_ended_under`（`:5021-5023`）→ `ParentEntry::remove_child`（`:334-337`） | `/user` の子の `Vec<ChildRecord>` を `position` で探し、`Vec::remove` で後ろを詰め、`dying` の `Vec` を `retain` する | 子の数（最大 15 万）。先頭から止まるので、主に詰め直しの memmove | 期限前。`/user` は cell を持たないので、表は `ref_parents` にある |
| `child_ended_under` → `ActorTree::remove_cell`（`:5026`、`live_actors.rs:140-157`） | 親のパスの下の `Vec<TreeChild>` を `position` で探し、`Vec::remove` で詰める | 子の数 | 期限前 |
| `finish_terminate` → `check_guardian_branch_progress`（`:3140`）→ `top_level_actors`（`:3088-3092`） | `/user` が止まり始めたあと、止まるたびにトップレベルの全員を写して名前順に並べ、空かどうかを見る | 子の数 × log | 片付け。系の終了で `/user` が止まり始めたあとだけ |

ほかの、生成の経路（`try_spawn_child_from_weak`、`install_actor`、名前の自動生成、`ActorTree::insert_cell`、watch の登録）は、どれも O(1) か O(log n) だった。death watch の表（`actor_cell.rs` の `DeathWatch`）は、はじめから `BTreeMap` である。

#741 の最初の CI（`f685cbfd3`）の 574 秒は、試験のバイナリ全体の時間である。ケース 11 は 20 秒で ask が切れて落ちる。そのあと、残った 15 万近くのアクターを系の終了で止める片付けにも、同じ 3 つの走査と 4 つ目の `top_level_actors` が効く。574 秒には、期限前と片付けの両方が入っている。

## 原典の同じ経路

| 原典 | 何を、どのデータ構造で持つか | port の対応 |
|:--|:--|:--|
| `dungeon/ChildrenContainer.scala:120-125`（`NormalChildrenContainer`） | 子を `immutable.TreeMap[String, ChildStats]` に名前をキーにして持つ。追加、名前と参照での探索、削除は O(log n) | `ParentEntry.children`。作られた順を保つので、作られた順の番号のキーと、参照と名前の索引で持つ（下の「直し方」） |
| `dungeon/ChildrenContainer.scala:173-188`（`TerminatingChildrenContainer`） | 止まるのを待つ子を `toDie: Set[ActorRef]` で持つ | `ParentEntry.dying`。`BTreeSet` にした |
| `dungeon/Children.scala:159-176`（`reserveChild`、`initChild`）、`:246`（`removeChildAndGetStateChange`）、`:279`（`makeChild`） | 名前の予約、子の登録、子の削除。どれも上の `TreeMap` に対する 1 回の操作 | `install_actor`、`child_ended_under`、`handle_child_terminated` |
| `ActorSystem.scala:958`（`actorOf`） | トップレベルは `/user` の cell の `attachChild` で作る。`/user` も普通の cell で、子の表は上と同じ | `/user` は cell を持たない。子の表は `ref_parents` の `ParentEntry` と、`ActorTree` の `/user` の下にある |
| `dispatch/Mailbox.scala:262-264`（`run`） | 閉じた mailbox の run は、dispatcher のキューに残る。走ったときに `if (!isClosed)` で何もしない | 閉じたときに `take_runs_of` でキューから抜く（下の「直し方」） |

原典の `children` は名前順に並ぶ。port は作られた順に並べる。この違いは前からあり、今回は変えていない。名前順が要るところ（`top_level_actors`、all-for-one の兄弟、child-terminated のフック）は、読む側で並べ替えている。

## 直し方

### 実行キュー（`manual_executor.rs`）

キュー（`ManualQueue`）に、mailbox ごとの「キューにある run の数」を足した（`queued_runs: BTreeMap<usize, usize>`、キーは mailbox のアドレス）。run を積むとき（`push`、`insert_user_task`）に 1 を足し、取り出すとき（`remove`、`pop` から呼ぶ）に 1 を引く。`take_runs_of` は、まずこの数を引く。キューにその mailbox の run が無ければ、走査せずに空を返す。あれば、これまでどおり全部を走査して抜く。

アクターは、ふつう自分の run の中で止まる。そのとき run はキューから出て走っている途中なので、キューには無い。ケース 11 の 15 万回の停止は、どれも走査なしで済む。

mailbox のアドレスは、キューにある run がその `Arc` を持っている間は、ほかの mailbox と重ならない。数が 0 になるとキーを消すので、捨てた mailbox のアドレスが残ることもない。

閉じた mailbox の run をキューに残す直し方（原典の `Mailbox.run` の形）は取らなかった。`manual.is_empty()`（`settle_after_run` と `Executor::with_permit` の、予約した終了の判定）と、run の予約（`ReservationTracker`）を返す時期が変わるからである。これは状態遷移の変更にあたり、先に Quint の仕様が要る。索引を足す形なら、キューの中身も、取り出す順も、予約を返す時期も、前と同じになる。

> そのあと [#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) で、`manual.is_empty()` の代わりに、生きている仕事の数で決めるようにした。run は、mailbox が手に入れる直前から終わるまで数に入る。

### `/user` の子の表（`executor_value.rs` の `ParentEntry`）

> そのあと [#102](./issue-102-spawn-stop-cost.ja.md#段階-2子の表を-1-つにしアクターの表の項目を箱に入れる) で、`ChildTable` を `cell/child_table.rs` に移し、3 つの表を名前の表 1 つに替えた。引く、入れる、消すのは、今も 1 件あたり O(log n) である。

`children: Vec<ChildRecord>` を、新しい `ChildTable` にした。

- `records: BTreeMap<u64, ChildRecord>`：作られた順の番号をキーにする。`iter()` は前と同じく作られた順に返す
- `by_ref: BTreeMap<ActorKey, u64>`：handle の鍵（識別子と世代、`ActorRef` の等しさと同じ）から番号を引く
- `names: BTreeMap<String, usize>`：名前ごとの子の数。名前が使われているかを O(log n) で答える

1 つの handle は表に 1 回しか入らない。子は作られるときに新しい識別子（`next_actor_id`）で 1 回だけ記録されるからである。`push` に `debug_assert!` を置いた。

`dying: Vec<ActorRef>` は `BTreeSet<ActorKey>` にした。原典の `toDie: Set[ActorRef]` と同じく集合で、読み手は `is_empty` と、入れる、消すだけである。

### `ActorTree`（`live_actors.rs`）

> そのあと [#102](./issue-102-spawn-stop-cost.ja.md#段階-1アクターの木を親ごとに-1-つの表にする) で、`ChildList` とその索引を、親ごとに 1 つの名前の表に替えた。引く、入れる、消すのは、今も 1 件あたり O(log n) である。

親のパスごとの `Vec<TreeChild>` を、新しい `ChildList` にした。`entries: BTreeMap<u64, TreeChild>` で入れた順を保つ。cell と関数参照の種類ごとに、名前の索引と handle の鍵の索引（`KindIndex`）を持つ。索引は番号の集合を持つので、同じ名前や同じ handle が重なっても、前と同じく「入れた順で最初のもの」を返す。

`children_of` は、前と同じく cell の子を入れた順に写して返す。空かどうかだけを見る 3 か所（`check_guardian_branch_progress`、関数参照の後片付けの `:5568` と `:5621`）は、写さずに答える `has_cell_children` に替えた。

### Quint を書かなかった理由

3 つとも、表の持ち方を替えただけである。どの操作も、前と同じ要素を、同じ順で返し、同じ要素を消す。状態遷移、メッセージの順序、予約を返す時期は変わらない。そのため Quint の仕様と不変条件は足していない。

## 直していないもの

ケース 11 の経路は通らないが、子の数に比例する走査がまだある。

| 箇所 | 中身 | 通るとき |
|:--|:--|:--|
| `take_runs_of` | キューに run がある mailbox を閉じるときは、キュー全体を走査する | 外から止めたアクターの run がまだキューにあるとき |
| `ManualQueue::runnable_index`、`prioritize_run` | 先頭が `/user` の番で動けないとき、番でない最初の仕事を探す | `/user` 宛ての仕事が先頭にあるとき |
| `run_user_guardian_child_terminated_hook`（`:5183`） | トップレベルの全員を写して名前順に並べる | ガーディアンの戦略に child-terminated のフックがあるときだけ。既定の戦略には無い |
| `stop_user_guardian` などの `top_level_actors`、`children_of` | 子を全員写す | 系の終了で 1 回、または選択（`ActorSelection`）の解決 |

## ケース 11 と時間

ケース 11（`reliably_creates_waves_of_actors`）は、`crates/actor/bundle/tests/actor_system_spec.rs` に原典どおりの数と待ちで戻した（3 × 50000、ask は 20 秒、全体は 25 秒）。待ちが切れたときは、どの波がどれだけの時間で切れたかを出す。

時間は GitHub の CI（debug ビルド、系は単一スレッドで駆動）で測る。比べるのは、どちらも試験のバイナリ `actor_system_spec` 全体の時間である。

| | CI | 時間 |
|:--|:--|:--|
| 直す前 | #741 の最初の HEAD `f685cbfd3` の `Run CI / check`（[run 47138579893](https://github.com/fraktor-io/fraktor-rs/actions/runs/47138579893/job/144367454935)） | 574.05 秒。ケース 11 は AskTimedOut |
| 直した後 | この PR の CI | PR 本文に書く |
