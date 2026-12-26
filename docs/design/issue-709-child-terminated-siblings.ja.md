# 設計：#709 子の終了フックに渡す「残りの子」から、実行中の子が抜け落ちる

[English](./issue-709-child-terminated-siblings.md) | 日本語

- 状態：案 B に決定（運用担当、2026-12-03）。2 本目の試験も残す。実装は `run_child_terminated_hook` の 1 行で、ビルドの再開後に §6 の 1〜3 を測る
- 基点：main の `37a7d86d0`（#702 のマージ後）。設計と RED は #702 の HEAD（`76dedd452`）の上で書き、載せ直した
- 試験：`crates/actor/bundle/tests/child_terminated_siblings_test.rs`（直す前は RED を想定。ローカルの Rust ビルドを止めている間に書いたので、検証は GitHub の CI に任せる）

## 1. 原典の振る舞い（Pekko v2.0.0）

- 子の終了を処理する `FaultHandling.handleChildTerminated`（`dungeon/FaultHandling.scala:327-351`）は、最初に `removeChildAndGetStateChange(child)` でその子を親の子の一覧から外す（:328）。そのあと、`actor.supervisorStrategy.handleChildTerminated(this, child, children)` を呼ぶ（:335）。
- `children` は `childrenRefs.children` である（`dungeon/Children.scala:46`）。これは子の一覧にある `ChildRestartStats` のすべてで、名前の予約（`ChildNameReserved`）だけを除く（`dungeon/ChildrenContainer.scala:134-135`、停止中の一覧は `:197-198`）。
- 子が一覧から外れるのは、親がその子の終了を処理したときだけである。次の子も `children` に入る。
  - 受信を処理している最中の子
  - まだ開始していない子
  - 止まり終えて mailbox を閉じたが、親がまだその終了の通知を処理していない子

## 2. いまの実装と原因

- 普通の親のフックは `run_child_terminated_hook`（`executor_value.rs:4969`）が呼ぶ。残りの子は `open_children_of(&parent)`（`:1405`）で作る。
- `open_children_of` は、`children_of`（`ActorTree::children_of`。生成から親が終了の通知を処理するまでの子の一覧で、コメントにも「Pekko's `children`」とある）を `has_cell` で絞る。
- `has_cell` は、セルが mailbox の枠に入っている（`CellSlot::Present`）ときだけ真である（`mailbox.rs:515-517`）。次の場合は偽になる。
  - `CellSlot::Empty`：実行中でセルが外に出ている、またはまだセルができていない
  - `CellSlot::Closed`：mailbox が閉じている
- このため、残りの子から次の 2 種類が抜ける。
  1. **実行中の子**（#709 の報告）：兄弟 A の `receive` から `context.system().run_until_idle()` で系を入れ子で回し、その中で親が B の終了を処理すると、A のセルは外に出ているので A が抜ける。#702 で同じスレッドからの再入ができるようになって、初めて届く経路である（main では `already borrowed` で panic する）。
  2. **止まり終えて、通知がまだ処理されていない子**：A と B がほぼ同時に止まると、親が A の通知を処理する時点で B はもう止まり終えているので、B が抜ける。`finish_terminate`（`executor_value.rs:4794`）は、親へ `DeathWatchNotification` を送ったあと、最後に `s.actors.remove(&target.key())` で実行器の表から子を消す。このため `mailbox_of` が `None` になり、`has_cell` は偽になる。子の木（`tree`）から消えるのは、親が通知を処理するとき（`handle_child_terminated` の `tree.remove_cell`）なので、`children_of` にはまだ残っている。こちらは #702 と関係なく、main でも届くと読んでいる（コードを読んだだけで、まだ実行していない。§6 の 1）。
- 絞り込みは、子の一覧をセルの表から作っていた頃（#252 の `children_of` は「セルが mailbox にある子」を返していた）の名残である。子の木（`ActorTree`）が入ったあとも、`open_children_of` としてそのまま残っている。
- `/user` の判断の経路（`run_user_guardian_child_terminated_hook`）は、`top_level_actors()` で `tree.children_of` をそのまま使い、絞り込んでいない。普通の親と `/user` で、渡す子の一覧が食い違っている。
- `open_children_of` を呼んでいるのは `run_child_terminated_hook` の 1 か所だけである。

## 3. 外から見える影響

フックが「残りの子が空か」で判断を分けると、空でないのに空と見えて、その判断が早まる。たとえば、最後の子がいなくなったら親を止める、代わりの子を作る、といった判断である。深刻度は issue のとおり minor である。

## 4. 検討した選択肢

| 案 | 中身 | 原典との一致 | 変更の量 |
|:---|:---|:---|:---|
| A | `open_children_of` の絞り込みを「実行器の表にあって、mailbox が閉じていない」（`CellSlot::Closed` 以外）に変える。実行中の子と、セルがまだない子を残りの子に入れる。issue の本文の方針どおり | 抜け 1 は直る。抜け 2 は残る（止まり終えた子は表から消えているため） | mailbox に「閉じているか」を読む口を足し、`open_children_of` を書き換える |
| B（推奨） | `open_children_of` を消し、`run_child_terminated_hook` で `children_of(&parent)` をそのまま使う | 抜け 1 と抜け 2 の両方が直り、原典の `children` と一致する。`/user` の経路とも揃う | 関数を 1 つ消し、呼び出しを 1 行変えるだけ。mailbox に口を足さない |

推奨は B である。次の 3 点が理由である。

- `children_of` は、原典の `children` と同じ期間の子を持つように作ってある（生成から、親が終了の通知を処理するまで）。そこから mailbox の状態で絞る理由は、原典にない。
- 「閉じた mailbox と実行中を区別する」（issue の方針）を `children` の判断に持ち込むと、抜け 2 が残る。原典は区別せず、子の一覧に載っているかどうかだけで決める。
- `/user` の経路と同じ作りになり、残りの子の作り方が 1 つにまとまる。

参考値（Jev `jev-latest`、2026-12-03）：A と B のどちらを採るかは B を選び、確率は A 0.01、B 0.99、確信度は 0.98 だった。「B で既存の試験が通るか」の確率は 0.74 だった。Jev に渡したのは §1〜§4 の要約だけで、リポジトリは見ていない。通るかどうかは、ビルドの再開後に実行して決める（§6 の 2）。

B の注意点は次のとおりである。

- 止まり終えた子の `ActorRef` がフックに渡る。原典も同じで、フックから `context.stop` や `tell` をしても dead letters に行くだけである。
- 抜け 2 の直しは、#709 の報告の範囲を少し超える。B を採らない場合は、`the_hook_lists_a_stopped_sibling_whose_notice_is_still_queued` の試験を外し、抜け 2 を別の issue に切る。

## 5. RED の試験

`crates/actor/bundle/tests/child_terminated_siblings_test.rs` に 2 本を書いた。どちらも、`default_strategy().with_child_terminated(...)` のフックが受け取った（終わった子の名前、残りの子の名前の列）を記録して比べる。

| 試験 | 筋書き | 原典での期待 | いまの実装の予想 | A | B |
|:---|:---|:---|:---|:---|:---|
| `the_hook_lists_a_sibling_that_is_running_its_receive` | 親の `pre_start` で `b` と `a` を作る。`a` の `receive` で `b` を止め、`context.system().run_until_idle()` を呼ぶ | `[("b", ["a"])]` | `[("b", [])]`（RED） | 緑 | 緑 |
| `the_hook_lists_a_stopped_sibling_whose_notice_is_still_queued` | 親の `pre_start` で `a` と `b` を作る。試験のスレッドから `a`、`b` の順に止め、`run_until_idle()` を呼ぶ | `[("a", ["b"]), ("b", [])]` | `[("a", []), ("b", [])]`（RED） | RED のまま | 緑 |

## 5a. Quint の仕様と MBT

既存の Quint の仕様（`actor_termination.qnt` ほか）は、フックに渡す子の一覧をモデルにしていない。そこで、原典だけを読んで最小の仕様を足した。

- 仕様：`crates/actor/kernel/specs/interface/child_terminated_siblings_contract.qnt`。親が 1 つ、子が `a` と `b` の 2 つである。子は `beginReceive` から `endReceive` までメッセージを処理し、処理していない間だけ止まれる（`stop`、通知は親の列に積まれる）。`parentRun` は、原典の `processAllSystemMessages` と同じく、積まれた通知を順にすべて処理し、そのたびにフックの呼び出し（終わった子と、残りの子の集合）を記録する。
- 不変条件 `invariant`：i 番目のフックの呼び出しが受け取る子は、全部の子から、i 番目までに処理した子を除いたものと等しい。実行中の子も、止まり終えて通知を待っている子も含む。
- `quint test` の run は 2 本で、§5 の 2 つの筋書きに当たる（`runningSiblingTest`、`queuedSiblingTest`）。CI の quint ジョブ（`scripts/quint-check-specs.sh`）が、型検査、run、`invariant` の 20 手 1 万本のランダム実行を流す。
- fixture：`crates/actor/bundle/tests/child_terminated_siblings_traces.json`。`scripts/child_terminated_siblings_traces.py` が、seed `0x709` の `quint test --out-itf` から、`input`、`target`、`calls` だけを平文 JSON に書き出す（`--check` で差分を確かめられる）。
- 再生：`child_terminated_siblings_test.rs` の `replay_running_sibling_test` と `replay_queued_sibling_test` が fixture を読み、各手のあとで、実装のフックの呼び出しが仕様の `calls` と一致するかを比べる。`begin_receive` から `end_receive` までの手は、その子の `receive` の中で `context.system()` を通して行う。統合テストなので `#[ignore]` は付けない。
- 負の対照（仕様の側、実測済み）：`parentRun` が記録する残りの子を「開いている子」（`container` から実行中の子と止まった子を除いたもの。修正前の `has_cell` の絞り込みに当たる）に変えた版を作った。その版では、`quint run --invariant=invariant` が違反を見つけ、`quint test` の 2 本も落ちた（2026-12-04）。
- 負の対照（実装の側、未実測）：修正前の `open_children_of` に戻した実装に再生を当てると、`replay_running_sibling_test` は `parent_run` で `[{b, {}}]`、`replay_queued_sibling_test` は `parent_run` で `[{a, {}}, {b, {}}]` となって落ちる見込みである。ローカルの Rust ビルドを止めているため、ビルドの再開後に実測する。

## 6. 確かめたいこと（ビルドの再開後）

1. 2 本の試験がコンパイルでき、§5 の「いまの実装の予想」のとおりに落ちるか。2 本目は、手で回す実行器が `a` → `b` → 親の順に動き、親が `a` の通知を処理する時点で `b` の mailbox がもう閉じていることを前提にしている。この順が違うと試験の前提が崩れるので、落ち方の中身まで確かめる。
2. B に変えたあと、既存の試験で残りの子を見るものが通るか。特に `supervision_all_for_one_regression.rs` の `the_child_terminated_hook_keeps_the_failed_sender_while_the_failed_child_waits`（残りの子 `[failed]`、続いて `[]` を期待）。この試験の `failed` は子を待っていて mailbox は開いているので、B でも同じ結果になる見込みである。兄弟がまとめて止まる `sibling_termination_hook_cannot_stop_the_failed_child_before_its_reply`（`:609-624`、`all_for_one(0, …)`）のフックは、残りの子の引数を読まない（`move |context, _, _|`）ので、B で受け取る列が変わっても結果は変わらない。`with_child_terminated` を使う試験のうち、残りの子を読むのは、`:1240`、`user_guardian_child_terminated_spec.rs`、`executor_value_test.rs:7970`（`set_guardian_strategy`）だけである（grep で確認）。後ろの 2 つは `/user` の経路なので、変更の影響を受けない。本番のコードで `with_child_terminated` を使う所はない。
3. `cargo test -p fraktor-actor` の全体と `scripts/check_pr.sh`（GitHub の CI で流す）。既存の仕様（`actor_termination.qnt` ほか）は変えない。
4. §5a の実装の側の負の対照。

## 7. 変えないもの

- `run_user_guardian_child_terminated_hook` と `top_level_actors`（もともと原典どおり）
- 公開 API（`SupervisorStrategy::with_child_terminated` の引数の型と意味の文書は、「残りの子」の定義が原典に戻るだけで、形は変わらない）
- `docs/pekko-differences/`：この差は記録されていない。直す PR で、記録の要否を判断する
