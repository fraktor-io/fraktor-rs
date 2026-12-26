# `#1539` `hot_swap.qnt` 設計メモ（Pekko v2.0.0 振る舞いスタック）

- 対象 issue：[#1539](https://github.com/fraktor-io/fraktor-rs/issues/1539)（`HotSwapSpec`・`ActorLifeCycleSpec` の振る舞いスタック）
- 作成系統・モデル：`antigravity / gemini-4-neon-medium`
- 原典参照：Apache Pekko `v2.0.0`（commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`、`git -C ~/Sources/github.com/j5ik2o/pekko show v2.0.0:<path>`）。fraktor 側の Rust コードは参照せず、原典のみからモデル化した。
- Quint 仕様：`crates/actor/kernel/specs/interface/hot_swap_contract.qnt`

---

## 1. 原典 Pekko v2.0.0 の行との対応

| モデル要素 | 原典（Pekko v2.0.0）の場所と行 | 原典の振る舞い |
| :--- | :--- | :--- |
| `stack: List[int]`（先頭がスタック頂上） | `actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:451` | `private var behaviorStack: List[Actor.Receive] = emptyBehaviorStack` |
| `beginReceiveWith`（`activeFrame` / `lastDispatched`） | `ActorCell.scala:609` | `actor.aroundReceive(behaviorStack.head, msg)` — 常にスタック先頭の振る舞いへ配送 |
| `applyBecome` / `ctorBecomeWith` / `becomeInReceiveWith` | `ActorCell.scala:621-622` | `behavior :: (if (discardOld && behaviorStack.nonEmpty) behaviorStack.tail else behaviorStack)` — `discardOld=true` は先頭のみ置換して下位フレームを保持、`discardOld=false` は先頭に積む |
| `applyUnbecome` / `unbecomeInReceiveWith` | `ActorCell.scala:629-634` | `if (original.isEmpty \|\| original.tail.isEmpty) actor.receive :: emptyBehaviorStack else original.tail` — 深さ 1 以下なら初期振る舞い `[InitBehavior]` に復帰、2 以上なら先頭を pop |
| `applyFinishConstruct` / `finishConstructWith` | `ActorCell.scala:641-653`（特に `:644, :651`） | `newActor()` は空スタックでコンストラクタを実行し、完了時に空なら `instance.receive :: Nil`、非空（コンストラクタ内 `become` あり）ならそのまま採用 |
| `failAndRestartWith` | `actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-114, 278-288`、`ActorCell.scala:737-740` | `faultRecreate` の `finally` で `clearActorFields` が `behaviorStack = emptyBehaviorStack` とし、`finishRecreate` の `newActor()` で再構築（`Constructing` へ遷移） |
| `failAndResume` | `FaultHandling.scala:136-153` | `faultResume` は `clearActorFields` も `newActor()` も呼ばず、`behaviorStack` を保持したまま `Idle` へ戻る |
| `stopActor` | `FaultHandling.scala:273-274`、`ActorCell.scala:739` | `terminate` の `finally` で `clearActorFields` が `behaviorStack = emptyBehaviorStack` とし、`Stopped` へ遷移 |
| 正のシナリオ 1〜7 | `actor-tests/src/test/scala/org/apache/pekko/actor/HotSwapSpec.scala:27-134` | `becomeInConstructorTest`（L27）、`becomeMultipleTimesInConstructorTest`（L36）、`becomeWithStackingInConstructorTest`（L45）、`becomeWithStackingMultipleTimesInConstructorTest`（L56）、`hotswapWithBecomeTest`（L71）、`revertWithUnbecomeTest`（L86）、`revertToInitialOnRestartTest`（L110） |
| 正のシナリオ 8 | `actor-tests/src/test/scala/org/apache/pekko/actor/ActorLifeCycleSpec.scala:142-163` | `clearStackedBehaviorOnRestartTest`（L142：`discardOld = false` で積んだスタックが再起動で消えて初期振る舞いへ戻る） |

---

## 2. 不変条件（`val invariant`）

`hot_swap.qnt` は以下の 11 個の安全不変条件の論理積を `val invariant` として定義する。

1. **`liveStackNonEmpty`**：`Idle` または `Receiving` の間、`stack.length() >= 1`（生存中アクターの振る舞いスタックは決して空にならない）。
2. **`stoppedStackEmpty`**：`Stopped` 状態では `stack.length() == 0`（終了時クリーンアップの保証）。
3. **`validBehaviorsOnStack`**：スタック内の全要素が `AllBehaviors`（`0..4`）に属する。
4. **`activeFrameMatchesPhase`**：`Receiving` のときのみ `activeFrame` が有効な振る舞い ID を持ち、それ以外では `-1`。
5. **`dispatchMatchesStackHead`**：`begin_receive` 直後は `activeFrame == stack.head()` かつ `lastDispatched == stack.head()`（`ActorCell.scala:609`）。
6. **`discardOldPreservesLowerFrames`**：`become_replace` / `ctor_become_replace` 直後は、先頭が `lastBecomeTarget` であり、直前スタック `preOpStack` の `tail()`（下位フレーム全体）がそのまま保存される（`ActorCell.scala:622`）。
7. **`pushPreservesAllPreviousFrames`**：`become_push` / `ctor_become_push` 直後は、長さが `+1`、先頭が `lastBecomeTarget`、`tail()` が `preOpStack` と一致する（`ActorCell.scala:622`）。
8. **`unbecomeRevertsToTailOrInit`**：`unbecome` 直後は、`preOpStack` の長さが 1 以下なら `List(InitBehavior)`、2 以上なら `preOpStack.tail()` になる（`ActorCell.scala:632-633`）。
9. **`finishConstructPreservesCtorBecome`**：`finish_ctor` 直後は、コンストラクタ内 `become` が無ければ `List(InitBehavior)`、あれば `preOpStack` をそのまま保つ（`ActorCell.scala:651`）。
10. **`restartClearsBehaviorStack`**：`restart` 直後は `phase == "Constructing"` かつ `stack == List()`（旧世代のスタックが残らない、`ActorCell.scala:739`）。
11. **`resumePreservesBehaviorStack`**：`resume` 直後は `phase == "Idle"` かつ `stack == preOpStack`（`FaultHandling.scala:136-153`）。

---

## 3. わざと壊した版で違反を返すこと（恒真でないことの確認）

`hot_swap.qnt` 内の 6 本の負の対照 `run bug*Test` が、それぞれ意図的に壊した遷移で対応する不変条件（および `invariant`）を `false` にすることを `quint test` で毎回検証する。

| 負の対照 `run` | 注入した欠陥（`bug` 引数） | 違反する不変条件 |
| :--- | :--- | :--- |
| `bugDiscardDropsAllTest` | `"discard_drops_all"`（`discardOld=true` で `List(b)` にし下位フレームを捨てる） | `discardOldPreservesLowerFrames`、`invariant` |
| `bugPushReplacesTopTest` | `"push_replaces_top"`（`discardOld=false` なのに先頭を上書きする） | `pushPreservesAllPreviousFrames`、`invariant` |
| `bugUnbecomeEmptiesTest` | `"unbecome_empties"`（深さ 1 の `unbecome` で初期振る舞いへ戻さず空にする） | `liveStackNonEmpty`、`unbecomeRevertsToTailOrInit`、`invariant` |
| `bugCtorAlwaysPushesInitTest` | `"ctor_always_pushes_init"`（コンストラクタ内 `become` 後にも `InitBehavior` を上に積む） | `finishConstructPreservesCtorBecome`、`invariant` |
| `bugRestartKeepsStackTest` | `"restart_keeps_stack"`（再起動時に `behaviorStack` を空にしない） | `restartClearsBehaviorStack`、`invariant` |
| `bugDispatchUsesInitTest` | `"dispatch_uses_init"`（`receiveMessage` が `stack.head()` でなく `InitBehavior` を呼ぶ） | `dispatchMatchesStackHead`、`invariant` |

---

## 4. 各 action が少なくとも 1 回起きること（到達性）

`step` に含まれる全 11 action（`ctor_become_replace`, `ctor_become_push`, `finish_ctor`, `begin_receive`, `become_replace`, `become_push`, `unbecome`, `finish_receive`, `restart`, `resume`, `stop`）は、`allActionsReachableTest` が単一トレース内で全 11 種を実行し、`seenActions == AllActionNames and invariant` を満たすことで到達性を確認する。

---

## 5. 検査の大きさと見られないもの

### 検査の大きさ
- 振る舞い ID 集合：`AllBehaviors = {0, 1, 2, 3, 4}`（`InitBehavior = 0`、差し替え候補 4 種で `HotSwapSpec.scala:38, 58` の 4 回連続 `become` を再現）
- 最大スタック深さ：`MaxStackDepth = 6`
- 1 受信ターン内の最大操作回数：`MaxOpsPerReceive = 4`
- 実行検査：
  - `bash scripts/quint-check-specs.sh crates/actor/kernel/specs/interface/hot_swap_contract.qnt`（`typecheck` + `quint test` 全 17 `run` + `quint run --invariant=invariant --max-steps=20 --max-samples=10000`）
  - 追加シミュレーション：`quint run --invariant=invariant --max-steps=30 --max-samples=20000`
- 実測結果（`heavy-queue` 経由で実行）：
  - `bash scripts/quint-check-specs.sh crates/actor/kernel/specs/interface/hot_swap_contract.qnt`：`typecheck`・`quint test`（**17 passing (293ms)**、正のシナリオ 10 本＋全 action 到達確認 1 本＋負の対照 6 本）・`quint run --invariant=invariant --max-steps=20 --max-samples=10000` すべて通過。
  - 追加シミュレーション `./node_modules/.bin/quint run --invariant=invariant --max-steps=30 --max-samples=20000 --verbosity=2 crates/actor/kernel/specs/interface/hot_swap_contract.qnt`：`[ok] No violation found (179ms at 111732 traces/second)`、`Trace length statistics: max=31, min=3, average=9.04`（再現シード：`--seed=0x402ca9ad17ad0d52 --backend=rust`）。

### このモデルで見られないもの（抽象化境界）
- **クロージャ捕捉状態・メッセージ値の中身**：各振る舞いは整数 ID（`0..4`）に抽象化しており、クロージャ内部の可変状態や返信メッセージの組み立て・`sender()` 解決はモデル外（Opus 側の Rust MBT 再生で実アクターに対して検証する）。
- **スタック深さ 7 以上・1 受信内 5 回以上の連続操作**：状態空間の有界化のため `MaxStackDepth = 6`・`MaxOpsPerReceive = 4` に制限している。
- **コンストラクタ内での `unbecome()`・コンストラクタ失敗・`preRestart`/`postRestart` 内での `become`/`unbecome`**：`HotSwapSpec` / `ActorLifeCycleSpec` の範囲（コンストラクタ内 `become`、受信中 `become`/`unbecome`、再起動時のスタッククリア）に焦点を絞っている。
- **複数アクター間の親子停止待ち・`Stash` との相互作用・`aroundReceive` での例外捕捉の詳細**：別仕様（`actor_termination.qnt`・`bounded_stash.qnt`・`post_restart_supervision.qnt`）の責務とし、単一アクターの振る舞いスタックに集中させている。
- **スレッド安全性（他スレッドからの不正な `become` 呼び出し）**：`ActorCell.scala:109-110` が非スレッドセーフと明記する契約外操作のためモデル化しない。

---

## 6. 見直しと MBT への接続（claude / claude-opus-5-5）

### 見直し（quint-modeling の手順）

- **恒真でないか**：不変条件の多く（6〜11）は、直前の手の更新式を言い直した関係の不変条件で、`bug` 引数の分岐でしか偽にならない。独立に効くのは 1〜5（生存中のスタックが空でない、停止で空、配送が先頭）である。そのため、`bug` の分岐を `"none"` の手でも取る変異を6つ作り（§6.3）、どれも `quint run --invariant=invariant`（seed 0x1539、5000 本×20 手）で違反することを確かめた。
- **各 action が起きるか**：`allActionsReachableTest` が step の11種をすべて通る。
- **本番の関数との対応**：fraktor の `BehaviorStack`（`crates/actor/kernel/src/kernel/actor/behavior_stack.rs`）は初期の `receive` を暗黙の底として持たず、空のスタックで初期の `receive` を走らせる。原典の `unbecome` は深さ1で初期の `receive` に戻すので、配送の先は原典と一致する。コンストラクタの `become` は `pre_start`（再起動では `post_restart` から）が当たる。受信中に panic しても走っている振る舞いを戻す守り（`ActorContext::run_behavior` の `RunningRestore`）があり、resume でスタックが残る。
- **検査の大きさ**：Apalache（`quint verify`）は 6 手で約5秒、10 手で約14秒、12 手で約60秒。`quint-verify/hot_swap_contract.json` は 6 手（深い検査は 10 手）にした。
- **足した run**：`replaceKeepsLowerFramesTest`。`discardOld = true` が初期でない下の振る舞いを残すことを、後の `unbecome` の配送で見る。既存の run では、下の振る舞いが初期の `receive` なので、`discard_drops_all` を配送で見分けられなかった。

### Rust の再生

`crates/actor/bundle/tests/hot_swap_mbt_test.rs` が、`scripts/quint_fixtures/hot_swap.py` の fixture を、ユーザーのガーディアンの下の本物のアクターで再生する。振る舞いは spec と同じ番号（初期の `receive` が 0）で、`Turn` を受けると自分の番号を記録し、その受信の `become`/`unbecome` をして、返るか panic する。ガーディアンの decider は panic の文面で resume と restart を分ける。受信の始まりから終わりまでの手をまとめて1通の `Turn` にし、終わりの手（と run の終わり）で、最後に受けた振る舞い・再起動の数・停止を比べる。

正の run 12本（`bug*Test` の6本は、壊した遷移を起こす呼び出しが再生に無いので外す。理由は `mbt-replays/hot-swap.json`）が通る。

### 負の対照（変異）

| 変異 | 当てる run | 退ける段 |
|:---|:---|:---|
| `discard_drops_all` | `replaceKeepsLowerFramesTest` | 最後の受信で、変異は 0、本物は 1 |
| `push_replaces_top` | `becomeWithStackingMultipleTimesInConstructorTest` | 2通目で、変異は 0、本物は 3 |
| `ctor_always_pushes_init` | `becomeInConstructorTest`、`becomeMultipleTimesInConstructorTest` | 1通目で、変異は 0 |
| `restart_keeps_stack` | `revertToInitialOnRestartTest`、`clearStackedBehaviorOnRestartTest` | 再起動のあとの1通目で、変異は 1、本物は 0 |
| `dispatch_uses_init` | `hotswapWithBecomeTest` | 2通目で、変異は 0、本物は 1 |
| `resume_resets_stack` | `resumePreservesStackTest` | resume のあとの1通目で、変異は 0、本物は 1 |

`bugUnbecomeEmptiesTest` の欠陥（空のスタック）は、fraktor では空が初期の `receive` を表すので、再生では作れない。quint test の run が示す。

### レビューを受けて（PR #1647）

- 到達の run `allActionsReachableTest` は、`step` の分岐を名前で選ぶ `stepBy(name, b)` を通して手を取る。`step` は `stepBy` を呼ぶだけなので、分岐を1つ外すとこの run が落ちる（`resume` の分岐を外した写しで確かめた）。再起動の前に差し替えの振る舞いを2つ（3 と 1）積み、再起動のあとの1通が初期の `receive` に届くことも見る（先頭だけを外す誤りなら 1 に届く）。
- resume の欠陥にも bug 引数（`failAndResumeWith("resume_resets_stack")`）と負の対照の run `bugResumeResetsStackTest` を足し、変異 `resume_resets_stack` をほかの変異と同じ形にした。
- Rust の再生は、送った1通がちょうど1回受けられたことを数えて確かめる。届かない、2回受ける、は配送の食い違いとは別の失敗にする。
