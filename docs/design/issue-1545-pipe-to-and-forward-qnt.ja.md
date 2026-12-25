# `#1545` `pipe_to_and_forward.qnt` 設計メモ（Pekko v2.0.0 PipeTo・Forward）

[English](./issue-1545-pipe-to-and-forward-qnt.md) | 日本語

- 対象 issue：[#1545](https://github.com/fraktor-io/fraktor-rs/issues/1545)（`PipeToSpec`・`ForwardActorSpec` の非同期転送と `sender` 保持）
- 作成系統・モデル：`antigravity / gemini-4-neon-medium`
- 原典参照：Apache Pekko `v2.0.0`（commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`、`git -C <pekko-checkout> show v2.0.0:<path>`）。fraktor 側の Rust コードは参照せず、原典のみからモデル化した。
- Quint 仕様：`crates/actor/bundle/specs/interface/pipe_to_and_forward_contract.qnt`
- Quint 検証登録：`quint-verify/pipe_to_and_forward_contract.json`（1 件 1 ファイル、`#1341` 規約準拠）

---

## 1. 原典 Pekko v2.0.0 の行との対応

| モデル要素 | 原典（Pekko v2.0.0）の場所と行 | 原典の振る舞い |
| :--- | :--- | :--- |
| `startPipe` / `completePipeSuccessWith` / `completePipeFailureWith`（`ActorRef`） | `actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36, 43-47` | `future.andThen { case Success(r) => recipient ! r; case Failure(f) => recipient ! Status.Failure(f) }`。既定 `sender = Actor.noSender`、明示／暗黙 `sender` はそのまま転送 |
| `startPipe` / `completePipeSuccessWith` / `completePipeFailureWith`（`ActorSelection`） | `PipeToSupport.scala:37-42, 48-52` | `ActorSelection` 宛も同じく成功値・`Status.Failure(f)` を指定 `sender` 付きで転送 |
| `forwardHopWith` | `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:162` | `def forward(message: Any)(implicit context: ActorContext): Unit = tell(message, context.sender())` — 中継アクターを挟んでも元 `sender()` を保持 |
| `sendTellChain` / `sendAskChain` / `replierReply` | `actor-tests/src/test/scala/org/apache/pekko/actor/ForwardActorSpec.scala:26-60` | 3 段転送チェーン（`Forwarder1 -> Forwarder2 -> Forwarder3 -> Replier`）で `tell` の `replyTo` および `ask` の `PromiseActorRef` を保持し、`Replier` の `sender() ! x` が元送信者へ届く |
| 正のシナリオ群 | `actor-tests/src/test/scala/org/apache/pekko/pattern/PipeToSpec.scala:29-102`、`ForwardActorSpec.scala:45-60` | `pipeToActorRefSuccessAndSenderTest`、`pipeToActorRefFailureTest`、`pipeToSelectionSuccessFailureAndSenderTest`、`pipeToStoppedTargetDeadLettersTest`、`forwardOnTellTest`、`forwardOnAskWithPipeToTest` |

---

## 2. 不変条件（`val invariant`）

1. **`validForwardHop`**：転送中ホップ `fwdHop` は常に `{0, Forwarder1, Forwarder2, Forwarder3, Replier}` の範囲内。
2. **`pipeSuccessDeliversValueAndSender`**：`complete_pipe_success` 直後は、宛先が生存していれば `kind == "Value"`・`sender == prePipeSender`・`via == prePipeTargetKind` で配送され、停止済みなら `deadLetters + 1` かつ `lastDeadLetterSender == prePipeSender`。
3. **`pipeFailureWrapsStatusFailureAndSender`**：`complete_pipe_failure` 直後は、宛先が生存していれば `kind == "StatusFailure"`・`sender == prePipeSender`・`via == prePipeTargetKind` で配送され、停止済みなら `deadLetters + 1` かつ `lastDeadLetterSender == prePipeSender`。
4. **`forwardPreservesOriginalSender`**：`forward_hop` 直後は、次ホップが生存していれば `fwdSender == preFwdSender == fwdOrigin` かつ中継アクター（`Forwarders`）で上書きされておらず、次ホップが停止済みなら `deadLetters + 1` かつ `lastDeadLetterSender == preFwdSender`。
5. **`replyReachesOriginalSender`**：`replier_reply` 直後は、元送信者が生存かつ非 `NoSender` なら元送信者へ `Value` が届き（`OriginAsk` なら `askCompleted == true`）、そうでなければ `deadLetters + 1`。

---

## 3. わざと壊した版で違反を返すこと（恒真でないことの確認）

| 負の対照 `run` | 注入した欠陥（`bug` 引数） | 違反する不変条件 |
| :--- | :--- | :--- |
| `bugForwardOverwritesSenderTest` | `"forward_overwrites_sender"`（`forward` が中継アクター ID で `sender` を上書き） | `forwardPreservesOriginalSender`、`invariant` |
| `bugPipeDropsFailureTest` | `"pipe_drops_failure"`（Future 失敗時に何も送らず捨てる） | `pipeFailureWrapsStatusFailureAndSender`、`invariant` |
| `bugPipeRawFailureTest` | `"pipe_raw_failure"`（`Status.Failure` で包まず生エラーを送る） | `pipeFailureWrapsStatusFailureAndSender`、`invariant` |
| `bugPipeDropsSenderTest` | `"pipe_drops_sender"`（指定された `sender` を `NoSender` に落とす） | `pipeSuccessDeliversValueAndSender`、`invariant` |

---

## 4. 各 action が少なくとも 1 回起きること（到達性）

`allActionsReachableTest` が単一トレース内で `step` の全 8 action（`start_pipe`, `complete_pipe_success`, `complete_pipe_failure`, `send_tell_chain`, `send_ask_chain`, `forward_hop`, `replier_reply`, `stop_actor`）をすべて実行し、`seenActions == AllActionNames and invariant` を満たすことで到達性を確認する。

---

## 5. 検査の大きさと見られないもの

### 検査の大きさ
- アクター構成：送信者 3 種（`NoSender=0`, `OriginTell=1`, `OriginAsk=2`）、3 段転送チェーン（`Forwarder1..3`）、終端応答者（`Replier=6`）、宛先種別 2 種（`"ActorRef"`, `"ActorSelection"`）。
- `run` 11 本（正のシナリオ 6 本＋全 action 到達確認 1 本＋負の対照 4 本）。
- 実行検査：`quint typecheck`・`quint test`・`quint run --invariant=invariant --max-steps=30 --max-samples=20000`・`bash scripts/quint-check-specs.sh`・`python3 scripts/mbt_registry.py check`。
- 実測結果：`quint typecheck` 成功、`quint test` 11/11 passing（347ms）、`quint run --invariant=invariant --max-steps=30 --max-samples=20000` 違反なし（1153ms・17346 traces/s・Trace length `max=31, min=31, average=31.00`・`--seed=0x9c27705bea13363d --backend=rust`）、`bash scripts/quint-check-specs.sh` 通過（exit 0）、`python3 scripts/mbt_registry.py check` 通過（exit 0）。

### このモデルで見られないもの（抽象化境界）
- **複数本の並行 `PipeTo` / 複数本の並行 `forward` チェーンのインターリーブ**：状態空間を抑えるため、同時進行する `PipeTo` と `forward` は各最大 1 本としている。
- **`ActorSelection` のワイルドカード複数一致（`*` / `?`）と再帰的パス解決**：1 宛先の解決成功／停止済み（未到達 `DeadLetters`）の 2 値に抽象化している。
- **`CompletionStage` の `null` 成功値（`PipeToSupport.scala:59`）と Java/Scala DSL の構文差**：Rust の `Result` / `Option` への対応は Rust 側試験で検証し、モデルでは成功値／失敗値の 2 値に絞っている。
- **`ask` のタイムアウトと `PromiseActorRef` 停止競合**：既覆いの `ask_start.qnt`・`ask_reply.qnt`・`actor_selection_ask.qnt` の責務とし重複させない。

---

## 6. 見直しと MBT への接続（claude / claude-opus-5-5）

### 見直し（quint-modeling の手順）

- **恒真でないか**：不変条件の2〜5は、直前の手の更新式を言い直した関係の不変条件で、`bug` 引数の分岐でしか偽にならない。そのため、`bug` の分岐を `"none"` の手でも取る変異を4つ作り（下の表）、どれも `quint run --invariant=invariant`（seed 0x1545、5000 本×20 手）で違反することを確かめた。元の仕様は同じ条件で違反しない。
- **各 action が起きるか**：`allActionsReachableTest` が step の9種の手をすべて通る。
- **レビューで直した点**（PR #1694）：
  - 転送中のメッセージを持つアクターを止めると、そのメッセージは元の送り手のまま dead letters へ行き、連鎖はそこで終わる（原典の `Mailbox.cleanUp`、fraktor の `queued_to_dead_letters`）。以前の `stopActor` は生死だけを変え、止まったアクターがそのまま転送や返信を続けられた。`stopActor` がメッセージを dead letters へ送るようにし、`forwardHopWith`・`replierReply` は生きている持ち手からだけ取るようにした。不変条件 `chainHolderAlive`・`stopDeadLettersChainMessage` と、run `stopChainHolderDeadLettersTest` を足した。
  - 止まった入口への `ask` は、返信を待たずにすぐ失敗する（一時の参照で待たない）。これは `ask_start.qnt` が持つので、`sendAskChain` は生きている入口にだけ取る。
  - `ForwardActorSpec` L56-59 は `chain.ask(ExpectedMessage).pipeTo(testActor)` で、`ask` の返信そのものを、送り手なし（`pipeTo` の既定の `Actor.noSender`）で試験のアクターへ送る。以前の run は、返信のあとに別の値の pipe を始めていた。手 `pipeAskReply` を足し、完了した `ask` の返信を `OriginTell`（試験のアクター）へ送り手 0 で届けるようにした。不変条件 `askReplyPipedWithoutSender` で縛る。
- **本番の関数との対応**：fraktor の `pattern::pipe_to`・`pipe_to_selection`（`crates/actor/kernel/src/kernel/pattern/pipe.rs`）は、値をそのまま、失敗を `Status::failure` で、渡された送り手から送る。`ActorRef::forward` は受けたメッセージの送り手のまま送る。原典の `NoSender` は、fraktor では系の dead letters を送り手にすることに当たる。
- **検査の大きさ**：Apalache（`quint verify`）は、レビューの直しのあとで 6 手が約3秒、8 手が約6秒（`quint-verify/pipe_to_and_forward_contract.json` の上限 60 秒・90 秒の半分を下回る）。

### Rust の再生

`crates/actor/bundle/tests/pipe_to_and_forward_mbt_test.rs` が、`scripts/quint_fixtures/pipe_to_and_forward.py` の fixture を本物の系で再生する。アクターは仕様の番号どおりで、2 は `ask` の一時の参照（受け手が最初に見た送り手）。

- 中継と受け手は、親のアクターの子にする。子の停止は system message として子のメールボックスに入り、待っているメッセージより先に処理されて、待つメッセージは dead letters へ行く。最上位のアクターの `ActorSystem::stop` は守護者を通るので、待つメッセージのほうが先に処理される（原典も同じ）。
- `forwardHopWith`・`replierReply` は `ActorSystem::run_one` で、持ち手にメッセージを1通ずつ渡す。系を空になるまで回すのは、モデルで転送中のメッセージが無い段だけ。転送中に持ち手でないアクターを止める段は、空になるまで回すと連鎖も進んでしまうので、再生しない（再生する run には無く、来たら再生が止まる）。
- `startPipe` は、試験が後で完了させる future で `pipe_to`・`pipe_to_selection` を呼ぶ。future はその呼び出しの中で1度 poll される。再生では、pipe が待ちのままで何も送らないことを確かめる。`completePipe*` は future を完了させて pipe を起こし、pipe が結果を送る。
- `ask` の返信の段では、`AskFuture` の結果が連鎖のメッセージそのものであることを確かめてから、返信の配送として数える。`pipeAskReply` は `AskFuture::pipe_to` で、fraktor は `noSender` の代わりに何もしない一時の参照から送る。再生ではそれを送り手 0 と数える。

モデルで転送中のメッセージと実行中の pipe が無い段で、最後の配送（種類・送り手・宛先）、dead letters の数と最後の送り手、元の送り手が受けた返信の数、`ask` の完了を比べる。`via` は、どちらの道で送ったかを手が決めるので、比べない。

正の run 8本（`bug*Test` の4本は、壊した遷移を起こす呼び出しが再生に無いので外す。理由は `mbt-replays/pipe-to-and-forward.json`）が通る。

### 負の対照（変異）

変異ごとに、退ける段の手と、そこで変異が期待する配送と本物の配送を決めて照らす（ほかの段や別の形の食い違いでは退けたことにしない）。

| 変異 | 当てる run | 退ける段 |
|:---|:---|:---|
| `forward_overwrites_sender` | `forwardOnTellTest` | 返信の段で、変異は宛先 5（最後の中継）、本物は 1 |
| `pipe_drops_failure` | `pipeToActorRefFailureTest` | 失敗の pipe で、変異は配送なし、本物は `Status` の失敗 |
| `pipe_raw_failure` | `pipeToActorRefFailureTest` | 失敗の pipe で、変異は生のエラー、本物は `Status` の失敗 |
| `pipe_drops_sender` | `pipeToActorRefSuccessAndSenderTest` | 2本目の pipe で、変異は送り手 0、本物は 1 |
