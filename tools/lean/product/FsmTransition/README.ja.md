# FSM 終了・遷移の純粋判定を Lean 4 で証明する（#1705）

[English](README.md) | 日本語

`crates/actor/kernel-domain/src/fsm/` の純粋判定（`FsmTerminationDecision::decide`・`FsmTransitionDecision::decide`・`FsmMachineState::terminate`・`FsmMachineState::make_transition`）が、Quint 模型 `crates/actor/bundle/specs/interface/fsm_termination_contract.qnt`（不変条件 5 件・遷移 6 件）と `crates/actor/bundle/specs/interface/fsm_transition_contract.qnt`（分類 P の不変条件 4 件・遷移 4 件）を満たすことを Lean 4 で証明する。

停止リスナへの非同期 `Terminated` 通知競合（分類 M）は Quint と MBT の受け持ちであり、ここでは扱わない。

## 構成

| ファイル | 中身 |
|---|---|
| `Spec.lean` | `fsm_termination.qnt` と `fsm_transition.qnt`（分類 P）から翻訳した仕様と不変条件 |
| `Proofs.lean` | Aeneas が `fraktor-actor-kernel-domain` から抽出した `RestartHistory.Funs` に対する精緻化・不変条件保存証明（冒頭に Quint 項目との対応表） |
| `Axioms.lean` | 全定理の公理検査（`propext`・`Classical.choice`・`Quot.sound` のみ） |
| `mutants.py` | Rust 判定・Spec を 1 箇所ずつ壊して証明が落ちることを確かめる負の対照 |

## 実行

手元で流すのは抽出の再生成だけにする（#632）。証明と公理の確認は Draft の PR の CI（`lean-verify.yml`）が流す。下の 1 つ目のブロックはその参考で、手元では流さない。

```sh
# CI が流す（参考。手元では流さない）
tools/lean/scripts/build.sh lake build FsmTransition
tools/lean/scripts/build.sh lake env lean FsmTransition/Axioms.lean
```

`mutants.py` は負の対照を確かめたいときだけ流す。`tools/lean/scripts/build.sh` のロックの中で動く。

```sh
tools/lean/scripts/build.sh run python3 tools/lean/product/FsmTransition/mutants.py
```
