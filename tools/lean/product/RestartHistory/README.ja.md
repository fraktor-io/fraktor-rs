# 監督の再起動の許可を Lean で証明する（#1687）

[English](README.md) | 日本語

`RestartHistory::request_permission`（`crates/actor/kernel-domain/src/supervision/restart_history.rs`）が、Quint の模型 `crates/actor/bundle/specs/interface/restart_permission_contract.qnt` の `requestWith("none", ...)` と同じ答えを返し、同じ状態に進むことを証明する。模型は Pekko v2.0.0 の `FaultHandling.scala:47-86`（`ChildRestartStats.requestRestartPermission`）の行を名指しして書いてあり、Quint Verify と Rust の再生（`restart_permission_mbt_test.rs`）で確かめている。Rust のコードは、判定だけを集めた依存の無い crate `fraktor-actor-kernel-domain` にあり（#1760、オーナーの決定）、Charon は crate 全体を `--lib` で訳す。kernel は判定を呼ぶだけで、上限の公開の型 `RestartLimit` は kernel に残り、domain の `RetryLimit` を持つ。

## 中身

| ファイル | 中身 |
|---|---|
| `Types.lean`・`Funs.lean`・`*External_Template.lean` | Aeneas の出力（手を入れていない）。`extract.sh` で作り直す |
| `TypesExternal.lean` | `Duration` の型。`CoreTime.lean` の模型を使う |
| `FunsExternal.lean` | `Option` の `PartialEq` の模型。`Duration` の `eq`・`partial_cmp`・`saturating_sub` の模型は `CoreTime.lean` にある（Rust の文書から書いた） |
| `Spec.lean` | `restart_permission.qnt` から訳した遷移（`requestRestartPermission`）と不変条件 |
| `Proofs.lean` | 証明。冒頭に、`.qnt` のどの名前をどの定理に訳したかの表がある |
| `Axioms.lean` | 定理の使う公理を出す。CI は `propext`・`Classical.choice`・`Quot.sound` 以外があれば落とす |
| `mutants.py` | Rust のコードか Spec を1か所ずつ壊し、証明が通らないことを確かめる |

## 前提

`request_permission_refines` は3つの前提を置く。

- 数（`count`）が `u32` の最大値より小さい。模型は上限の無い整数で数え、コードは最大値で止まる。
- `now` が 0 ではない。模型の時計は 1 から始まる。
- 保存済みの窓の始まりも 0 ではない（`StartNonZero h`）。定理はこれを次の状態にも保つので、`now` が一度も 0 でなければ成り立つ。時刻 0 で窓を開いた履歴では、次の `now` が 0 でなくてもこの前提を満たさない。

証明はこの3つが成り立つときに限る。Pekko は窓の始まりの 0 を「窓が無い」の印に使う（`FaultHandling.scala:73`）ので、時刻 0 で開いた窓は、Pekko では次の要求で開き直し、fraktor では `Some(0)` として残る。時計は 0 を返しうる（一時停止したテストの実行時の `TokioClock` は、起動の直後に `Duration::ZERO` を返す。`crates/actor/adaptor-tokio/src/tokio_clock_test.rs`）ので、この場合は原典と答えが食い違いうる。

## 流し方

`tools/lean` の lake の project の `RestartHistory` ライブラリで、ほかの証明と Aeneas の release・Mathlib を共有する（置き方は `syn-check/README.md` と同じ）。Lean の実行は `tools/lean/scripts/build.sh` から流し、どの口も Mac 全体で1つのロックを取ってから動く（Lean は Mac 全体で同時1本、#1697・#632）。

手元で流すのは抽出の再生成だけにする（#632）。

```sh
cd tools/lean
scripts/build.sh run bash product/RestartHistory/extract.sh          # 訳し直し（.extract に出る）
cp product/RestartHistory/.extract/Types.lean product/RestartHistory/.extract/Funs.lean product/RestartHistory/
```

証明と公理の確認は Draft の PR の CI（`lean-verify.yml`）が流す。次のブロックはその参考で、手元では流さない。

```sh
scripts/build.sh lake build RestartHistory
scripts/build.sh lake env lean product/RestartHistory/Axioms.lean
```

`mutants.py` は負の対照を確かめたいときだけ流す（`scripts/build.sh run python3 product/RestartHistory/mutants.py`）。`extract.sh` と `mutants.py` は直接流しても、自分で `build.sh` を通ってロックを取る。

## 壊したコードと Spec

`python3 mutants.py` が、下の 9 通りをそれぞれ訳し直して（コードの変異は `crates/actor/kernel-domain` のファイルを壊す） `lake build` する。`Proofs.lean` の証明の誤りだけを KILLED と数え、heartbeat の打ち切りは TIMEOUT、生成物や模型の誤りは BUILD-FAILED と分けて出す。9 通りとも KILLED になる。何も変えない対照（`control`）は通る。

| 名前 | 壊し方 | 原典の行 |
|---|---|---|
| `boundary-exclusive` | 窓の境界を含めない（`<=` を `<`） | 77 |
| `no-reset` | 窓を過ぎても数を 1 に戻さない | 82 |
| `keep-start` | 窓を過ぎても始まりを `now` に替えない | 83 |
| `plain-no-count` | 窓の無い上限で、拒んだ要求を数えない（#485 の形） | 59 |
| `zero-allows` | 上限が 1 未満でも拒まない | 58 |
| `window-unlimited` | 窓があって上限を省いたとき、上限を 1 でなく無限にする | 60 |
| `unlimited-counts` | 上限も窓も無いときに数える | 61 |
| `spec-boundary-exclusive` | Spec の側で窓の境界を含めない | 77 |
| `spec-no-reset` | Spec の側で窓を過ぎても数を 1 に戻さない | 82 |

`window-unlimited` は、以前は `1#u32` と `4294967295#u32` の単一化で heartbeat が尽きて落ちていた。今は既定の上限を目標から取り、`(1#u32).val = 1` の補題で落ちるので、証明の失敗として数える。
