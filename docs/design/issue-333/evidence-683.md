# #683　子の名前順 MBT の実測の記録

- 基点：main `4c8e13ba0625b631c77324fdf3699164218e7f48`
- 試験したコミット：`9a5ce2514`（`j5ik2o/mbt-child-order`）
- 環境：macOS aarch64、cargo 1.100.0（stable）、quint 0.32.0。専用の `CARGO_TARGET_DIR` と `CARGO_BUILD_BUILD_DIR` を使い、すべて `--locked -j2` で実行
- 試験の説明：[issue-333-child-order-reproduction.md](../issue-333-child-order-reproduction.md) の「Quint のトレースを Rust の実装に通す」

## 正：実装がモデルのトレースに一致する

CI と同じ入口を、CI と同じ既定の並列数で 5 回流した。`cargo test --locked -j2 -p fraktor-actor --lib _mbt_test:: -- --ignored`

```
run 1: test result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 1003 filtered out; finished in 3.66s
run 2: test result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 1003 filtered out; finished in 3.59s
run 3: test result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 1003 filtered out; finished in 3.43s
run 4: test result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 1003 filtered out; finished in 3.93s
run 5: test result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 1003 filtered out; finished in 3.27s
```

ビルドを消してから流し直した回の、この試験の 4 件：

```
test kernel::executor::executor_value::tests::stage4a::child_order_mbt_test::rust_rejects_the_trace_that_asks_past_the_first_refusal ... ok
test kernel::executor::executor_value::tests::stage4a::child_order_mbt_test::rust_matches_the_model_trace_for_either_failing_child ... ok
test kernel::executor::executor_value::tests::stage4a::child_order_mbt_test::rust_rejects_the_trace_that_asks_in_registration_order ... ok
test kernel::executor::executor_value::tests::stage4a::child_order_mbt_test::model_history_holds_and_its_order_and_short_circuit_mutants_violate_it ... ok
test result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 1003 filtered out; finished in 3.20s
```

どの回のあとも、一時ディレクトリ `fraktor-child-order-*` は残っていなかった。変異の写しは呼び出しごとに別のディレクトリに置き、`Drop` でそのディレクトリだけを消す。

モデルのトレース（`quint run --mbt --max-steps 2 --max-samples 1 --seed 0x333`）と、実装が状態ごとに示した値は同じである。(a, b) の回数と許否は、(0,0) 許可、(1,1) 許可、(2,1) 拒否の順になる。

## 負：モデルの変異（quint だけで確かめる）

| 変異 | 状態 2 | `--invariant=history` |
|---|---|---|
| なし | (2,1) 拒否 | 終了値 0 |
| 照会を登録順にする（`names.foldl` → `created.foldl`） | (1,2) 拒否 | 終了値 1、`Invariant violated` |
| 拒否後も照会を続ける（`if (not(d.granted)) d else {` → `{`） | (2,2) 拒否 | 終了値 1、`Invariant violated` |

quint はファイルが無いときも終了値 1 を返す（`error: file ... does not exist`）。そこで試験は、終了値に加えて `Invariant violated` の出力があることも確かめる。どちらの変異のトレースも、実装に流すと状態 2 で `State invariant failed` になる（`rust_rejects_*` の 2 件）。

## 負：実装の変異（使い捨てのコピーで確かめる）

`git archive 9a5ce2514` で展開したコピーごとに、`executor_value.rs` に次の置き換えを 1 つだけ入れた。そのうえで `rust_matches_the_model_trace_for_either_failing_child` を流し、終わったらコピーを消した。どちらも終了値 101 で失敗した。

コピーには worktree と別の `CARGO_TARGET_DIR` と `CARGO_BUILD_BUILD_DIR` を使う。cargo はパス依存のソースを package からの相対で記録する。そのため、同じディレクトリを共有すると、変異のビルドが worktree 側でも最新とみなされる。実際に共有したまま流した `check_pr.sh` では、worktree のソースを変えていないのに `issue333_history_*` の 3 件が (2,2) で落ちた。`cargo clean -p fraktor-actor` のあとは成功した。

### 名前で並べ替えない

```diff
@@ -7078,7 +7078,6 @@
           .map(|entry| entry.children.iter().map(|record| (record.name.clone(), record.child.clone())).collect())
           .unwrap_or_default()
       });
-      named_siblings.sort_by(|left, right| left.0.cmp(&right.0));
       let siblings: Vec<ActorRef> = named_siblings.into_iter().map(|(_, child)| child).collect();
       let granted = if restart {
         match strategy.restart_permission() {
```

```
failing A: State invariant failed; Rust observed [ChildOrderState { round: 0, decision: Decision { counts: {0: 0, 1: 0}, granted: true } }, ChildOrderState { round: 1, decision: Decision { counts: {0: 1, 1: 1}, granted: true } }, ChildOrderState { round: 2, decision: Decision { counts: {0: 1, 1: 2}, granted: false } }]
```

### 最初の拒否のあとも照会を続ける

```diff
@@ -7100,7 +7100,6 @@
                 }
                 if !allowed {
                   granted = false;
-                  break;
                 }
               }
               granted
```

```
failing A: State invariant failed; Rust observed [ChildOrderState { round: 0, decision: Decision { counts: {0: 0, 1: 0}, granted: true } }, ChildOrderState { round: 1, decision: Decision { counts: {0: 1, 1: 1}, granted: true } }, ChildOrderState { round: 2, decision: Decision { counts: {0: 2, 1: 2}, granted: false } }]
```

正しい実装は、状態 2 で (2,1) 拒否である。名前で並べ替えない変異は (1,2)、照会を続ける変異は (2,2) になる。どちらの変異でも、状態 0 と 1 はモデルと一致した。

## 正式のゲート

`FRAKTOR_JOBS=2 bash scripts/check_pr.sh`：`pre-PR gates: ALL PASS`（7 分 9 秒）。内訳は fast gates、fmt、workspace の clippy、`cargo test --workspace`（2974 件成功、失敗 0、ignored 15）、no_std の thumbv7em の check、syn-check の試験、crate ごとの syn checker である。ライセンスは `checked: 1364  apache: 696  dual: 0  external: 0  held: 58  missing: 0  errors: 0`。
