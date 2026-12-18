# #333　all-for-one の短絡でどちらの子の履歴が増えるか

固定 main `91de2a376d78b57736d2475ae1a225f6640de729` で、通常の親の下に b、a の順で子を作り、a のメッセージ処理を 2 回失敗させた。上限 1、時間窓なし。2 回目の判断直後に親の表から読んだ再試行回数は **a が 1、b が 2** だった。Pekko v2.0.0 の実装から導かれる期待は **a が 2、b が 1**。Pekko 側の値はソースから求めた。

| Rust での生成順 | 作成後 (a, b) | 初回の再起動後 | 2 回目の判断直後 | 停止処理完了後 |
|---|---|---|---|---|
| a → b（対照） | (0, 0) | (1, 1) | (2, 1)　成功 | 両者終了 |
| b → a（再現） | (0, 0) | (1, 1) | (1, 2)　期待 (2, 1) で失敗 | 両者終了 |

## 短絡の根拠

Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）の通常時・停止中の子の表は名前をキーとする `TreeMap`。どちらの `stats` も、値をその順に走査して `ChildRestartStats` を取り出す。親は失敗を扱う際に `getAllChildStats = childrenRefs.stats` を監督戦略へ渡す。[ChildrenContainer.scala L62–66, L120–138, L173–201](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala#L62-L66) ／ [Children.scala L228](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L228) ／ [親の handleFailure 呼び出し](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L314)

上限 1、時間窓なしでは、許可を求められた子は先に回数を増やし、増やした値が 1 以下なら許可する。初回は a、b ともに許可。2 回目は名前順の先頭 a が 2 になって拒否し、`forall` がそこで終了する。b は照会されず 1 のまま。上限 0 は加算前に拒否するため、この観測には使えない。[FaultHandling.scala L58–59](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala#L58-L59) ／ [同 L562–565](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala#L562-L565)

固定 main の `executor_value.rs` は `ParentEntry.children` に子を追加し（L198, L2221）、`children_of` が同じ順で返す（L773 以下）。`apply_directive` は各子の履歴を書き戻してから拒否でループを抜ける（L4918–4935）。このため b が先に作られると、失敗した a より先に b が拒否する。通常の親を一段設けたのは、名前でソートする `top_level_actors`（L1916–1928）を通る別経路と区別するためである。[固定 main の executor_value.rs](https://github.com/fraktor-io/fraktor-rs/blob/91de2a376d78b57736d2475ae1a225f6640de729/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4911-L4954)

監査 `work/584-audit-remaining-confirmed.md` の「設計監査3、同9の『判断5』」はこの差を #333 に対応づけた。§11.13.5 の名前順への訂正は #300 の設計変更（`be66057`）。#363 は差の一覧に、その訂正と、以前からある実装差を #333 で戻す方針を反映した。上表はこの設計を期待値として固定 main で実測した結果である。[設計 §11.13.5](https://github.com/fraktor-io/fraktor-rs/blob/91de2a376d78b57736d2475ae1a225f6640de729/docs/design/issue-234-multithread-executor.md#L3026-L3035) ／ [#363](https://github.com/fraktor-io/fraktor-rs/pull/363) ／ [#333](https://github.com/fraktor-io/fraktor-rs/issues/333)

## 観測点

Rust の検査では手動実行器で a の失敗を処理し、次に親が Failed を処理したところで止める。親に通常メッセージ tick を置くと、その親のターンを run_one で区切れる。停止要求を出した親の表にまだ残る各 ChildRecord を ActorRef で引き、history.count() を (a, b) の固定順で保存する。最後にキューを空にして両者の終了も確認する。既存の kill_restarts_all_siblings_when_permitted_and_stops_them_when_exhausted は固定 main で成功（1 passed）。両者の再起動と終了はどちらの順でも同じなので、この既存テストだけでは差が出ない。

許可判断の後、別のループが全員への停止要求、または失敗した子以外への Suspend と全員への Recreate を送る。子の終了フックに渡す兄弟列も別の観測対象である。これらの順を調べる場合は親の送信時点の宛先列、フック引数の列をそれぞれ記録する。今回の表から子側の処理順・配送順は推定できない。

Quint の actor_termination.qnt は子を集合で持ち（L250, L360）、監督の許可には共有予算 b.restarts を使う（L331, L692–693）。各 actor の restarts は再生成時に増える値（L581）で、拒否要求を数えない。名前順の短絡をモデルで検査するには、親に登録された各子の識別子・名前・再試行回数を保持し、判断の前後で子別の値を比較できるようにする。決定的な run は b→a と登録して双方 1 に達した状態からもう一度失敗させ、停止を適用して記録を消す前に (2, 1) を確認する。この検査にシステムメッセージの配送順は必要ない。既存の終了モデルはソースを照合した。[固定 main の actor_termination.qnt](https://github.com/fraktor-io/fraktor-rs/blob/91de2a376d78b57736d2475ae1a225f6640de729/crates/fraktor-actor/specs/actor_termination.qnt#L692)

## 固定した Rust 試験

基点は main `4217dd25dd80b73a91ed18eab5a74e6d76bc078f`。試験のコミット
`d905919cf35d7ca3057a96db7ded7b1ccaa13d49` で次を実行すると、順序の差を検出する7件が失敗し、対照3件が成功する。
実装 `1bdb5abc597ebd2c03354d8d1c9a12eccbec1ccd` でも同じ試験を実行し、10件の成功を確認する。

```sh
cargo +stable test --locked -j 2 -p fraktor-actor --lib issue333
```

試験は a・b のどちらを失敗させても履歴を (a,b) の順に観測する。許可切れと明示的な Stop は全員に
Terminate を送り、明示的な Stop は履歴を消費しない。親の通常停止、トップレベルの既存の名前順、
公開の参照解決は対照で観測する。Rust テストは
[executor_value_test.rs](../../crates/fraktor-actor-kernel/src/kernel/executor/executor_value_test.rs) にある。

## 監督の入口と、順序を変える箇所

設計上の変更点は二つある。通常の親の all-for-one 判断では、親の表から **登録名で昇順に並べた子参照のスナップショット**を一度取り、許可判定と、その結果に応じた全員への送信で共用する。子の終了フックでは、終了した子を外した後に、フック引数として渡す兄弟を名前順にする。根拠は #300 の設計 §11.13.5 と、それを記録した #363 である。[既存設計](https://github.com/fraktor-io/fraktor-rs/blob/91de2a376d78b57736d2475ae1a225f6640de729/docs/design/issue-234-multithread-executor.md#L3010-L3037) ／ [差分の位置づけ](https://github.com/fraktor-io/fraktor-rs/pull/363)

| 入口（固定 main の executor_value.rs） | 対象と必要な処理 |
|---|---|
| 親のメールボックスで Failed を受ける handle_failed（L4676 以下） | 現世代の子か確かめ、choose_decision を経て apply_directive に入る。親が適用する戦略と生成時に指定した戦略のどちらから all-for-one を選んでも、通常の親では同じ表を使う。 |
| 親がメールボックスを持たない inline_decide（L4716 以下） | 関数参照など表のある親の all-for-one、および user guardian 下で生成時の戦略が選ばれた場合は表の経路（L4911 以下）。guardian 自身の戦略で最上位に適用する場合だけ専用分岐（L4877 以下）に入り、top_level_actors は既に名前で整列する。後者の列は二つの登録元の和集合で、履歴の保存先も登録元による。 |
| Restart を許可（L4914–4948） | 親の表に記録された全ての子参照を名前順に走査する。停止処理中や、閉じて終了通知を待つ記録も候補。全員許可なら先頭から各子について、失敗した本人には Recreate、他の子には Suspend の直後に同じ子へ Recreate を要求する。 |
| Restart を拒否、または明示的な Stop（L4931–4953） | 拒否ではその子の履歴を書き戻して照会を打ち切る。明示的な Stop では全員の履歴を据え置く。いずれも停止要求は**全員**を先頭から回る。表の経路では stop_from_context が dying に記録して stop を呼ぶ。通常の子の stop は直接 Terminate を mailbox に送る（L2828–2857）。 |
| 子の終了通知（L2968–3030） | 親が remove_child した後、その親の戦略にフックがあり、親が作成済みなら呼ぶ。引数は終了した子自身と、残る兄弟の列。戦略種別は問わず、個別に子を止めた場合も対象となる。ここで制御するのは **1 回のフックに渡す列**。複数の終了通知を親が受け取る順は別に決まる。 |

表の経路では ChildRecord.name がソートキー、ChildRecord.child が履歴を読み書きする識別子である。判断中に参照の複製を持てば、各照会で元の子の履歴を書き戻せる。上限・時間窓ごとの既存の計算はそのまま使える。元の Vec を並べ替えると、一般の列挙、親の通常停止や再起動で生き残った子に通知する順まで変わる。整列するのは上の二つの呼び出し先向けの一時列だけとする。内部の通常列挙と公開 API の名前検索、親の通常終了による子への停止要求、one-for-one の判定は変更対象外である。[固定 main の表と列挙](https://github.com/fraktor-io/fraktor-rs/blob/91de2a376d78b57736d2475ae1a225f6640de729/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L769-L784)

フックの**対象集合**には別の境界がある。Pekko は終了した子を除いた表の children を渡す。固定 main は open_children_of で has_cell を満たす兄弟に絞る。セルを一時的に取り出している子もこの条件から外れる。#333 で順だけ直す設計では、現在のフィルターをフックにだけ適用し、その結果を整列する。閉じた兄弟に対しても Pekko と引数の集合を一致させるには、この条件を別に検討する必要がある。許可判断にこのフィルターを流用すると、表に残る子の履歴を飛ばしてしまう。[Pekko のフック呼び出し](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L327-L335) ／ [children の取得](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L46)

### 親からの送信とフック引数の実測

表は通常のメールボックスを持つ子に対する送信呼び出しの順。a と b の間の受信・実行完了の順序は検査していない。Recreate の前に Suspend を送るかは、子ごとに決まる。[Pekko の restartChild](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala#L447-L451)

| 検査 | 固定 main で観測 | Pekko のソースから導く期待 |
|---|---|---|
| b → a を登録、a の初回失敗 | b.Suspend → b.Recreate → a.Recreate | a.Recreate → b.Suspend → b.Recreate |
| 同じ a の 2 回目の失敗 | b.Terminate → a.Terminate | a.Terminate → b.Terminate |
| a → b を登録した対照 | 初回も 2 回目も右列どおり | 初回 a.Recreate → b.Suspend → b.Recreate、次回 a.Terminate → b.Terminate |
| b → a → c を登録、c だけを通常停止 | c のフック引数 [b, a] | c のフック引数 [a, b] |

親の表から c を除いた後も順を区別できるよう、フックの例には生存する兄弟を 2 人置いた。フックは引数を記録して戻り、検査側がその値を比較する。c を止める手順は、通常停止時の配送に変更を加えずにこの引数を観測する手段である。明示的な Stop と guardian 専用経路については、上の入口表はコードの照合結果である。

固定した Rust 試験では上表に加え、失敗子が b の場合と明示的な Stop の送信順を比較する。

## Quint で名前順と短絡を検査する

[独立モデル child_order.qnt](../../crates/fraktor-actor/specs/child_order.qnt) は通常の親、名前 a と b の 2 子、上限 1、時間窓なしに絞る。登録列は [b, a]。名前の順位を a=0、b=1 と置いて比較し、許可を求める子の列を作る。1 ステップは親の判断 1 回で、前回の子別回数を引き継ぎ、許否だけ true に戻す。fold が最初の拒否に達した後は、後続の子の履歴にアクセスせず、判断結果を引き継ぐ。拒否時に全員止まることだけを調べると、下の 3 行を区別できない。

| Quint 0.32.0 の検査 | 1 回目の (a,b)・許否 | 2 回目の (a,b)・許否 | history の結果 |
|---|---|---|---|
| 名前順で短絡 | (1,1) 許可 | (2,1) 拒否 | 成功、終了値 0 |
| 照会を登録順に反転 | (1,1) 許可 | (1,2) 拒否 | State 2 で違反、終了値 1 |
| 名前順のまま拒否後も次の子に照会 | (1,1) 許可 | (2,2) 拒否 | State 2 で違反、終了値 1 |

3 件とも型検査に成功した。固定 seed の決定的な 2 ステップを実行した結果である。2 変異の違いは順序と短絡のいずれか一方だけ。短絡を外した変異でも拒否の結果は保持する。次のコマンドを worktree のルートで実行すれば、一時ディレクトリで同じ反例を得られる。

```sh
set -euo pipefail
f="$PWD/docs/design/issue-333/child_order.qnt"
T=$(mktemp -d) || exit 1
cd "${T:?}"
mkdir model reversed eager
cp "$f" model/child_order.qnt
sed 's/names.foldl/created.foldl/' "$f" > reversed/child_order.qnt
sed 's/if (not(d.granted)) d else {/{/' "$f" > eager/child_order.qnt
for variant in model reversed eager; do
  model="$variant/child_order.qnt"
  quint typecheck "$model"
  result=0
  quint run "$model" --backend=typescript --invariant=history --max-steps=2 --max-samples=1 --seed=333 --verbosity=2 || result=$?
  printf '%s: exit=%s\n' "$variant" "$result"
  if [ "$variant" = model ]; then
    test "$result" -eq 0
  else
    test "$result" -eq 1
  fi
done
```

この局所モデルが検査するのは、判断直後の許否と子別回数である。動的な生成・削除、世代交代、時間窓、送信、フック、並行配送は Rust 側の観測または別の検査を要する。既存 CI の actor_termination.qnt の共有予算は、これらの子別回数への対応関係を持たない。独立モデルを設計資料に置くことで、CI の終了モデルの予算や既存の到達経路を変更せずに二つの変異を検査できる。

#444 は閉じた子への停止要求を送る経路を扱う。終了フックに渡す兄弟の集合の差は別の条件であり、独立した追跡先は確認できていない。今回の修正はフックに渡す順だけに適用する。

## Quint のトレースを Rust の実装に通す

上の独立モデルが生むトレースを、quint-connect で実際の executor に流す。基点は main `4c8e13ba0625b631c77324fdf3699164218e7f48`。試験は [stage4a/child_order_mbt_test.rs](../../crates/fraktor-actor-kernel/src/kernel/executor/stage4a/child_order_mbt_test.rs) にあり、既存の #333 試験の `Siblings`（b → a の順に作る通常の親、`all_for_one(1)`、時間窓なし）と、cfg(test) で親の表から読む子別の `history.count()`、親の送信の記録をそのまま使う。製品コード、CI、quint-connect の共通の入口（`run_mbt`）は変えていない。モデルにも手を入れていない。

モデルの 1 ステップは、同じ子が失敗したあとの親の判断 1 回である。ドライバーは親のターンが終わった時点、子が親から送られたシステムメッセージを処理する前に、(a, b) の回数を読む。`granted` は親の送信から読む。両方に Recreate なら許可、両方に Terminate なら拒否とし、それ以外は誤りにする。`round` と初期状態の `granted = true` はドライバー側の数え方である。モデルは失敗する子を決めないので、a と b のどちらを失敗させても同じトレースに合うことを確かめる。

| 試験 | 入力 | 期待 |
|---|---|---|
| `model_history_holds_and_its_order_and_short_circuit_mutants_violate_it` | モデルと 2 つの変異に `quint run --invariant=history` | モデルは終了値 0、登録順の変異と短絡なしの変異は 1 |
| `rust_matches_the_model_trace_for_either_failing_child` | モデルのトレース | a、b のどちらの失敗でも、Rust の 3 状態が (0,0) 許可、(1,1) 許可、(2,1) 拒否でモデルと一致 |
| `rust_rejects_the_trace_that_asks_in_registration_order` | 登録順の変異（`names.foldl` → `created.foldl`）のトレース | 状態 0、1 は一致し、状態 2 で `State invariant failed`。変異は (1,2)、Rust は (2,1) |
| `rust_rejects_the_trace_that_asks_past_the_first_refusal` | 短絡なしの変異（拒否後も次の子に照会）のトレース | 同じく状態 2 で不一致。変異は (2,2)、Rust は (2,1) |

変異は試験の中で設計の .qnt を読み、置き換えが 1 か所だけ当たることを確かめてから一時ディレクトリに書く。3 本の Rust の試験は同じ seed、同じ 1 本・2 手の設定で生成したトレースを使う。負の 2 本は、quint の起動失敗やパスの誤りでは通らないよう、エラーの文言と、3 状態目まで観測したことを確かめる。

設計用の .qnt は `scripts/quint-check-specs.sh` の対象（`crates/*/specs/*.qnt`）の外にある。4 本とも `#[ignore]` を付け、名前に `_mbt_test` を含むモジュールに置いたので、CI の quint ジョブの「quint-connect MBT」段（`cargo test -p fraktor-actor --lib _mbt_test:: -- --ignored`）がそのまま拾う。モデル側の負対照もこの段で流れる。手元ではリポジトリ直下で次を実行する（quint 0.32.0 が要る）。

```sh
PATH="$PWD/node_modules/.bin:$PATH" cargo test -p fraktor-actor --lib child_order_mbt_test:: -- --ignored
```

### 実測（#683）

試験のコミット `9a5ce2514` で、専用の target ディレクトリを使い `--locked -j2` で次を流した。4 件の MBT は成功した。CI の入口 `_mbt_test:: -- --ignored` では、既存の MBT と合わせて 13 件が成功した。既存の `issue333` の 10 件も成功した。

実装側の負対照は、使い捨てのコピーで `executor_value.rs` の all-for-one の判断に置き換えを 1 つだけ入れ、`rust_matches_the_model_trace_for_either_failing_child` を流して確かめた。

| 実装の変異 | 状態 2 で Rust が示した値 | 結果 |
|---|---|---|
| なし | (2,1) 拒否 | 成功 |
| 子の名前で並べ替える `named_siblings.sort_by(..)` の 1 行を消す | (1,2) 拒否 | `State invariant failed` で失敗 |
| 拒否のあとの `break` を消す | (2,2) 拒否 | `State invariant failed` で失敗 |

どちらの変異でも、状態 0 と 1 はモデルと一致した。不一致は状態 2 で初めて出た。

実行したコマンド、ログの抜粋、観測した値、変異の差分は [evidence-683.md](issue-333/evidence-683.md) に残した。

対象は通常の親の兄弟の順と短絡だけである。ガーディアンの専用経路、送信の順、終了フックの引数、時間窓は、上の既存の Rust 試験が見る範囲で、このモデルは扱わない。
