# #2288 繰り返しのミスの棚卸しと再発の止め方（/correct）

## 調べたもの

- `bug` ラベルの issue（開いたもの・閉じたもの）の新しい順 300 件の題。300 件で一覧の上限に当たったので、それより古い bug は見ていない。本文は類の根拠に使った issue だけ読んだ。
- 本文に「未然に防げなかった理由（シフトレフト）」を持つマージ済みの PR 110 件の `段 #N`・`足す検査 #N`・`足さない理由 #N`。
- 直近の `fix(...)` のコミット約 120 件。
- マージ済みの PR 57 件のレビューの指摘 449 件（CodeRabbit 219 件、Cursor Bugbot 29 件、返信 201 件）。
- `AGENTS.md`、`tools/syn-check`、`scripts/check_fast_gates.sh`、`scripts/check_mbt_gate.py`、`scripts/report_qnt_gaps.py`。

2 回以上起きたものを 1 つの類として数えた。

## 類の一覧

「止め方」は今の main で何が落とすか。Level は `AGENTS.md` の表と同じ（1 構造、2 機械の検査、3 試験、4 人の判断）。

| 類 | 根拠 | 止め方（この PR の前） | この PR |
|---|---|---|---|
| A. 送り手に宛先自身を渡して noSender の代わりにする | #1810（3 か所）・#1844・#1927。`fsm_handle.rs:224・434`、`test_fsm_ref_value.rs:633` も同じ形。#1845 が検査を求めて開いたまま | なし（レビュー頼み） | `syn-check` `tell-self-sender`（Level 2） |
| B. MBT の証跡の `url` に結果を示さないページを書く | bug-1564（`fbe43b28d`、issue の URL）・bug-1754（`dceb9dfe0`、issue の URL）はレビューで、bug-1565（`0bc6143b9`、PR の URL）は main に入ったまま。`report_qnt_gaps.py` は空でない URL を記録として数え、CI では `--enforce` 無しの報告だけ | なし | `scripts/mbt_registry.py check`（fast gates、Level 2）。bug-1565 を CI の job に直した |
| C. MBT の登録が、試験の実際にしない再生を名乗る（Quint を読まない quint-connect、fixture を読まない負の対照、ローカルの値やモデルの値どうしの比較、`is_err()` だけの負の対照） | #2175、PR #2237 のレビュー（`cee31149df` の quint-connect、`46c46121f6` の負の対照）、PR #2260・#2056・#2057・#2044・#1721・#1645・#2059 のレビュー | `scripts/check_mbt_gate.py`（#2174）。ただしレジストリへの常時実行は #2175 の後で、今は単体試験だけが流れる | 表に Level 4 と明記。関数の単位の検査は #2290 |
| D. ロックのガードを持ったままの呼び出し・Drop | #868・#1015・#1229・#1282〜#1285・#1365・#1414・#1433 | `syn-check` `lock-callback`（#1266） | 対応済み |
| E. lock-callback が名前だけで型や欄を引いて取り違える | #1606〜#1608・#1848・#1849・#2007・#2014 | 規則の意味を Lean で書き、エンジンが合うことを証明（`tools/lean/syn-check`、#1608） | 対応済み |
| F. stub だけ試験し、実際の系の口を no-op のまま残す | #2037・#1967・#1942・#2010 | `scripts/check_typed_actor_context_tests.py`（#2039） | 表に足した |
| G. 手元の `check_pr.sh` と CI の検査がずれる | #1847・#1956・#1960・#2042・#2110 | `scripts/check_workflows_check_pr.py` の `JOBS` | 対応済み |
| H. どのゲートも流さない Python の試験 | #1383・#1500 | `scripts/check_test_files_run.py` | 対応済み |
| I. 理由の無い・閉じた issue を理由にした `#[ignore]` | #1328 が bug を名指しする ignore を6件入れた件（#1557 の起票のきっかけ）・#1923（#1770 が足した ignore） | `scripts/check_ignored_tests.py` | 対応済み |
| J. 走査の順を登録の順にする（原典は `ActorRef.compareTo` や名前の順） | #1510・#1554・#1222・#1230 | 個別に `.qnt` の不変条件と負の対照（`listeners_order.qnt`・`actor_event_bus_order.qnt`） | 人の判断のまま（下の理由） |
| K. 原典の `require` の失敗（panic）を `Result` にする・逆 | #1617・#1613・#1410 | なし | 人の判断のまま |
| L. 終了した系の宛先への振る舞いが原典と違う | #2017・#1646・#1799・#1299・#1452 | 個別の `.qnt` と MBT | 人の判断のまま |
| M. 実時間に頼る試験の期限が混んだランナーで切れる | #1621・#813・#753・#2107、PR #2199・#1498 のレビュー | `FRAKTOR_TEST_TIME_FACTOR`（#1586）。倍率の口は `fraktor-testkit` と `fraktor-testkit-typed` の `TestKitSettings::dilated` の 2 つで、どちらも同じ環境変数を読む。試験の中の `dilated` はどれもこのどちらかに渡す | 人の判断のまま |
| N. CI が PR の古い `base.sha` と比べる | #1597・#1603・#1604（3 件とも閉じた） | merge の第一の親との比較に直した（#1598 ほか） | 対応済み |
| O. Quint の検査が時間の上限に近い | #1462・#1476・#1477・#1569・#1602・#1921・#1936 | `scripts/quint_time_margin.py`（警告だけ） | 対応済み（警告）。必須化は workflow の変更が要る |
| P. Quint の不変条件が弱く、不具合を入れても破れない・負の対照の run が無い | #1789〜#1792・#1797・#1798・#1800〜#1803・#1805・#969・#973〜#975。開いたまま #1858・#1859・#1861 | 仕様ごとの変異の run と負の対照（`report_qnt_gaps.py` は報告だけ）。`check_mbt_gate.py` の `MISSING_NEGATIVE_CONTROL` は #2175 の後に常時実行 | 人の判断のまま（どの不具合を入れるかは原典の行で決める）。#2175 で負の対照の欠けは Level 2 |
| Q. 受信の中からの再入で `already borrowed` の panic | #384・#392・#430・#499・#689・#1191 | 受信中の再入を許す実行の許可（execution permit）の設計（#688・#689 で直した）。`execution_permit.qnt` の MBT と CI の `no-std-reentry` ジョブが再入の経路を流す | 対応済み。修正前を負の対照で表す口は #1371 |
| R. 手元や CI のランナーの環境に頼る試験 | #1619・#1620（`USER`・`LOGNAME`）・#1246（`CARGO_TARGET_DIR`）・#1491（macOS だけで落ちる fixture の置き場所） | なし | 人の判断のまま（頼る環境が毎回違い、構文に同じ形が無い） |
| S. 台帳の検査どうしで判定が食い違う | #1609・#1610・#1611 | 判定を1つの関数にした（#1611 は #1918、#1610 は #1807） | 対応済み（構造） |
| T. 必須でない run が残ってキューに入れない・run が溜まる | #697・#728・#1154・#1189・#1249 | `scripts/check_workflows.py`（#697・#1154・#1249 の行は `AGENTS.md` の表にある） | 対応済み。#728 は本文の編集のあとの再 push の手順 |

## 選んだ段と、上の段を選べなかった理由

### A. 送り手に宛先自身を渡す

- 構造（送り手を型で表す）は選べなかった。`ActorRef::tell(message, sender: ActorRef)` を `Option` や noSender の型に替えるのは公開 API の変更で、`crates/` の `.tell(` の呼び出し 3,266 か所（うち本番のコード 78 か所）が替わる。function reference の口は #1720 で `Option<&ActorRef>` にした。
- そこで、直し方（`recipient.no_sender()` か原典の送り手）を名指しする `syn-check` の規則にした。同じ関数で `let sender = reply_to.clone();` と束ねた別名も見る。#1927 はその形だった。
- 宛先が dead letters のときは対象外にした。fraktor の noSender は系の dead letters なので（`ActorRef::no_sender`）、dead letters が自分を送り手にするのは noSender そのものである。原典も `provider.deadLetters ! message` を noSender で送る（`pattern/AskSupport.scala:617,628`、v2.0.0）。今の main で当たる 3 か所（`scatter_gather_reply.rs:156`・`tail_chopping_reply.rs:114`・`actor_context_adapter.rs:513`）はすべてこの形だった。
- Fail First：直す前の木（`aab6865a0`・`115fd32e0`・`e0d2a6d05`）をそのまま検査すると、上の bug の箇所をすべて報告する。`tools/syn-check/tests/tell_self_sender.rs` の `forbidden.rs` はその一部を写した。今の main は 0 件。

### B. 証跡の `url`

- 構造（`url` の代わりに run と job の番号を持つ）は選ばなかった。67 件の記録と、記録を読む `report_qnt_gaps.py` の表示が替わる。URL の形を読み込みの境で検査すれば同じことが防げる。
- `report_qnt_gaps.py` の判定に入れなかったのは、CI でそれが `--enforce` 無しで流れていて何も落とさないからである。読み込みの境の `mbt_registry.py check` は fast gates の python の段にあり、CI も同じコマンドを流す。
- 通す形は CI の job と、コミットに固定したファイル（`blob/<40 桁の SHA>/`）の 2 つ。設計（`docs/design/qnt-gap-check.md`）の「CI の job や記録」に合わせた。bug-1175 の Quint の証跡はコミットに固定した変異のトレースを指していて、この形で通る。
- Fail First：`scripts/mbt_registry_test.py` の `EvidenceUrlTests` が、上の 3 件の URL をそのまま入れて落ちることを確かめる。検査を外すと 6 件が落ちる。

### C. MBT の登録と再生の強さ

- 正の対照と同じ fixture を使う負の対照を落とす規則を試したが、main で 10 件当たり、どれも正のトレースを変異させた実装に再生させる正しい形だった。ファイルの単位でも関数の単位でも、構文だけでは「fixture を読まない負の対照」と見分けられない。
- この類の持ち主は #2173〜#2176 の `check_mbt_gate.py` で、レジストリへの常時実行は #2175 の移行の後に入る。この PR では表に Level 4 と書き、関数の単位の検査を #2290 に分けた。

### J〜M・P・R

どれも、どの値が正しいかを原典の行で決める判断で、構文に同じ形が無い。J は 4 件あるが、集まりの型を 1 つにしても、どの集まりが原典で整列しているかは書き手が原典を読んで決める。今の止め方（類ごとの `.qnt` の不変条件と負の対照）が、型や lint より上の段にあたる。

## この PR で変えないもの

- `.github/workflows/`（N と O の必須化、`report_qnt_gaps.py --enforce`）。
- 50 ファイルを超える書き換え。
- 抑制や例外の一覧。A の dead letters の扱いは例外の一覧ではなく、規則の意味として書いた。

## AGENTS.md の表から外した行

無い。表の行はどれも、まだ起こりうるミスに対応している。今回の棚卸しで、構造で起こらなくなったと確かめた類（D・E・S）は、もともと表で検査を名指ししているか、表に載っていない。
