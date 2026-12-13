# Pekko 移植の規約（fraktor-rs）

Pekko v2.0.0 のテストを正とする規約の要約。矛盾時は決定文書を優先。

## 移植の作法
- 速さより Pekko の意味論を優先し、速さのために弱めたり強めたりしない。写せる JVM・Scala の癖は伺わずに写し、外す・弱めるときだけ伺う（pekko-semantics-first.md）
- Scala・Java の書き方と Rust の対応は対応表（scala-java-to-rust-correspondence.md）を引く
- テスト先行。red を確認していない実装は書かない
- 実装ステップはテストファイルを編集しない。テストが誤りなら triage へ差し戻す
- 移植したテストを弱めない（アサーション削除、ケースの丸め、近似は意味論がプラットフォーム依存の場合だけ。その場合も除外提案を人間に出す）
- untyped（classic）を先に作り、typed はその上に作る
- 旧 fraktor-rs のコードは持ち込まない
- GPL 系のコードを写さない・移さない
- 一時的なずれは issue を立て `docs/pekko-differences/<issue>-<slug>.yaml` に足してから入れる。一覧に無いずれは入れない
## 台帳とゴール
- 進捗の正は `ledger/nodes.yaml`。ノードはテストクラス1件。id は Pekko リポジトリ相対パス
- 1 run は1ゴールを扱い、ノードは1件ずつ処理する
- 状態遷移は unported → red → green の順。`do_not_port` とケース除外は人間だけが決める。エージェントは提案まで。承認なく台帳に書かない
- 人間の判断は run の外で受ける。未承認の提案はレポートに残して needs_human で終わる。除外は対象ノードの `cases.excluded` に `approved_by` と `approved_at` の両方を書いて承認済みにし、再 run で反映する。欠けたら未承認で needs_human に戻す。`do_not_port` も人間が status に直接書く
- `not_built`（作らない区分）も人間だけが決める。Rust の機能で満たせるケースを人間が理由・代替例・承認つきで `cases.not_built` に書く（エージェントは提案まで）。定義は `ledger-schema-draft.md`
- ケース数は近似でなく実数を数えて `cases` に記録する
- 完了判定は `rollup.py --goal <ゴールID>` の終了コードで行う
## クレート構成
- ライブラリ本体の Pekko モジュールは `crates/` のクレートに対応させる。crate の構成（#931）、Port & Adaptor、製品コードと試験の決まりは workflow rule `fraktor-coding-rules` に従う。ルールの正はチェッカー側
- [台帳仕様](../../../docs/decisions/ledger-schema-draft.md)：rust.cases_outside_test_file {case, file, test}、rust.tests_not_counted {test, kind, reason}
- 書き手規則（#463）：outside を持つノードの主ファイル各テストは `// 見出し: ケース` か節見出し＋`// "ケース"` で原典に一意に結ぶ。`tests_not_counted` は実在する主ファイル関数を1本ずつ書き、一括・null・未登録にしない。`ported` 外の関数を `excluded`/`not_built` に自動で足さない
- write_scope の外は書かない。範囲外が必要になったら、広げず報告して止まる
## 所有権モデル（accepted）
- 既定は executor の単独所有＋ハンドル型。ActorRef の等しさとハッシュは、id と世代で決まる。複数スレッドの dispatcher では、送り先に Arc<Mailbox> を持ってよい（ownership-model-arc-overhead.md）。Context は保持させず処理時に `&mut` で貸し出す
- Arc / Rc は、共有せざるを得ない場所（制御プレーン、スレッド境界の送信端、Weak 戻り辺）に限る。Rc はシャード内のみ
- 親子・DeathWatch・購読は、共有ポインタではなく所有テーブル／登録表で表す
