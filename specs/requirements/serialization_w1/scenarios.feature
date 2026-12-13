# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 直列化拡張の生成と既定のバイト配列の割り当て

  @SCN-SER-001 @EARS-SER-001 @status:reverse-draft
  シナリオ: 別のインスタンスが同じ識別子を要求する
    前提 同じ識別子を返す別々のファクトリを設定する
    もし 系を起動する
    ならば 重複した識別子を示す失敗を返す

  @SCN-SER-002 @EARS-SER-001 @status:reverse-draft
  シナリオ: 同じインスタンスを別名で登録する
    前提 同じインスタンスを二つの別名に登録する
    もし 系を起動する
    ならば 起動が成功し、識別子から元の直列化器を引ける

  @SCN-SER-003 @EARS-SER-002 @status:reverse-draft
  シナリオ: 生成中の拡張を取得する
    前提 直列化器のファクトリが実行中である
    もし ファクトリがその系の SerializationExtension を二度引く
    ならば 二度とも同じ失敗が返り、起動が失敗する

  @SCN-SER-004 @EARS-SER-003 @status:reverse-draft
  シナリオ: 未登録のファクトリ名を設定する
    前提 設定したファクトリ名が型つきの設定にない
    もし 系を起動する
    ならば ファクトリ名を示す失敗を返す

  @SCN-SER-005 @EARS-SER-004 @status:reverse-draft
  シナリオ: 型の割り当てから直列化器を引く
    前提 設定とプログラムの両方が型を同じ直列化器に割り当てている
    もし どちらの型についても直列化器を要求する
    ならば 型からも識別子からも同じ直列化器が返る

  @SCN-SER-006 @EARS-SER-005 @status:reverse-draft
  シナリオ: バイト配列を往復する
    前提 既定の設定を使う
    もし バイト配列をバイト列と ByteBuffer の両方で往復させる
    ならば 同じバイト列が得られ、バッファの位置が読んだ長さだけ進む

  @SCN-SER-007 @EARS-SER-006 @status:reverse-draft
  シナリオ: 対応する割り当てがない
    前提 アクターの値と割り当てのない型がある
    もし それらのメッセージを直列化しようとする
    ならば NotSerializable が返る

  @SCN-SER-008 @EARS-SER-007 @status:reverse-draft
  シナリオ: ファクトリがパニックする
    前提 直列化器のファクトリを登録する
    もし 生成中のファクトリがパニックする
    ならば 呼び出し元にパニックが伝わり、系が返らない

  @SCN-SER-009 @EARS-SER-008 @status:reverse-draft
  シナリオ: 型の直接割り当てが起動時の登録表と合わない
    前提 別の表で作った型の記述子を直接割り当てに使う
    もし 系の登録表に名前がないか、その名前で別の型を登録して起動する
    ならば 型の名前を示す失敗を返す

  @SCN-SER-010 @EARS-SER-009 @status:reverse-draft
  シナリオ: 値の欠如と単位型の値を往復する
    前提 単位型の値に識別子 0 以外の直列化器を割り当てる
    もし 値が欠けたメッセージと単位型の値をそれぞれ往復させる
    ならば 識別子 0 では値の欠如が返り、単位型の値は割り当てた識別子で返る

  @SCN-SER-011 @EARS-SER-010 @status:reverse-draft
  シナリオ: 既定の割り当てでプリミティブの直列化器を引く
    前提 既定の設定か、Java の直列化を許す試験の設定で系を起動する
    もし reference.conf の型の名前から直列化器を引く
    ならば 名前に割り当てた識別子 18・19・20・21・35 の直列化器が返る

  @SCN-SER-012 @EARS-SER-011 @status:reverse-draft
  シナリオ: 整数を往復する
    前提 Long と Int の境界の値と乱数の値がある
    もし バイト配列と、両方のバイト順のバッファで往復させる
    ならば 配列は little-endian で、バッファはそのバイト順で書かれ、同じ値が返る

  @SCN-SER-013 @EARS-SER-012 @status:reverse-draft
  シナリオ: 短いバイト配列から整数を読む
    前提 固定長より短いバイト配列と、長いバイト配列がある
    もし Long・Int・Boolean の直列化器で読む
    ならば 短い配列は失敗し、長い配列は先頭だけを読む

  @SCN-SER-014 @EARS-SER-013 @status:reverse-draft
  シナリオ: 0 でも 1 でもないフラグのバイトを読む
    前提 1 バイトのすべての値がある
    もし Boolean の直列化器でバイト配列とバッファから読む
    ならば 0 と 1 だけが値になり、ほかは符号つきのバイトを示す失敗になる

  @SCN-SER-015 @EARS-SER-014 @status:reverse-draft
  シナリオ: 真偽値を往復する
    前提 false と true がある
    もし バイト配列とバッファで往復させる
    ならば 1 バイトのフラグで書かれ、同じ値が返る

  @SCN-SER-016 @EARS-SER-015 @status:reverse-draft
  シナリオ: 文字列を往復する
    前提 空・ASCII・アクセントつき・乱数の文字列がある
    もし バイト配列とバッファで往復させる
    ならば UTF-8 で書かれ、同じ文字列が返る

  @SCN-SER-017 @EARS-SER-016 @status:reverse-draft
  シナリオ: ByteString を往復する
    前提 空・単一・二つの断片・連結・切り出し・大きい連結の ByteString がある
    もし バイト配列とバッファで往復させる
    ならば 連続したバイト列で書かれ、等しい ByteString が返る

  @SCN-SER-018 @EARS-SER-017 @status:reverse-draft
  シナリオ: 小さいバッファに ByteString を書く
    前提 残りが ByteString より小さいバッファがある
    もし ByteString をバッファに書く
    ならば 入る分だけ書かれ、BufferOverflow が返る

  @SCN-SER-019 @EARS-SER-018 @status:reverse-draft
  シナリオ: java.lang.String の直列化器を引く
    前提 Java の直列化を許す試験の設定で系を起動し、警告を数える
    もし java.lang.String の直列化器を引く
    ならば StringSerializer が返り、Java の直列化器の警告は出ない

  @SCN-SER-020 @EARS-SER-019 @status:reverse-draft
  シナリオ: 別の型の値を渡す
    前提 プリミティブの直列化器と、どれも受け持たない型の値がある
    もし バイト配列とバッファに書く
    ならば Long・Int・String・ByteString は ClassCast、Boolean は IllegalArgument が返り、バッファの位置は動かない

  @SCN-SER-021 @EARS-SER-020 @status:reverse-draft
  シナリオ: 識別子を設定で差し替える
    前提 serialization-identifiers で組み込みの直列化器と、ファクトリが読む名前に識別子を設定する
    もし 系を起動する
    ならば 設定した識別子で直列化器が登録され、重なる識別子なら起動が止まる

  @SCN-SER-022 @EARS-SER-021 @status:reverse-draft
  シナリオ: 抽象のクラスの名前で ByteString を割り当てる
    前提 org.apache.pekko.util.ByteString に別の直列化器を割り当てる
    もし 具象の表現の割り当てがあるときと無いときに ByteString の直列化器を引く
    ならば 具象の割り当てがあればそれが、無ければ抽象の名前の割り当てが選ばれる

  @SCN-SER-023 @EARS-SER-022 @status:reverse-draft
  シナリオ: 不正な UTF-8 を読む
    前提 符号化したサロゲートや途中で切れた列などの不正な UTF-8 と、JVM の公開 API で観測した文字列がある
    もし バイト配列とバッファから読む
    ならば JVM の公開 API と同じ文字列が返る

  @SCN-SER-024 @EARS-SER-023 @status:reverse-draft
  シナリオ: 値の欠如を渡す
    前提 プリミティブの直列化器と値の欠如がある
    もし バイト配列とバッファに書く
    ならば Long と Int は 0 を書き、String と ByteString は NullPointer、Boolean は IllegalArgument を返す
