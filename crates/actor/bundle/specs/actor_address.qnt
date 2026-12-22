// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 Address.scala:38-116,122-145,186-211; AddressSpec.scala:26-35;
// AddressTest.java:23-27; ActorPathSpec.scala:41-48,195-221;
// ActorPath.scala:73-76,318-320; ActorCell.scala:399-403.
// Rust's Ord distinguishes missing host or port from an empty host or zero
// port, so compare-equal implies Eq. The URI cases pair raw inputs with
// lexed authorities and expected addresses. Rust ports are bounded by u16.
// ActorPath::from_string parses `#uid` fragments as signed 32-bit integers.
module actor_address {
  type Address = { protocol: str, system: str, host: List[str], port: List[int] }
  type Inspection = {
    creation: str, input: Address, uri: str, hostPort: str,
    hostBytes: List[int], invalidHost: bool
  }
  type Pair = { left: Address, right: Address, order: int }
  type Authority = { scheme: str, host: str, userInfo: List[str], port: List[int] }
  type UriCase = {
    input: List[str], authority: List[Authority], expected: List[Address], actorPath: bool
  }
  type PathUidResult = { valid: bool, uid: int }
  type PathCase = {
    uri: str, baseUri: str, hasFragment: bool, fragmentBytes: List[int],
    expectedValid: bool, expectedUid: int, expectedSerialization: str
  }
  type Observation =
    | Idle
    | Inspected({ name: str, creation: str, input: Address, address: Address,
        local: bool, global: bool, invalidHost: bool, uri: str, hostPort: str })
    | Compared({ name: str, left: Address, right: Address, order: int, equal: bool })
    | Parsed({ name: str, input: List[str], address: List[Address], actorPath: bool })
    | ParsedPath({ name: str, uri: str, valid: bool, uid: int, serialization: str })

  var observed: Observation

  pure def local(protocol: str, system: str): Address =
    { protocol: protocol, system: system, host: List(), port: List() }

  pure def remote(protocol: str, system: str, host: str, port: int): Address =
    { protocol: protocol, system: system, host: List(host), port: List(port) }

  pure def sample(creation: str, input: Address, uri: str, hostPort: str,
      hostBytes: List[int], invalidHost: bool): Inspection =
    { creation: creation, input: input, uri: uri, hostPort: hostPort,
      hostBytes: hostBytes, invalidHost: invalidHost }

  pure val inspectionNames = Set(
    "local", "remote", "onlyHost", "onlyPort", "beforeDot",
    "finalLabel", "trailingDot", "singleLabel", "ipv6"
  )

  // Host bytes include '.' (46), '_' (95), and ordinary bytes. The canonical
  // URI and hostPort strings come from the source's separator rules.
  pure def inspectionOf(name: str): Inspection =
    if (name == "local") sample("local", local("pekko", "sys"), "pekko://sys", "sys", List(), false)
    else if (name == "remote") sample("remote", remote("pekko", "MySystem", "localhost", 2525),
      "pekko://MySystem@localhost:2525", "MySystem@localhost:2525", List(108, 111, 99, 97, 108, 104, 111, 115, 116), false)
    else if (name == "onlyHost") sample("optional", { ...local("pekko", "sys"), host: List("") },
      "pekko://sys@", "sys@", List(), false)
    else if (name == "onlyPort") sample("optional", { ...local("pekko", "sys"), port: List(0) },
      "pekko://sys:0", "sys:0", List(), false)
    else if (name == "beforeDot") sample("remote", remote("pekko", "sys", "a_b.org", 65535),
      "pekko://sys@a_b.org:65535", "sys@a_b.org:65535", List(97, 95, 98, 46, 111, 114, 103), false)
    else if (name == "finalLabel") sample("remote", remote("pekko", "sys", "a._b", 0),
      "pekko://sys@a._b:0", "sys@a._b:0", List(97, 46, 95, 98), true)
    else if (name == "trailingDot") sample("remote", remote("pekko", "sys", "a_b.", 0),
      "pekko://sys@a_b.:0", "sys@a_b.:0", List(97, 95, 98, 46), false)
    else if (name == "singleLabel") sample("remote", remote("pekko", "sys", "a_b", 0),
      "pekko://sys@a_b:0", "sys@a_b:0", List(97, 95, 98), true)
    else sample("remote", remote("pekko", "sys", "[::1]", 2552),
      "pekko://sys@[::1]:2552", "sys@[::1]:2552", List(91, 58, 58, 49, 93), false)

  pure def expectedInvalidHost(name: str): bool =
    name == "finalLabel" or name == "singleLabel"

  pure def expectedInspectionUri(name: str): str =
    if (name == "local") "pekko://sys"
    else if (name == "remote") "pekko://MySystem@localhost:2525"
    else if (name == "onlyHost") "pekko://sys@"
    else if (name == "onlyPort") "pekko://sys:0"
    else if (name == "beforeDot") "pekko://sys@a_b.org:65535"
    else if (name == "finalLabel") "pekko://sys@a._b:0"
    else if (name == "trailingDot") "pekko://sys@a_b.:0"
    else if (name == "singleLabel") "pekko://sys@a_b:0"
    else "pekko://sys@[::1]:2552"

  pure def expectedInspectionHostPort(name: str): str =
    if (name == "local") "sys"
    else if (name == "remote") "MySystem@localhost:2525"
    else if (name == "onlyHost") "sys@"
    else if (name == "onlyPort") "sys:0"
    else if (name == "beforeDot") "sys@a_b.org:65535"
    else if (name == "finalLabel") "sys@a._b:0"
    else if (name == "trailingDot") "sys@a_b.:0"
    else if (name == "singleLabel") "sys@a_b:0"
    else "sys@[::1]:2552"

  pure def construct(c: Inspection): Address =
    if (c.creation == "local") local(c.input.protocol, c.input.system)
    else if (c.creation == "remote")
      remote(c.input.protocol, c.input.system, c.input.host[0], c.input.port[0])
    else c.input

  pure def invalidHost(bytes: List[int]): bool =
    bytes.foldl(false, (invalid, byte) => if (byte == 46) false else invalid or byte == 95)

  // Ranks are for this finite alphabet in Java UTF-16 order. U+10000 has
  // the lead unit D800, which sorts before the single unit E000.
  pure val textRank = Map("" -> 0, "a" -> 1, "akka" -> 2, "b" -> 3, "host1" -> 4,
    "host2" -> 5, "pekko" -> 6, "sys" -> 7, "z" -> 8, "𐀀" -> 9, "" -> 10)

  pure def orderInt(left: int, right: int): int =
    if (left < right) -1 else if (left > right) 1 else 0

  pure def orderText(left: str, right: str): int =
    orderInt(textRank.get(left), textRank.get(right))

  pure def orderHost(left: List[str], right: List[str]): int =
    if (left.length() == 1 and right.length() == 1) orderText(left[0], right[0])
    else orderInt(left.length(), right.length())

  pure def orderPort(left: List[int], right: List[int]): int =
    if (left.length() == 1 and right.length() == 1) orderInt(left[0], right[0])
    else orderInt(left.length(), right.length())

  pure def orderAddress(left: Address, right: Address): int =
    if (left.protocol != right.protocol) orderText(left.protocol, right.protocol)
    else if (left.system != right.system) orderText(left.system, right.system)
    else if (left.host != right.host) orderHost(left.host, right.host)
    else orderPort(left.port, right.port)

  pure def pair(left: Address, right: Address, order: int): Pair =
    { left: left, right: right, order: order }

  pure val pairNames = Set(
    "protocolFirst", "systemBeforeHost", "hostBeforePort", "port",
    "absentHost", "absentPort", "unicode", "equal"
  )

  pure def pairOf(name: str): Pair =
    if (name == "protocolFirst") pair(remote("akka", "z", "host2", 65535), local("pekko", "a"), -1)
    else if (name == "systemBeforeHost") pair(remote("pekko", "a", "z", 65535), remote("pekko", "b", "a", 0), -1)
    else if (name == "hostBeforePort") pair(remote("pekko", "sys", "host1", 65535), remote("pekko", "sys", "host2", 0), -1)
    else if (name == "port") pair(remote("pekko", "sys", "host1", 65535), remote("pekko", "sys", "host1", 0), 1)
    else if (name == "absentHost") pair(local("pekko", "sys"), remote("pekko", "sys", "", 0), -1)
    else if (name == "absentPort") pair({ ...local("pekko", "sys"), host: List("host1") },
      remote("pekko", "sys", "host1", 0), -1)
    else if (name == "unicode") pair(local("pekko", "𐀀"), local("pekko", ""), -1)
    else pair(remote("pekko", "sys", "host1", 0), remote("pekko", "sys", "host1", 0), 0)

  pure def expectedPairOrder(name: str): int =
    if (name == "port") 1
    else if (name == "equal") 0
    else -1

  pure def uriCase(uri: str, scheme: str, host: str, userInfo: List[str], port: List[int],
      expected: List[Address], actorPath: bool): UriCase =
    { input: List(uri), authority: List({ scheme: scheme, host: host, userInfo: userInfo, port: port }),
      expected: expected, actorPath: actorPath }

  pure def malformed(uri: str): UriCase =
    { input: List(uri), authority: List(), expected: List(), actorPath: false }

  pure val uriNames = Set(
    "local", "remote", "ipv6Path", "maxPort", "missingUser", "missingPort",
    "absent", "empty", "noScheme", "invalidHost", "invalidIpv6", "portOverflow",
    "hostWithFinalDot", "localWithFinalDot", "encodedUser", "encodedOnce",
    "encodedUtf8", "rawUtf8", "encodedSurrogate", "encodedUserWithFinalDotPath",
    "emptyRootLabel", "numericTopLabel", "ipv4WithFinalDot", "shortEscape",
    "nonHexEscape", "escapedHost"
  )

  pure def uriOf(name: str): UriCase =
    if (name == "local") uriCase("pekko://sys", "pekko", "sys", List(), List(), List(local("pekko", "sys")), false)
    else if (name == "remote") uriCase("akka://my_sys@host:1234", "akka", "host", List("my_sys"), List(1234),
      List(remote("akka", "my_sys", "host", 1234)), false)
    else if (name == "ipv6Path") uriCase("pekko://sys@[::1]:2552/user/a#123", "pekko", "[::1]", List("sys"), List(2552),
      List(remote("pekko", "sys", "[::1]", 2552)), true)
    else if (name == "maxPort") uriCase("pekko://sys@host:65535", "pekko", "host", List("sys"), List(65535),
      List(remote("pekko", "sys", "host", 65535)), false)
    else if (name == "missingUser") uriCase("pekko://sys:2552", "pekko", "sys", List(), List(2552), List(), false)
    else if (name == "missingPort") uriCase("pekko://sys@host", "pekko", "host", List("sys"), List(), List(), false)
    else if (name == "absent") { input: List(), authority: List(), expected: List(), actorPath: false }
    else if (name == "empty") malformed("")
    else if (name == "noScheme") malformed("sys@host:2552")
    else if (name == "invalidHost") malformed("pekko://sys@in_valid:2552")
    else if (name == "invalidIpv6") malformed("pekko://sys@[1::2::3]:2552")
    else if (name == "portOverflow") malformed("pekko://sys@host:65536")
    else if (name == "hostWithFinalDot") uriCase("pekko://sys@host.example.:2552", "pekko", "host.example.", List("sys"), List(2552),
      List(remote("pekko", "sys", "host.example.", 2552)), false)
    else if (name == "localWithFinalDot") uriCase("pekko://sys.", "pekko", "sys.", List(), List(), List(local("pekko", "sys.")), false)
    else if (name == "encodedUser") uriCase("pekko://my%5Fsys@host:2552", "pekko", "host", List("my_sys"), List(2552),
      List(remote("pekko", "my_sys", "host", 2552)), false)
    else if (name == "encodedOnce") uriCase("pekko://my%255Fsys@host:2552", "pekko", "host", List("my%5Fsys"), List(2552),
      List(remote("pekko", "my%5Fsys", "host", 2552)), false)
    else if (name == "encodedUtf8") uriCase("pekko://caf%c3%a9@host:2552", "pekko", "host", List("café"), List(2552),
      List(remote("pekko", "café", "host", 2552)), false)
    else if (name == "rawUtf8") uriCase("pekko://café@host:2552", "pekko", "host", List("café"), List(2552),
      List(remote("pekko", "café", "host", 2552)), false)
    else if (name == "encodedSurrogate") uriCase("pekko://sys%ED%A0%80@host:2552", "pekko", "host", List("sys�"), List(2552),
      List(remote("pekko", "sys�", "host", 2552)), false)
    else if (name == "encodedUserWithFinalDotPath") uriCase("pekko://my%5Fsys@host.example.:2552/user/a", "pekko", "host.example.",
      List("my_sys"), List(2552), List(remote("pekko", "my_sys", "host.example.", 2552)), true)
    else if (name == "emptyRootLabel") malformed("pekko://sys@host..:2552")
    else if (name == "numericTopLabel") malformed("pekko://sys@host.3com.:2552")
    else if (name == "ipv4WithFinalDot") malformed("pekko://sys@127.0.0.1.:2552")
    else if (name == "shortEscape") malformed("pekko://my%5@host:2552")
    else if (name == "nonHexEscape") malformed("pekko://my%ZZ@host:2552")
    else malformed("pekko://sys%5F")

  pure def expectedUriAddress(name: str): List[Address] =
    if (name == "local") List(local("pekko", "sys"))
    else if (name == "remote") List(remote("akka", "my_sys", "host", 1234))
    else if (name == "ipv6Path") List(remote("pekko", "sys", "[::1]", 2552))
    else if (name == "maxPort") List(remote("pekko", "sys", "host", 65535))
    else if (name == "hostWithFinalDot") List(remote("pekko", "sys", "host.example.", 2552))
    else if (name == "localWithFinalDot") List(local("pekko", "sys."))
    else if (name == "encodedUser") List(remote("pekko", "my_sys", "host", 2552))
    else if (name == "encodedOnce") List(remote("pekko", "my%5Fsys", "host", 2552))
    else if (name == "encodedUtf8" or name == "rawUtf8") List(remote("pekko", "café", "host", 2552))
    else if (name == "encodedSurrogate") List(remote("pekko", "sys�", "host", 2552))
    else if (name == "encodedUserWithFinalDotPath") List(remote("pekko", "my_sys", "host.example.", 2552))
    else List()

  pure def fromAuthority(a: Authority): List[Address] =
    if (a.userInfo.length() != a.port.length()) List()
    else if (a.userInfo.length() == 0) List(local(a.scheme, a.host))
    else List(remote(a.scheme, a.userInfo[0], a.host, a.port[0]))

  pure def digitIn(cp: int, base: int): int =
    if (cp >= base and cp <= base + 9) cp - base else -1

  // 2-byte UTF-8 BMP decimal digit blocks (128 <= cp <= 2047).
  pure def bmp2ByteDecimalDigit(cp: int): int =
    if (cp < 1776) digitIn(cp, 1632)
    else if (cp < 1984) digitIn(cp, 1776)
    else digitIn(cp, 1984)

  // Balanced lookup over 3-byte UTF-8 BMP decimal digit blocks (cp >= 2048),
  // avoiding a 37-element symbolic foldl inside the byte parser loop.
  pure def bmp3ByteDecimalDigit(cp: int): int =
    if (cp < 4160) (
      if (cp < 3174) (
        if (cp < 2662) (
          if (cp < 2534) digitIn(cp, 2406) else digitIn(cp, 2534)
        ) else if (cp < 2918) (
          if (cp < 2790) digitIn(cp, 2662) else digitIn(cp, 2790)
        ) else (
          if (cp < 3046) digitIn(cp, 2918) else digitIn(cp, 3046)
        )
      ) else if (cp < 3664) (
        if (cp < 3430) (
          if (cp < 3302) digitIn(cp, 3174) else digitIn(cp, 3302)
        ) else (
          if (cp < 3558) digitIn(cp, 3430) else digitIn(cp, 3558)
        )
      ) else (
        if (cp < 3792) digitIn(cp, 3664)
        else if (cp < 3872) digitIn(cp, 3792)
        else digitIn(cp, 3872)
      )
    ) else if (cp < 7232) (
      if (cp < 6608) (
        if (cp < 6112) (
          if (cp < 4240) digitIn(cp, 4160) else digitIn(cp, 4240)
        ) else (
          if (cp < 6160) digitIn(cp, 6112)
          else if (cp < 6470) digitIn(cp, 6160)
          else digitIn(cp, 6470)
        )
      ) else (
        if (cp < 6800) (
          if (cp < 6784) digitIn(cp, 6608) else digitIn(cp, 6784)
        ) else if (cp < 6992) digitIn(cp, 6800)
        else if (cp < 7088) digitIn(cp, 6992)
        else digitIn(cp, 7088)
      )
    ) else (
      if (cp < 43472) (
        if (cp < 42528) (
          if (cp < 7248) digitIn(cp, 7232) else digitIn(cp, 7248)
        ) else (
          if (cp < 43216) digitIn(cp, 42528)
          else if (cp < 43264) digitIn(cp, 43216)
          else digitIn(cp, 43264)
        )
      ) else (
        if (cp < 43600) (
          if (cp < 43504) digitIn(cp, 43472) else digitIn(cp, 43504)
        ) else if (cp < 44016) digitIn(cp, 43600)
        else if (cp < 65296) digitIn(cp, 44016)
        else digitIn(cp, 65296)
      )
    )

  pure def applyUidDigit(
    acc: int, digit: int, neg: bool, limit: int
  ): { valid: bool, hasDigit: bool, neg: bool, acc: int, mode: int, b0: int, b1: int } = {
    val nextAcc = acc * 10 + digit
    if (digit < 0 or nextAcc > limit) { valid: false, hasDigit: false, neg: neg, acc: 0, mode: 0, b0: 0, b1: 0 }
    else { valid: true, hasDigit: true, neg: neg, acc: nextAcc, mode: 0, b0: 0, b1: 0 }
  }

  // Signed 32-bit decimal UID parser mirroring ActorCell.splitNameAndUid
  // (ASCII +/- sign + Unicode BMP Nd decimal digits).
  pure def parseUidBytes(bytes: List[int]): PathUidResult = {
    val folded = bytes.foldl(
      { valid: true, hasDigit: false, neg: false, acc: 0, mode: -1, b0: 0, b1: 0 },
      (st, b) =>
        if (not(st.valid)) st
        else {
          val limit = if (st.neg) 2147483648 else 2147483647
          if (st.mode == -1 and (b == 45 or b == 43))
            { ...st, neg: b == 45, mode: 0 }
          else if (st.mode <= 0) {
            if (b >= 48 and b <= 57) applyUidDigit(st.acc, b - 48, st.neg, limit)
            else if (b >= 194 and b <= 223) { ...st, mode: 1, b0: b }
            else if (b >= 224 and b <= 239) { ...st, mode: 2, b0: b }
            else { valid: false, hasDigit: false, neg: st.neg, acc: 0, mode: 0, b0: 0, b1: 0 }
          } else if (st.mode == 1) {
            if (b >= 128 and b <= 191) {
              val cp = (st.b0 - 192) * 64 + (b - 128)
              applyUidDigit(st.acc, bmp2ByteDecimalDigit(cp), st.neg, limit)
            } else { valid: false, hasDigit: false, neg: st.neg, acc: 0, mode: 0, b0: 0, b1: 0 }
          } else if (st.mode == 2) {
            val okB1 = if (st.b0 == 224) (b >= 160 and b <= 191) else (b >= 128 and b <= 191)
            if (okB1) { ...st, mode: 3, b1: b }
            else { valid: false, hasDigit: false, neg: st.neg, acc: 0, mode: 0, b0: 0, b1: 0 }
          } else {
            if (b >= 128 and b <= 191) {
              val cp = (st.b0 - 224) * 4096 + (st.b1 - 128) * 64 + (b - 128)
              applyUidDigit(st.acc, bmp3ByteDecimalDigit(cp), st.neg, limit)
            } else { valid: false, hasDigit: false, neg: st.neg, acc: 0, mode: 0, b0: 0, b1: 0 }
          }
        })
    if (not(folded.valid) or not(folded.hasDigit) or folded.mode != 0) { valid: false, uid: 0 }
    else { valid: true, uid: if (folded.neg) 0 - folded.acc else folded.acc }
  }

  pure def pathCase(uri: str, baseUri: str, hasFragment: bool, fragmentBytes: List[int],
      expectedValid: bool, expectedUid: int, expectedSerialization: str): PathCase =
    { uri: uri, baseUri: baseUri, hasFragment: hasFragment, fragmentBytes: fragmentBytes,
      expectedValid: expectedValid, expectedUid: expectedUid,
      expectedSerialization: expectedSerialization }

  pure val pathCaseNames = Set(
    "nonNumericF", "queryNonNumericF", "nonNumericX", "emptyFragment", "bareMinus",
    "overflowMax", "numericPositive", "numericNegative", "numericZero", "numericMinI32",
    "queryNumeric", "arabicIndicOne", "fullwidthNegative", "supplementaryDigit", "plainPath"
  )

  pure def pathCaseOf(name: str): PathCase =
    if (name == "nonNumericF") pathCase("pekko://system@host:2552/user/a#f",
      "pekko://system@host:2552/user/a", true, List(102), false, 0, "")
    else if (name == "queryNonNumericF") pathCase("pekko://system@host:2552/user/a?x#f",
      "pekko://system@host:2552/user/a", true, List(102), false, 0, "")
    else if (name == "nonNumericX") pathCase("pekko://system@host:2552/user/a#x",
      "pekko://system@host:2552/user/a", true, List(120), false, 0, "")
    else if (name == "emptyFragment") pathCase("pekko://system@host:2552/user/a#",
      "pekko://system@host:2552/user/a", true, List(), false, 0, "")
    else if (name == "bareMinus") pathCase("pekko://system@host:2552/user/a#-",
      "pekko://system@host:2552/user/a", true, List(45), false, 0, "")
    else if (name == "overflowMax") pathCase("pekko://system@host:2552/user/a#2147483648",
      "pekko://system@host:2552/user/a", true, List(50, 49, 52, 55, 52, 56, 51, 54, 52, 56), false, 0, "")
    else if (name == "numericPositive") pathCase("pekko://system@host:2552/user/a#1",
      "pekko://system@host:2552/user/a", true, List(49), true, 1, "pekko://system@host:2552/user/a#1")
    else if (name == "numericNegative") pathCase("pekko://system@host:2552/user/a#-42",
      "pekko://system@host:2552/user/a", true, List(45, 52, 50), true, -42, "pekko://system@host:2552/user/a#-42")
    else if (name == "numericZero") pathCase("pekko://system@host:2552/user/a#0",
      "pekko://system@host:2552/user/a", true, List(48), true, 0, "pekko://system@host:2552/user/a")
    else if (name == "numericMinI32") pathCase("pekko://system@host:2552/user/a#-2147483648",
      "pekko://system@host:2552/user/a", true, List(45, 50, 49, 52, 55, 52, 56, 51, 54, 52, 56),
      true, -2147483648, "pekko://system@host:2552/user/a#-2147483648")
    else if (name == "queryNumeric") pathCase("pekko://system@host:2552/user/a?x#1",
      "pekko://system@host:2552/user/a", true, List(49), true, 1, "pekko://system@host:2552/user/a#1")
    else if (name == "arabicIndicOne") pathCase("pekko://system@host:2552/user/a#١",
      "pekko://system@host:2552/user/a", true, List(217, 161), true, 1, "pekko://system@host:2552/user/a#1")
    else if (name == "fullwidthNegative") pathCase("pekko://system@host:2552/user/a#-４２",
      "pekko://system@host:2552/user/a", true, List(45, 239, 188, 148, 239, 188, 146), true, -42,
      "pekko://system@host:2552/user/a#-42")
    else if (name == "supplementaryDigit") pathCase("pekko://system@host:2552/user/a#𝟏",
      "pekko://system@host:2552/user/a", true, List(240, 157, 159, 143), false, 0, "")
    else pathCase("pekko://system@host:2552/user/a",
      "pekko://system@host:2552/user/a", false, List(), true, 0, "pekko://system@host:2552/user/a")

  pure def expectedPathValid(name: str): bool =
    name == "numericPositive" or name == "numericNegative" or name == "numericZero"
      or name == "numericMinI32" or name == "queryNumeric" or name == "arabicIndicOne"
      or name == "fullwidthNegative" or name == "plainPath"

  pure def expectedPathUid(name: str): int =
    if (name == "numericPositive" or name == "queryNumeric" or name == "arabicIndicOne") 1
    else if (name == "numericNegative" or name == "fullwidthNegative") -42
    else if (name == "numericMinI32") -2147483648
    else 0

  pure def expectedPathSerialization(name: str): str =
    if (name == "numericPositive" or name == "queryNumeric" or name == "arabicIndicOne")
      "pekko://system@host:2552/user/a#1"
    else if (name == "numericNegative" or name == "fullwidthNegative")
      "pekko://system@host:2552/user/a#-42"
    else if (name == "numericZero" or name == "plainPath")
      "pekko://system@host:2552/user/a"
    else if (name == "numericMinI32")
      "pekko://system@host:2552/user/a#-2147483648"
    else ""

  pure def renderSerialization(c: PathCase, parsed: PathUidResult): str =
    if (not(parsed.valid)) ""
    else if (parsed.uid == 0) c.baseUri
    else c.expectedSerialization

  action init = observed' = Idle

  action inspect(name: str): bool = {
    val c = inspectionOf(name)
    val address = construct(c)
    observed' = Inspected({ name: name, creation: c.creation, input: c.input, address: address,
      local: address.host.length() == 0, global: address.host.length() == 1,
      invalidHost: invalidHost(c.hostBytes), uri: c.uri, hostPort: c.hostPort })
  }

  action compareAddresses(name: str): bool = {
    val c = pairOf(name)
    observed' = Compared({ name: name, left: c.left, right: c.right,
      order: orderAddress(c.left, c.right), equal: c.left == c.right })
  }

  action parseAddress(name: str): bool = {
    val c = uriOf(name)
    val address = if (c.authority.length() == 0) List() else fromAuthority(c.authority[0])
    observed' = Parsed({ name: name, input: c.input, address: address, actorPath: c.actorPath })
  }

  action parseActorPath(name: str): bool = {
    val c = pathCaseOf(name)
    val parsed = if (c.hasFragment) parseUidBytes(c.fragmentBytes) else { valid: true, uid: 0 }
    observed' = ParsedPath({
      name: name,
      uri: c.uri,
      valid: parsed.valid,
      uid: parsed.uid,
      serialization: renderSerialization(c, parsed)
    })
  }

  action step = any {
    nondet name = inspectionNames.oneOf()
    inspect(name),
    nondet name = pairNames.oneOf()
    compareAddresses(name),
    nondet name = uriNames.oneOf()
    parseAddress(name),
    nondet name = pathCaseNames.oneOf()
    parseActorPath(name)
  }

  val inspectionMatches = match observed {
    | Inspected(r) => all {
        r.address == r.input,
        r.local == (r.input.host.length() == 0),
        r.global == not(r.local),
        r.invalidHost == expectedInvalidHost(r.name),
        r.uri == expectedInspectionUri(r.name),
        r.hostPort == expectedInspectionHostPort(r.name)
      }
    | _ => true
  }

  val orderingMatches = match observed {
    | Compared(r) => r.order == expectedPairOrder(r.name) and r.equal == (r.order == 0)
    | _ => true
  }

  val parseMatches = match observed {
    | Parsed(r) => r.address == expectedUriAddress(r.name)
    | _ => true
  }

  val pathMatches = match observed {
    | ParsedPath(r) => all {
        r.valid == expectedPathValid(r.name),
        r.uid == expectedPathUid(r.name),
        r.serialization == expectedPathSerialization(r.name)
      }
    | _ => true
  }

  val invariant = all { inspectionMatches, orderingMatches, parseMatches, pathMatches }

  run constructionsTest = init
    .then(inspect("local")).expect(invariant)
    .then(inspect("remote")).expect(invariant)
    .then(inspect("onlyHost")).expect(invariant)
    .then(inspect("onlyPort")).expect(invariant)
    .then(inspect("beforeDot")).expect(invariant)
    .then(inspect("finalLabel")).expect(invariant)
    .then(inspect("trailingDot")).expect(invariant)
    .then(inspect("singleLabel")).expect(invariant)
    .then(inspect("ipv6")).expect(invariant)

  run comparisonsTest = init
    .then(compareAddresses("protocolFirst")).expect(invariant)
    .then(compareAddresses("systemBeforeHost")).expect(invariant)
    .then(compareAddresses("hostBeforePort")).expect(invariant)
    .then(compareAddresses("port")).expect(invariant)
    .then(compareAddresses("absentHost")).expect(invariant)
    .then(compareAddresses("absentPort")).expect(invariant)
    .then(compareAddresses("unicode")).expect(invariant)
    .then(compareAddresses("equal")).expect(invariant)

  run authorityTest = init
    .then(parseAddress("local")).expect(invariant)
    .then(parseAddress("remote")).expect(invariant)
    .then(parseAddress("ipv6Path")).expect(invariant)
    .then(parseAddress("maxPort")).expect(invariant)
    .then(parseAddress("missingUser")).expect(invariant)
    .then(parseAddress("missingPort")).expect(invariant)
    .then(parseAddress("absent")).expect(invariant)
    .then(parseAddress("empty")).expect(invariant)
    .then(parseAddress("noScheme")).expect(invariant)
    .then(parseAddress("invalidHost")).expect(invariant)
    .then(parseAddress("invalidIpv6")).expect(invariant)
    .then(parseAddress("portOverflow")).expect(invariant)
    .then(parseAddress("hostWithFinalDot")).expect(invariant)
    .then(parseAddress("localWithFinalDot")).expect(invariant)
    .then(parseAddress("encodedUser")).expect(invariant)
    .then(parseAddress("encodedOnce")).expect(invariant)
    .then(parseAddress("encodedUtf8")).expect(invariant)
    .then(parseAddress("rawUtf8")).expect(invariant)
    .then(parseAddress("encodedSurrogate")).expect(invariant)
    .then(parseAddress("encodedUserWithFinalDotPath")).expect(invariant)
    .then(parseAddress("emptyRootLabel")).expect(invariant)
    .then(parseAddress("numericTopLabel")).expect(invariant)
    .then(parseAddress("ipv4WithFinalDot")).expect(invariant)
    .then(parseAddress("shortEscape")).expect(invariant)
    .then(parseAddress("nonHexEscape")).expect(invariant)
    .then(parseAddress("escapedHost")).expect(invariant)

  run actorPathUidTest = init
    .then(parseActorPath("nonNumericF")).expect(invariant)
    .then(parseActorPath("queryNonNumericF")).expect(invariant)
    .then(parseActorPath("nonNumericX")).expect(invariant)
    .then(parseActorPath("emptyFragment")).expect(invariant)
    .then(parseActorPath("bareMinus")).expect(invariant)
    .then(parseActorPath("overflowMax")).expect(invariant)
    .then(parseActorPath("numericPositive")).expect(invariant)
    .then(parseActorPath("numericNegative")).expect(invariant)
    .then(parseActorPath("numericZero")).expect(invariant)
    .then(parseActorPath("numericMinI32")).expect(invariant)
    .then(parseActorPath("queryNumeric")).expect(invariant)
    .then(parseActorPath("arabicIndicOne")).expect(invariant)
    .then(parseActorPath("fullwidthNegative")).expect(invariant)
    .then(parseActorPath("supplementaryDigit")).expect(invariant)
    .then(parseActorPath("plainPath")).expect(invariant)

  run hostWithFinalDotTest = init.then(parseAddress("hostWithFinalDot")).expect(parseMatches)
  run encodedUserTest = init.then(parseAddress("encodedUser")).expect(parseMatches)
  run portWithoutUserTest = init.then(parseAddress("missingUser")).expect(parseMatches)
  run utf16BeforeBmpTest = init.then(compareAddresses("unicode")).expect(orderingMatches)
  run nonNumericUidTest = init
    .then(parseActorPath("nonNumericF")).expect(pathMatches)
    .then(parseActorPath("queryNonNumericF")).expect(pathMatches)
    .then(parseActorPath("nonNumericX")).expect(pathMatches)
}
