// SPDX-License-Identifier: Apache-2.0
// Which Chrome for Testing build the browser Wasm run installs, and whether a downloaded zip is
// that build (#1718). Each state is one download.
module chrome_pin {
  // One download of Chrome for Testing: the runner's OS and architecture, whether the zip's SHA-256
  // is the pinned one for that build, and whether the binary extracted from it is the pinned one. A
  // zip or a binary changed after the zip was verified leaves the binary `other`.
  type Download = { os: str, arch: str, digest: str, binary: str }

  pure def supported(d: Download): bool =
    Set("linux", "macos").contains(d.os) and Set("x86_64", "aarch64").contains(d.arch)

  pure def install(d: Download): str =
    if (not(supported(d))) "unsupported"
    else if (d.digest != "pinned") "digest-mismatch"
    else if (d.binary != "pinned") "binary-mismatch"
    else "installed"

  pure def download(os: str, arch: str, digest: str, binary: str): Download = {
    os: os, arch: arch, digest: digest, binary: binary,
  }

  pure val downloads = [
    download("linux", "x86_64", "pinned", "pinned"),
    download("linux", "aarch64", "other", "pinned"),
    download("macos", "aarch64", "pinned", "pinned"),
    download("macos", "x86_64", "other", "pinned"),
    download("windows", "x86_64", "pinned", "pinned"),
    download("linux", "riscv64", "pinned", "pinned"),
    download("linux", "aarch64", "pinned", "other"),
    download("linux", "x86_64", "other", "pinned"),
    download("macos", "x86_64", "pinned", "pinned"),
    download("macos", "aarch64", "other", "pinned"),
    download("windows", "aarch64", "other", "pinned"),
    download("linux", "x86_64", "pinned", "other"),
    download("macos", "aarch64", "pinned", "pinned"),
    download("linux", "aarch64", "other", "pinned"),
    download("linux", "x86_64", "pinned", "pinned"),
  ]

  var index: int
  var fetched: Download
  var installed: str

  action visit(i: int): bool = all {
    index' = i,
    fetched' = downloads[i],
    installed' = install(downloads[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % downloads.length())

  // The rule, stated without the decision order of `install`: a build is installed exactly when
  // one is pinned for the runner and the zip's digest is the pinned one, and every outcome occurs.
  val safe = and {
    Set("installed", "unsupported", "digest-mismatch", "binary-mismatch").forall(v => downloads.indices().exists(i => install(downloads[i]) == v)),
    (installed == "installed") == (supported(fetched) and fetched.digest == "pinned" and fetched.binary == "pinned"),
    (fetched.binary != "pinned") implies installed != "installed",
    (fetched.digest != "pinned") implies installed != "installed",
    not(supported(fetched)) implies installed == "unsupported",
  }

  run installTest = init
    .then(all { assert(installed == "installed"), step })
    .then(all { assert(installed == "digest-mismatch"), step })
    .then(all { assert(installed == "installed"), step })
    .then(all { assert(installed == "digest-mismatch"), step })
    .then(all { assert(installed == "unsupported"), step })
}
