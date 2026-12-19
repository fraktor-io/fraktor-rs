-- SPDX-License-Identifier: Apache-2.0
namespace TestOnlyModule

/-- Whether a file is built only with tests, from whether each declaration that loads it is
    under `cfg(test)`. A file nothing declares is not. -/
def testOnly (gated : List Bool) : Bool :=
  !gated.isEmpty && gated.all id

end TestOnlyModule
