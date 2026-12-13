# SPDX-License-Identifier: Apache-2.0
"""Tests of check.py's reading of the ELF file, of cargo's output and of
the sources it takes the names and marks from."""

import json
import struct
import unittest
from collections import Counter

import check

SLICE = "LIBRARY_EXTENSIONS"
FRAKTOR_MARK = 0x4652_4B46
LIBRARY_MARK = 0x4652_4B4C
KNOWN = check.RegistrationMarks(
    {FRAKTOR_MARK: "FRAKTOR_MARK", LIBRARY_MARK: "LIBRARY_MARK"}, Counter({"FRAKTOR_MARK": 2, "LIBRARY_MARK": 1})
)
FLASH = check.Region(0x0800_0000, 0x0100_0000)
SHT_NOBITS = 8


def entries(*marks):
    return b"".join(struct.pack("<II", mark, 0x0800_0101) for mark in marks)


ALL_REGISTRATIONS = entries(FRAKTOR_MARK, FRAKTOR_MARK, LIBRARY_MARK)


def elf32(sections):
    """A 32-bit little-endian ELF file with these (name, type, address,
    contents) sections; a NOBITS section takes its size as contents."""
    names = b"\0"
    body = b""
    headers = [b"\0" * 40]
    for name, kind, address, contents in sections + [(".shstrtab", 3, 0, None)]:
        name_offset = len(names)
        names += name.encode() + b"\0"
        if name == ".shstrtab":
            contents = names
        offset = 52 + len(body)
        if kind == SHT_NOBITS:
            size = contents
        else:
            size = len(contents)
            body += contents
        headers.append(struct.pack("<10I", name_offset, kind, 0, address, offset, size, 0, 0, 4, 0))
    shoff = 52 + len(body)
    header = struct.pack(
        "<16sHHIIIIIHHHHHH",
        b"\x7fELF\x01\x01\x01" + b"\0" * 9,
        2,
        40,
        1,
        0,
        0,
        shoff,
        0,
        52,
        32,
        0,
        40,
        len(headers),
        len(headers) - 1,
    )
    return header + body + b"".join(headers)


def rodata_then(section_address, contents, kind=check.SHT_PROGBITS):
    rodata = (".rodata", check.SHT_PROGBITS, 0x0800_1000, b"\0" * 0x100)
    return check.read_sections(elf32([rodata, (f"linkme_{SLICE}", kind, section_address, contents)]))


class PlacementTest(unittest.TestCase):
    def place(self, sections):
        return check.placement(sections, SLICE, FLASH, KNOWN)[0]

    def test_all_registrations_in_flash_after_rodata_are_placed(self):
        self.assertEqual(self.place(rodata_then(0x0800_1100, ALL_REGISTRATIONS)), check.IN_FLASH)

    def test_a_section_in_ram_is_outside_flash(self):
        self.assertEqual(self.place(rodata_then(0x2000_000C, ALL_REGISTRATIONS)), check.OUTSIDE_FLASH)

    def test_a_section_that_runs_past_flash_is_outside_it(self):
        self.assertEqual(self.place(rodata_then(0x08FF_FFF8, ALL_REGISTRATIONS)), check.OUTSIDE_FLASH)

    def test_a_missing_section_is_reported(self):
        rodata = (".rodata", check.SHT_PROGBITS, 0x0800_1000, b"\0" * 4)
        self.assertEqual(self.place(check.read_sections(elf32([rodata]))), check.NO_SECTION)

    def test_a_section_without_contents_in_the_file_is_not_in_the_image(self):
        self.assertEqual(
            self.place(rodata_then(0x0800_1100, len(ALL_REGISTRATIONS), kind=SHT_NOBITS)), check.NOT_IN_IMAGE
        )

    def test_a_section_inside_rodata_is_before_its_end(self):
        self.assertEqual(self.place(rodata_then(0x0800_1080, ALL_REGISTRATIONS)), check.BEFORE_RODATA)

    def test_a_missing_registration_is_wrong_contents(self):
        self.assertEqual(
            self.place(rodata_then(0x0800_1100, entries(FRAKTOR_MARK, LIBRARY_MARK))), check.WRONG_CONTENTS
        )

    def test_an_entry_without_a_mark_is_wrong_contents(self):
        self.assertEqual(
            self.place(rodata_then(0x0800_1100, entries(FRAKTOR_MARK, 0, LIBRARY_MARK))), check.WRONG_CONTENTS
        )


class ReadCargoTest(unittest.TestCase):
    def test_reads_the_kernel_crates_out_dir_the_binary_and_the_errors(self):
        lines = [
            "   Compiling fraktor-actor v0.0.0",
            json.dumps(
                {
                    "reason": "build-script-executed",
                    "package_id": "path+file:///w/crates/fraktor-actor-port#0.0.0",
                    "out_dir": "/t/build/fraktor-actor-port-1/out",
                }
            ),
            json.dumps(
                {
                    "reason": "build-script-executed",
                    "package_id": "path+file:///w/crates/fraktor-actor-kernel#0.0.0",
                    "out_dir": "/t/build/fraktor-actor-kernel-2/out",
                }
            ),
            json.dumps(
                {
                    "reason": "build-script-executed",
                    "package_id": "path+file:///w/crates/fraktor-actor#0.0.0",
                    "out_dir": "/t/build/fraktor-actor-3/out",
                }
            ),
            json.dumps(
                {
                    "reason": "compiler-message",
                    "message": {"level": "error", "rendered": "error: linking with `rust-lld` failed\n"},
                }
            ),
            json.dumps(
                {
                    "reason": "compiler-artifact",
                    "target": {"name": "embedded-link-check"},
                    "executable": "/t/thumbv7em-none-eabihf/debug/embedded-link-check",
                }
            ),
        ]
        build = check.read_cargo(0, "\n".join(lines))
        self.assertEqual(str(build.out_dir), "/t/build/fraktor-actor-kernel-2/out")
        self.assertEqual(str(build.executable), "/t/thumbv7em-none-eabihf/debug/embedded-link-check")
        self.assertEqual(build.errors, ("error: linking with `rust-lld` failed\n",))

    def test_reads_the_older_spelling_of_the_package_id(self):
        line = json.dumps(
            {
                "reason": "build-script-executed",
                "package_id": "fraktor-actor-kernel 0.0.0 (path+file:///w/crates/fraktor-actor-kernel)",
                "out_dir": "/t/out",
            }
        )
        self.assertEqual(str(check.read_cargo(0, line).out_dir), "/t/out")


class SourcesTest(unittest.TestCase):
    def test_the_slice_and_marks_are_read_from_fraktor_actor(self):
        source = check.SLICE_SOURCE.read_text()
        self.assertEqual(check.slice_name(source), SLICE)
        self.assertEqual(check.marks(source).names, KNOWN.names)

    def test_the_expected_internal_count_is_read_from_the_kernel(self):
        source = "\n".join(
            (
                f"const FRAKTOR_MARK: u32 = {FRAKTOR_MARK:#x};",
                f"const LIBRARY_MARK: u32 = {LIBRARY_MARK:#x};",
                "const EXPECTED_FROM_FRAKTOR: usize = 3;",
            )
        )
        self.assertEqual(check.marks(source).counts, Counter({"FRAKTOR_MARK": 3, "LIBRARY_MARK": 1}))

    def test_the_flash_region_is_read_from_memory_x(self):
        self.assertEqual(check.flash((check.HERE / "memory.x").read_text()), FLASH)


if __name__ == "__main__":
    unittest.main()
