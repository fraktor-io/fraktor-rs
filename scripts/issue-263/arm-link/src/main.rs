// SPDX-License-Identifier: Apache-2.0

#![no_std]
#![no_main]

#[cfg(feature = "provider")]
extern crate cortex_m;
// The bundle defines the execution host the binary links, and nothing else
// here names it.
extern crate fraktor_actor as _;

use core::{
  alloc::{GlobalAlloc, Layout},
  hint::{black_box, spin_loop},
  panic::PanicInfo,
  ptr::null_mut,
};

use fraktor_actor_kernel::kernel::collections::double_linked_list::DoubleLinkedList;

// The empty list needs no allocation. Fail any allocation if the ELF is run.
struct LinkOnlyAllocator;

unsafe impl GlobalAlloc for LinkOnlyAllocator {
  unsafe fn alloc(&self, _layout: Layout) -> *mut u8 {
    null_mut()
  }

  unsafe fn dealloc(&self, _ptr: *mut u8, _layout: Layout) {}
}

#[global_allocator]
static ALLOCATOR: LinkOnlyAllocator = LinkOnlyAllocator;

#[panic_handler]
fn panic(_info: &PanicInfo<'_>) -> ! {
  halt()
}

#[no_mangle]
pub extern "C" fn entry() -> ! {
  black_box(DoubleLinkedList::<u8>::new());
  halt()
}

fn halt() -> ! {
  loop {
    spin_loop();
  }
}
