//! Thread-local allocation accounting for synchronous request-encoding regressions.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct CountingAllocator;
thread_local! {
    static ALLOCATED: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn record(bytes: usize) {
    ALLOCATED.with(|count| {
        if let Some((total, max_single)) = count.get() {
            count.set(Some((total + bytes, max_single.max(bytes))));
        }
    });
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
    }
}

/// Measure allocation requests on this thread while `operation` runs, returning `(result, total_bytes, max_single_bytes)`.
#[allow(dead_code)]
pub fn allocated_with_max<T>(operation: impl FnOnce() -> T) -> (T, usize, usize) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            ALLOCATED.with(|count| count.set(None));
        }
    }
    ALLOCATED.with(|count| {
        assert!(
            count.get().is_none(),
            "allocation measurements must not nest"
        );
        count.set(Some((0, 0)));
    });
    let reset = Reset;
    let result = operation();
    let (total, max_single) = ALLOCATED.with(|count| count.get().unwrap());
    drop(reset);
    (result, total, max_single)
}

/// Measure total allocation bytes on this thread while `operation` runs.
#[allow(dead_code)]
pub fn allocated<T>(operation: impl FnOnce() -> T) -> (T, usize) {
    let (result, total, _max_single) = allocated_with_max(operation);
    (result, total)
}
