//! Wait-free, cache-line-padded single-producer single-consumer (SPSC) ring buffer.
//!
//! Design properties:
//! - Power-of-two capacity with bitmask indexing (no modulo division).
//! - Producer `head` and consumer `tail` reside on separate 64-byte cache lines
//!   (`#[repr(align(64))]`) to eliminate false sharing.
//! - Each endpoint caches the peer cursor locally and only issues an `Acquire` load
//!   when the local view appears full (producer) or empty (consumer), minimizing
//!   cross-core cache-line bouncing.
//! - Strict `Acquire`/`Release` memory ordering — no locks, no syscalls, no heap
//!   allocations after construction.
//! - Confined `unsafe` only inside this module, with documented invariants and
//!   clean `Drop` handling for remaining live entries.

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

#[repr(align(64))]
struct CachePadded<T>(T);

struct SpscInner<T> {
    buffer: Box<[UnsafeCell<MaybeUninit<T>>]>,
    mask: usize,
    capacity: usize,
    head: CachePadded<AtomicUsize>,
    tail: CachePadded<AtomicUsize>,
    closed: CachePadded<AtomicBool>,
}

// SAFETY: `SpscInner` enforces exclusive single-producer ownership of `head` and
// slots being written, and exclusive single-consumer ownership of `tail` and
// slots being read, synchronized via Acquire/Release ordering on `head`/`tail`.
unsafe impl<T: Send> Sync for SpscInner<T> {}
unsafe impl<T: Send> Send for SpscInner<T> {}

impl<T> Drop for SpscInner<T> {
    fn drop(&mut self) {
        let mut tail = *self.tail.0.get_mut();
        let head = *self.head.0.get_mut();
        while tail != head {
            let idx = tail & self.mask;
            // SAFETY: Every slot in `[tail, head)` was initialized by the producer
            // and has not yet been read/dropped by the consumer.
            unsafe {
                (*self.buffer[idx].get()).assume_init_drop();
            }
            tail = tail.wrapping_add(1);
        }
    }
}

/// Producer endpoint of a bounded wait-free SPSC ring buffer.
pub struct SpscProducer<T> {
    inner: Arc<SpscInner<T>>,
    cached_tail: usize,
    head: usize,
}

/// Consumer endpoint of a bounded wait-free SPSC ring buffer.
pub struct SpscConsumer<T> {
    inner: Arc<SpscInner<T>>,
    cached_head: usize,
    tail: usize,
}

/// Creates a bounded wait-free SPSC ring buffer with power-of-two capacity
/// rounded up from `min_capacity` (minimum 2).
pub fn spsc_channel<T: Send>(min_capacity: usize) -> (SpscProducer<T>, SpscConsumer<T>) {
    let capacity = min_capacity.max(2).next_power_of_two();
    let mut vec = Vec::with_capacity(capacity);
    vec.resize_with(capacity, || UnsafeCell::new(MaybeUninit::uninit()));

    let inner = Arc::new(SpscInner {
        buffer: vec.into_boxed_slice(),
        mask: capacity - 1,
        capacity,
        head: CachePadded(AtomicUsize::new(0)),
        tail: CachePadded(AtomicUsize::new(0)),
        closed: CachePadded(AtomicBool::new(false)),
    });

    let producer = SpscProducer {
        inner: inner.clone(),
        cached_tail: 0,
        head: 0,
    };
    let consumer = SpscConsumer {
        inner,
        cached_head: 0,
        tail: 0,
    };
    (producer, consumer)
}

impl<T> SpscProducer<T> {
    #[inline(always)]
    pub fn capacity(&self) -> usize {
        self.inner.capacity
    }

    /// Attempts to push `value` without blocking. Returns `Err(value)` if full
    /// or if the consumer has been dropped.
    #[inline(always)]
    pub fn try_push(&mut self, value: T) -> Result<(), T> {
        if self.inner.closed.0.load(Ordering::Relaxed) {
            return Err(value);
        }
        if self.head.wrapping_sub(self.cached_tail) == self.inner.capacity {
            self.cached_tail = self.inner.tail.0.load(Ordering::Acquire);
            if self.head.wrapping_sub(self.cached_tail) == self.inner.capacity {
                return Err(value);
            }
        }
        let idx = self.head & self.inner.mask;
        // SAFETY: Ring has at least one free slot, and we are the sole producer.
        // Slot `idx` is not accessible to the consumer until `head` advances with Release.
        unsafe {
            (*self.inner.buffer[idx].get()).write(value);
        }
        self.head = self.head.wrapping_add(1);
        self.inner.head.0.store(self.head, Ordering::Release);
        Ok(())
    }

    /// Returns `true` if the consumer side has been dropped.
    #[inline(always)]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.0.load(Ordering::Acquire)
    }

    /// Spins with `std::hint::spin_loop()` until `value` is pushed or the consumer drops.
    #[inline]
    pub fn push_spin(&mut self, mut value: T) -> Result<(), T> {
        loop {
            match self.try_push(value) {
                Ok(()) => return Ok(()),
                Err(v) => {
                    if self.is_closed() {
                        return Err(v);
                    }
                    value = v;
                    std::hint::spin_loop();
                }
            }
        }
    }
}

impl<T> Drop for SpscProducer<T> {
    fn drop(&mut self) {
        self.inner.closed.0.store(true, Ordering::Release);
    }
}

impl<T> SpscConsumer<T> {
    #[inline(always)]
    pub fn capacity(&self) -> usize {
        self.inner.capacity
    }

    /// Attempts to pop one item without blocking.
    ///
    /// Returns:
    /// - `Some(value)` if an item was available.
    /// - `None` if currently empty (use [`Self::is_closed`] to detect shutdown).
    #[inline(always)]
    pub fn try_pop(&mut self) -> Option<T> {
        if self.tail == self.cached_head {
            self.cached_head = self.inner.head.0.load(Ordering::Acquire);
            if self.tail == self.cached_head {
                return None;
            }
        }
        let idx = self.tail & self.inner.mask;
        // SAFETY: `tail != cached_head` (loaded with Acquire), so the producer has
        // finished writing slot `idx` with Release ordering. We are the sole consumer.
        let value = unsafe { (*self.inner.buffer[idx].get()).assume_init_read() };
        self.tail = self.tail.wrapping_add(1);
        self.inner.tail.0.store(self.tail, Ordering::Release);
        Some(value)
    }

    /// Returns `true` if the producer has disconnected AND the ring is empty.
    #[inline(always)]
    pub fn is_closed_and_empty(&mut self) -> bool {
        if self.tail != self.cached_head {
            return false;
        }
        let closed = self.inner.closed.0.load(Ordering::Acquire);
        self.cached_head = self.inner.head.0.load(Ordering::Acquire);
        closed && self.tail == self.cached_head
    }
}

impl<T> Drop for SpscConsumer<T> {
    fn drop(&mut self) {
        self.inner.closed.0.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_line_alignment() {
        assert!(std::mem::align_of::<CachePadded<AtomicUsize>>() >= 64);
    }

    #[test]
    fn fifo_order_and_wraparound() {
        let (mut tx, mut rx) = spsc_channel::<u64>(4);
        assert_eq!(tx.capacity(), 4);

        for round in 0..10u64 {
            let base = round * 100;
            for i in 0..4u64 {
                assert!(tx.try_push(base + i).is_ok());
            }
            assert_eq!(tx.try_push(999), Err(999));
            for i in 0..4u64 {
                assert_eq!(rx.try_pop(), Some(base + i));
            }
            assert_eq!(rx.try_pop(), None);
        }
    }

    #[test]
    fn cross_thread_stress_preserves_order() {
        const N: u64 = 200_000;
        let (mut tx, mut rx) = spsc_channel::<u64>(1024);

        let producer = std::thread::spawn(move || {
            for i in 0..N {
                tx.push_spin(i).expect("consumer alive");
            }
        });

        let mut expected = 0u64;
        while expected < N {
            if let Some(val) = rx.try_pop() {
                assert_eq!(val, expected);
                expected += 1;
            } else {
                std::hint::spin_loop();
            }
        }
        producer.join().expect("producer ok");
        assert!(rx.is_closed_and_empty());
    }

    #[test]
    fn drops_unconsumed_non_copy_items() {
        let drops = Arc::new(AtomicUsize::new(0));
        struct DropCounter(Arc<AtomicUsize>);
        impl Drop for DropCounter {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        {
            let (mut tx, mut rx) = spsc_channel(8);
            for _ in 0..5 {
                assert!(tx.try_push(DropCounter(drops.clone())).is_ok());
            }
            let _ = rx.try_pop(); // 1 dropped here
            assert_eq!(drops.load(Ordering::Relaxed), 1);
            // remaining 4 dropped when ring drops
        }
        assert_eq!(drops.load(Ordering::Relaxed), 5);
    }
}
