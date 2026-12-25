//! Endings with a caller whose code panics, memory after a burst, and looks
//! that must not say "nothing" beside items.

use flowline::{Flowline, FlowlineTx, GetTimeoutError, ReceiverId, StatusSink, TryGet, TryGetOne};
use std::alloc::{GlobalAlloc, Layout, System};
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::thread;
use std::time::Duration;

/// Counts the bytes in use.
struct Counting;
static IN_USE: AtomicIsize = AtomicIsize::new(0);

// SAFETY: hands everything on to the system's allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        IN_USE.fetch_add(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        IN_USE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// One test at a time: the bytes are counted for the whole process.
static ALONE: Mutex<()> = Mutex::new(());

fn alone() -> impl Drop {
    ALONE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn megabytes() -> f64 {
    IN_USE.load(Ordering::Relaxed) as f64 / 1e6
}

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

fn panics(f: impl FnOnce()) -> bool {
    catch_unwind(AssertUnwindSafe(f)).is_err()
}

/// Panics when it is dropped, if it is `true`.
struct Rude(bool);

impl Drop for Rude {
    fn drop(&mut self) {
        assert!(!self.0 || thread::panicking(), "rude item");
    }
}

#[test]
fn an_item_that_panics_when_dropped_does_not_stop_a_cancel_halfway() {
    let _alone = alone();
    let flowline = Flowline::<Rude>::builder().lanes(nz(2)).build();
    let (first, second) = (flowline.tx().unwrap(), flowline.tx().unwrap());
    let rx = flowline.rx(nz(1), nz(2)).unwrap();
    // The reader is busy with one it holds; two more wait.
    first.send(Rude(false)).unwrap();
    let held = rx.get_one().unwrap_or_else(|_| panic!("an item was sent"));
    first.send(Rude(true)).unwrap();
    assert!(panics(|| flowline.cancel()));
    assert!(second.send(Rude(false)).is_err(), "the other lane is open");
    assert!(matches!(rx.try_get_one(), TryGetOne::Cancelled));
    drop(held);
}

struct Panicky {
    at_shutdown: bool,
    at_registering: Arc<AtomicBool>,
}

impl Clone for Panicky {
    fn clone(&self) -> Self {
        Self {
            at_shutdown: self.at_shutdown,
            at_registering: Arc::clone(&self.at_registering),
        }
    }
}

impl StatusSink for Panicky {
    fn graceful_shutdown_started(&self) {
        assert!(!self.at_shutdown, "sink");
    }
    fn receiver_registered(&self, _: ReceiverId) {
        assert!(!self.at_registering.swap(false, Ordering::Relaxed), "sink");
    }
}

#[test]
fn a_report_that_panics_does_not_keep_a_shutdown_from_ending() {
    let _alone = alone();
    let sink = Panicky {
        at_shutdown: true,
        at_registering: Arc::default(),
    };
    let flowline = Flowline::<u32>::builder().build_with_sink(sink);
    let rx = flowline.rx(nz(1), nz(2)).unwrap();
    assert!(panics(|| flowline.graceful_shutdown()));
    let end = rx.get_one_timeout(Duration::from_secs(10));
    assert_eq!(end, Err(GetTimeoutError::NoMoreWork));
}

#[test]
fn a_report_that_panics_leaves_no_reader_behind() {
    let _alone = alone();
    let sink = Panicky {
        at_shutdown: false,
        at_registering: Arc::new(AtomicBool::new(true)),
    };
    let flowline = Flowline::<u32>::builder().lanes(nz(1)).build_with_sink(sink);
    assert!(panics(|| drop(flowline.rx(nz(1), nz(100)))));
    let rx = flowline.rx(nz(1), nz(100)).unwrap();
    flowline.tx().unwrap().send_batch((0..100).collect()).unwrap();
    // A reader nobody has would be left its half.
    assert_eq!(rx.try_get(nz(100)), TryGet::Items((0..100).collect()));
}

#[test]
fn a_batch_is_made_up_from_several_lanes() {
    let _alone = alone();
    let flowline = Flowline::<u32>::builder().lanes(nz(2)).build();
    let (first, second) = (flowline.tx().unwrap(), flowline.tx().unwrap());
    let rx = flowline.rx(nz(1), nz(100)).unwrap();
    first.send(1).unwrap();
    second.send(2).unwrap();
    assert_eq!(rx.get(nz(100)), Ok(vec![1, 2]));
}

#[test]
fn what_a_reader_gave_back_is_ahead_of_newer_items() {
    let _alone = alone();
    let flowline = Flowline::<u32>::builder().lanes(nz(1)).build();
    let tx = flowline.tx().unwrap();
    let leaves = flowline.rx(nz(1), nz(100)).unwrap();
    tx.send_batch((1..=8).collect()).unwrap();
    assert_eq!(leaves.get_one(), Ok(1));
    let stays = flowline.rx(nz(1), nz(100)).unwrap();
    let _idle = flowline.rx(nz(1), nz(100)).unwrap();
    drop(leaves);
    tx.send_batch((9..=16).collect()).unwrap();
    let got: Vec<_> = (0..15).map(|_| stays.get_one().unwrap()).collect();
    assert!(got.is_sorted(), "{got:?}");
}

#[test]
fn a_reader_that_never_waits_gives_a_bursts_memory_back() {
    let _alone = alone();
    let flowline = Flowline::<[u64; 8]>::builder().lanes(nz(2)).build();
    let rx = flowline.rx(nz(16), nz(64)).unwrap();
    let tx = flowline.tx().unwrap();
    let before = megabytes();
    (0..200_000).for_each(|_| tx.send([0; 8]).unwrap());
    let burst = megabytes() - before;
    while let TryGetOne::Item(_) = rx.try_get_one() {}
    let after = megabytes() - before;
    assert!(burst > 12.0 && after < 1.0, "{burst} MB, then {after}");
}

#[test]
fn storage_is_kept_by_its_size_and_not_by_its_items() {
    let _alone = alone();
    type Big = [u8; 16_384];
    let flowline = Flowline::<Big>::builder().lanes(nz(4)).build();
    let rx = flowline.rx(nz(16), nz(64)).unwrap();
    let senders: Vec<FlowlineTx<Big>> = (0..4).map(|_| flowline.tx().unwrap()).collect();
    let before = megabytes();
    for _ in 0..2 {
        for tx in &senders {
            (0..500).for_each(|_| tx.send([0; 16_384]).unwrap());
        }
        while rx.get_one_timeout(Duration::from_millis(1)).is_ok() {}
    }
    let after = megabytes() - before;
    // A quarter for each of its nine queues at most.
    assert!(after < 2.5, "an empty flowline holds {after} MB");
}

#[test]
fn a_reader_without_a_limit_gives_its_buffer_back() {
    let _alone = alone();
    let flowline = Flowline::<u64>::builder().lanes(nz(1)).build();
    let rx = flowline.rx(nz(1), nz(usize::MAX)).unwrap();
    let before = megabytes();
    flowline
        .tx()
        .unwrap()
        .send_batch((0..500_000).collect())
        .unwrap();
    while rx.get_one_timeout(Duration::from_millis(1)).is_ok() {}
    let after = megabytes() - before;
    assert!(after < 1.0, "an empty reader holds {after} MB");
}

/// The two halves of a lane change places while other readers look at it.
#[test]
fn a_look_does_not_find_nothing_beside_a_thousand_items() {
    let _alone = alone();
    let flowline = Flowline::<u64>::builder().lanes(nz(1)).build();
    let tx = flowline.tx().unwrap();
    let readers: Vec<_> = (0..4).map(|_| flowline.rx(nz(1), nz(2)).unwrap()).collect();
    for round in 0..300 {
        tx.send_batch((0..1_000).collect()).unwrap();
        let (start, nothing) = (Barrier::new(readers.len()), AtomicUsize::new(0));
        thread::scope(|scope| {
            for rx in &readers {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..100 {
                        if !matches!(rx.try_get_one(), TryGetOne::Item(_)) {
                            nothing.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        assert_eq!(
            nothing.into_inner(),
            0,
            "round {round}: at least 600 items were left"
        );
        while let TryGetOne::Item(_) = readers[0].try_get_one() {}
    }
}

#[test]
fn a_flowline_tells_how_much_waits_and_a_reader_is_an_iterator() {
    let _alone = alone();
    let flowline = Flowline::<u32>::builder().build();
    let rx = flowline.rx(nz(2), nz(4)).unwrap();
    assert!(flowline.is_empty());
    flowline.tx().unwrap().send_batch((0..10).collect()).unwrap();
    assert_eq!(rx.get_one(), Ok(0));
    assert_eq!(flowline.len(), 9);
    flowline.graceful_shutdown();
    let (done, reader) = mpsc::channel();
    thread::spawn(move || done.send(rx.iter().collect::<Vec<_>>()).unwrap());
    let got = reader.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(got, (1..10).collect::<Vec<_>>());
}
