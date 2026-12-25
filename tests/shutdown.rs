//! A graceful shutdown ends, and hands out every item, whatever moment it
//! falls on. The moments that went wrong are a few instructions wide, so
//! each case shuts down as many flowlines as it can for a few seconds, on more
//! threads than there are cores.

use flowline::{Flowline, FlowlineRx, TryGetOne};
use std::num::NonZeroUsize;
use std::sync::Barrier;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

/// Reads until the flowline says that nothing more comes, or until `leave_after`
/// items, and then drops the reader with whatever it was handed. Returns the
/// items it took, or `None` if the end never came.
fn read(rx: FlowlineRx<u32>, leave_after: Option<u32>) -> Option<u32> {
    let mut taken = 0;
    let mut last = Instant::now();
    loop {
        if leave_after == Some(taken) {
            return Some(taken);
        }
        match rx.try_get_one() {
            TryGetOne::Item(_) => {
                taken += 1;
                last = Instant::now();
            }
            TryGetOne::NoMoreWork | TryGetOne::Cancelled => return Some(taken),
            TryGetOne::Empty | TryGetOne::InShutdown => {
                if last.elapsed() > Duration::from_secs(10) {
                    return None;
                }
                std::thread::yield_now();
            }
        }
    }
}

fn shut_down_often(lanes: usize, readers: usize, items: u32, leave_after: Option<u32>) {
    let runs = AtomicUsize::new(0);
    let until = Instant::now() + Duration::from_secs(4);
    let one_run = || {
        let flowline = Flowline::<u32>::builder().lanes(nz(lanes)).build();
        let readers: Vec<_> = (0..readers)
            .map(|k| {
                let rx = flowline.rx(nz(8), nz(64)).unwrap();
                let leave_after = leave_after.filter(|_| k == 0);
                std::thread::spawn(move || read(rx, leave_after))
            })
            .collect();
        let tx = flowline.tx().unwrap();
        for i in 0..items {
            tx.send(i).unwrap();
            if i % 7 == 0 {
                std::thread::yield_now();
            }
        }
        flowline.graceful_shutdown();
        let taken: Vec<_> = readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .collect();
        let run = runs.fetch_add(1, Ordering::Relaxed);
        assert!(
            taken.iter().all(Option::is_some),
            "run {run} never ended: {taken:?}"
        );
        assert_eq!(
            taken.iter().flatten().sum::<u32>(),
            items,
            "run {run} lost items: {taken:?}"
        );
    };
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                while Instant::now() < until {
                    one_run();
                }
            });
        }
    });
}

#[test]
fn the_last_items_reach_the_only_reader() {
    // Few items, so that many shutdowns fall on the arrival of the last one.
    shut_down_often(1, 1, 1, None);
    shut_down_often(1, 1, 20, None);
}

#[test]
fn several_readers_share_the_last_items() {
    shut_down_often(2, 3, 20, None);
}

#[test]
fn many_readers_share_the_last_items() {
    shut_down_often(4, 12, 20, None);
}

#[test]
fn items_of_a_reader_that_leaves_go_to_the_others() {
    shut_down_often(1, 2, 100, Some(3));
    shut_down_often(4, 4, 300, Some(3));
}

/// Two of three readers leave at the same moment while the shutdown is on.
/// What one hands back may be asked for on behalf of the other, which is
/// leaving too; the third still gets it.
fn two_readers_leave_together(lanes: usize) {
    let until = Instant::now() + Duration::from_secs(8);
    let one_run = || {
        let flowline = Flowline::<u32>::builder().lanes(nz(lanes)).build();
        let first = flowline.rx(nz(1), nz(2)).unwrap();
        let second = flowline.rx(nz(1), nz(2)).unwrap();
        let stays = flowline.rx(nz(1), nz(2)).unwrap();
        let tx = flowline.tx().unwrap();
        for i in 0..2 {
            tx.send(i).unwrap();
        }
        std::thread::sleep(Duration::from_millis(3));
        flowline.graceful_shutdown();
        std::thread::sleep(Duration::from_millis(1));
        let together = Barrier::new(2);
        std::thread::scope(|scope| {
            for leaves in [first, second] {
                let together = &together;
                scope.spawn(move || {
                    together.wait();
                    drop(leaves);
                });
            }
        });
        let taken = read(stays, None);
        assert_eq!(
            taken,
            Some(2),
            "the reader that stayed took {taken:?} of 2 items"
        );
    };
    std::thread::scope(|scope| {
        for _ in 0..12 {
            scope.spawn(|| {
                while Instant::now() < until {
                    one_run();
                }
            });
        }
    });
}

#[test]
fn an_item_outlives_two_readers_leaving_together() {
    two_readers_leave_together(1);
    two_readers_leave_together(3);
}
