//! What a flowline promises, seen from outside.

use flowline::{
    AccessError, Flowline, FlowlineRx, GetError, GetTimeoutError, SendError, TryGet, TryGetOne,
};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const LONG: Duration = Duration::from_secs(20);

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

/// Runs `f` on its own thread and fails if it does not return: a lost wake
/// shows as a hang.
#[track_caller]
fn in_time<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    let (tx, rx) = mpsc::channel();
    let thread = thread::spawn(move || tx.send(f()));
    match rx.recv_timeout(LONG) {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("still waiting after {LONG:?}"),
        Err(_) => std::panic::resume_unwind(thread.join().unwrap_err()),
    }
}

fn drain<S: flowline::StatusSink>(rx: &FlowlineRx<u64, S>) -> Vec<u64> {
    std::iter::from_fn(|| rx.get_one().ok()).collect()
}

#[test]
fn one_sender_and_one_reader_keep_the_order() {
    let flowline = Flowline::<u64>::builder().build();
    let (tx, rx) = (flowline.tx().unwrap(), flowline.rx(nz(4), nz(16)).unwrap());
    let reader = thread::spawn(move || drain(&rx));
    for i in 0..200_000 {
        tx.send(i).unwrap();
    }
    flowline.graceful_shutdown();
    assert!(reader.join().unwrap().into_iter().eq(0..200_000));
}

#[test]
fn with_one_lane_the_order_of_all_senders_is_kept() {
    let flowline = Flowline::<u64>::builder().lanes(nz(1)).build();
    let senders: Vec<_> = (0..3).map(|_| flowline.tx().unwrap()).collect();
    for i in 0..300 {
        senders[i as usize % 3].send(i).unwrap();
    }
    flowline.graceful_shutdown();
    let rx = flowline.rx(nz(4), nz(16)).unwrap();
    assert!(drain(&rx).into_iter().eq(0..300));
}

#[test]
fn an_idle_reader_takes_what_a_busy_one_holds() {
    let flowline = Flowline::<u64>::builder().build();
    let tx = flowline.tx().unwrap();
    let busy = flowline.rx(nz(1), nz(64)).unwrap();
    tx.send_batch((0..64).collect()).unwrap();
    // The only reader, so it fetches all of them.
    assert_eq!(busy.get_one(), Ok(0));
    let idle = flowline.rx(nz(1), nz(64)).unwrap();
    let got = in_time(move || (0..63).map(|_| idle.get_one().unwrap()).collect::<Vec<_>>());
    assert_eq!(got.iter().sum::<u64>(), (1..64).sum());
}

#[test]
fn a_sleeping_reader_is_woken_for_what_a_busy_one_fetches() {
    let flowline = Flowline::<u64>::builder().build();
    let tx = flowline.tx().unwrap();
    let (busy, idle) = (
        flowline.rx(nz(1), nz(64)).unwrap(),
        flowline.rx(nz(1), nz(64)).unwrap(),
    );
    let sleeper = thread::spawn(move || in_time(move || idle.get_one()));
    thread::sleep(Duration::from_millis(50));
    tx.send_batch((0..10).collect()).unwrap();
    // It takes one and is busy from then on.
    let _ = busy.try_get_one();
    assert!(sleeper.join().unwrap().is_ok());
}

/// The last handle that could send is gone, so nothing more can come; but what
/// was sent is not lost, as it was when this meant `cancel`.
#[test]
fn dropping_the_last_handle_hands_out_the_rest() {
    let flowline = Flowline::<u64>::builder().build();
    let (tx, rx) = (flowline.tx().unwrap(), flowline.rx(nz(1), nz(2)).unwrap());
    for i in 0..100 {
        tx.send(i).unwrap();
    }
    drop(flowline);
    tx.send(100).unwrap();
    drop(tx);
    let (got, end) = in_time(move || (drain(&rx), rx.get_one()));
    assert!(got.into_iter().eq(0..=100));
    assert_eq!(end, Err(GetError::NoMoreWork));
}

#[test]
fn a_shutdown_goes_on_after_the_last_handle_is_dropped() {
    let flowline = Flowline::<u64>::builder().build();
    let (tx, rx) = (flowline.tx().unwrap(), flowline.rx(nz(1), nz(2)).unwrap());
    tx.send_batch((0..100).collect()).unwrap();
    flowline.graceful_shutdown();
    drop((flowline, tx));
    assert_eq!(in_time(move || drain(&rx)).len(), 100);
}

/// Making a reader falls on the moment the flowline ends. It is refused, or it
/// is told of the end; it never waits for ever.
#[test]
fn a_reader_made_while_the_flowline_ends_is_told() {
    for cancel in [false, true] {
        for _ in 0..3_000 {
            let flowline = Flowline::<u64>::builder().lanes(nz(1)).build();
            let together = Arc::new(Barrier::new(2));
            let maker = {
                let (flowline, together) = (flowline.clone(), Arc::clone(&together));
                thread::spawn(move || {
                    together.wait();
                    match flowline.rx(nz(1), nz(2)) {
                        Ok(rx) => in_time(move || rx.get_one()).is_err(),
                        Err(error) => error != AccessError::InvalidWaterMarks,
                    }
                })
            };
            together.wait();
            if cancel {
                flowline.cancel();
            } else {
                flowline.graceful_shutdown();
            }
            assert!(maker.join().unwrap());
        }
    }
}

/// Threads that share a reader: one that waits does not hold up one that only
/// looks.
#[test]
fn a_look_does_not_wait_for_a_thread_that_waits_on_the_same_reader() {
    let flowline = Flowline::<u64>::builder().build();
    let rx = Arc::new(flowline.rx(nz(1), nz(2)).unwrap());
    let waiting = {
        let rx = Arc::clone(&rx);
        thread::spawn(move || rx.get_one())
    };
    thread::sleep(Duration::from_millis(50));
    let looker = Arc::clone(&rx);
    assert_eq!(in_time(move || looker.try_get_one()), TryGetOne::Empty);
    let looker = Arc::clone(&rx);
    let timed = in_time(move || looker.get_one_timeout(Duration::from_millis(20)));
    assert_eq!(timed, Err(GetTimeoutError::Timeout));
    flowline.tx().unwrap().send(7).unwrap();
    assert_eq!(waiting.join().unwrap(), Ok(7));
}

#[test]
fn a_reader_that_is_cancelled_lets_go_of_a_thread_that_waits_on_it() {
    let flowline = Flowline::<u64>::builder().build();
    let rx = Arc::new(flowline.rx(nz(1), nz(2)).unwrap());
    let waiting = {
        let rx = Arc::clone(&rx);
        thread::spawn(move || in_time(move || rx.get_one()))
    };
    thread::sleep(Duration::from_millis(50));
    rx.cancel();
    assert_eq!(waiting.join().unwrap(), Err(GetError::NoMoreWork));
    // Only that reader has left.
    flowline.tx().unwrap().send(1).unwrap();
    assert_eq!(flowline.rx(nz(1), nz(2)).unwrap().get_one(), Ok(1));
}

#[test]
fn any_max_is_allowed_and_the_high_mark_bounds_it() {
    let flowline = Flowline::<u64>::builder().build();
    let (tx, rx) = (flowline.tx().unwrap(), flowline.rx(nz(1), nz(8)).unwrap());
    tx.send_batch((0..20).collect()).unwrap();
    assert_eq!(rx.get(NonZeroUsize::MAX).unwrap().len(), 8);
    assert!(matches!(rx.try_get(NonZeroUsize::MAX), TryGet::Items(items) if items.len() == 8));
    let mut kept = vec![99];
    assert_eq!(rx.get_into(&mut kept, NonZeroUsize::MAX), Ok(4));
    assert_eq!(kept, [99, 16, 17, 18, 19]);
}

#[test]
fn a_timed_wait_ends_with_an_item_with_the_time_or_with_the_flowline() {
    let flowline = Flowline::<u64>::builder().build();
    let (tx, rx) = (flowline.tx().unwrap(), flowline.rx(nz(1), nz(2)).unwrap());
    let started = Instant::now();
    let nothing = rx.get_one_timeout(Duration::from_millis(30));
    assert_eq!(nothing, Err(GetTimeoutError::Timeout));
    assert!(started.elapsed() >= Duration::from_millis(30));
    let waiting = thread::spawn(move || (rx.get_one_timeout(Duration::MAX), rx));
    thread::sleep(Duration::from_millis(20));
    tx.send(5).unwrap();
    let (got, rx) = waiting.join().unwrap();
    assert_eq!(got, Ok(5));
    let waiting = thread::spawn(move || rx.get_one_timeout(LONG));
    thread::sleep(Duration::from_millis(20));
    flowline.graceful_shutdown();
    assert_eq!(waiting.join().unwrap(), Err(GetTimeoutError::NoMoreWork));
}

#[test]
fn refused_items_come_back_whole() {
    let flowline = Flowline::<u64>::builder().build();
    let tx = flowline.tx().unwrap();
    let _rx = flowline.rx(nz(1), nz(2)).unwrap();
    tx.send(0).unwrap();
    flowline.graceful_shutdown();
    assert_eq!(tx.send(3), Err(SendError::IngressSealed(3)));
    assert_eq!(tx.send_batch(vec![1, 2]).unwrap_err().into_inner(), [1, 2]);
    flowline.cancel();
    assert_eq!(tx.send(3), Err(SendError::Cancelled(3)));
}

/// Every item is dropped once, whether it was handed out, held by a reader or
/// still queued when the flowline was cancelled.
#[test]
fn a_cancel_drops_every_item_once() {
    static ALIVE: AtomicU64 = AtomicU64::new(0);
    struct Counted;
    impl Counted {
        fn new() -> Self {
            ALIVE.fetch_add(1, Ordering::Relaxed);
            Self
        }
    }
    impl Drop for Counted {
        fn drop(&mut self) {
            ALIVE.fetch_sub(1, Ordering::Relaxed);
        }
    }
    let flowline = Flowline::<Counted>::builder().build();
    let (tx, rx) = (flowline.tx().unwrap(), flowline.rx(nz(2), nz(8)).unwrap());
    for _ in 0..100 {
        tx.send(Counted::new()).unwrap();
    }
    drop(rx.get_one());
    flowline.cancel();
    assert_eq!(ALIVE.load(Ordering::Relaxed), 7, "what the reader holds");
    drop(rx);
    assert_eq!(ALIVE.load(Ordering::Relaxed), 0);
}

/// Senders that pause, so that the readers fall asleep all the time and every
/// item is a chance to lose a wake.
#[test]
fn no_wake_is_lost() {
    let until = Instant::now() + Duration::from_secs(5);
    let cases: Vec<_> = [(1, 1), (1, 4), (3, 2), (4, 4)]
        .into_iter()
        .map(|(senders, readers)| {
            thread::spawn(move || {
                while Instant::now() < until {
                    in_time(move || trickle(senders, readers));
                }
            })
        })
        .collect();
    for case in cases {
        case.join().unwrap();
    }
}

fn trickle(senders: u64, readers: usize) {
    const EACH: u64 = 300;
    let flowline = Flowline::<u64>::builder().build();
    let answered = Arc::new(AtomicU64::new(0));
    let reading: Vec<_> = (0..readers)
        .map(|_| {
            let (rx, answered) = (flowline.rx(nz(2), nz(8)).unwrap(), Arc::clone(&answered));
            thread::spawn(move || {
                while rx.get_one().is_ok() {
                    answered.fetch_add(1, Ordering::Release);
                }
            })
        })
        .collect();
    let sending: Vec<_> = (0..senders)
        .map(|_| {
            let tx = flowline.tx().unwrap();
            thread::spawn(move || {
                for i in 0..EACH {
                    tx.send(i).unwrap();
                    match i % 3 {
                        0 => thread::sleep(Duration::from_micros(20)),
                        1 => thread::yield_now(),
                        _ => {}
                    }
                }
            })
        })
        .collect();
    for sender in sending {
        sender.join().unwrap();
    }
    // Before any shutdown, which wakes everybody and would hide a lost wake.
    while answered.load(Ordering::Acquire) < senders * EACH {
        thread::yield_now();
    }
    flowline.graceful_shutdown();
    for reader in reading {
        reader.join().unwrap();
    }
    assert_eq!(answered.load(Ordering::Acquire), senders * EACH);
}

/// Readers come and go all the time, some with items in hand.
#[test]
fn nothing_is_lost_while_readers_come_and_go() {
    let flowline = Flowline::<u64>::builder().build();
    let sum = Arc::new(AtomicU64::new(0));
    const ITEMS: u64 = 400_000;
    let senders: Vec<_> = (0..4)
        .map(|k| {
            let tx = flowline.tx().unwrap();
            thread::spawn(move || (0..ITEMS / 4).for_each(|i| tx.send(i * 4 + k).unwrap()))
        })
        .collect();
    let readers: Vec<_> = (0..6)
        .map(|k| {
            let (flowline, sum) = (flowline.clone(), Arc::clone(&sum));
            thread::spawn(move || {
                while let Ok(rx) = flowline.rx(nz(4), nz(32)) {
                    for _ in 0..50 + k {
                        match rx.get_one() {
                            Ok(item) => sum.fetch_add(item, Ordering::Relaxed),
                            Err(_) => return,
                        };
                    }
                }
            })
        })
        .collect();
    for sender in senders {
        sender.join().unwrap();
    }
    flowline.graceful_shutdown();
    in_time(move || {
        readers
            .into_iter()
            .for_each(|reader| reader.join().unwrap())
    });
    assert_eq!(sum.load(Ordering::Relaxed), (0..ITEMS).sum());
}
