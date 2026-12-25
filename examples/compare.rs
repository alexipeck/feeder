//! Flowline beside `crossbeam-channel` and `kanal`, all unbounded, in the same
//! process: nanoseconds per item from the first send to the last item read.
//!
//! ```bash
//! cargo run --release --example compare          # about a minute
//! cargo run --release --example compare -- 300   # seconds to spend
//! ```
//!
//! The queues take turns within each round and the order moves on from round
//! to round, so what else the machine does hits all of them alike. Compare the
//! columns of a row, and not the figures of two runs. Every run checks that
//! each item came out once.

use flowline::Flowline;
use std::cell::RefCell;
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq)]
enum Queue {
    Flowline,
    /// `send_batch` and `get_into`, 32 items at a time.
    FlowlineBatched,
    Crossbeam,
    Kanal,
}

const QUEUES: [(Queue, &str); 4] = [
    (Queue::Flowline, "flowline"),
    (Queue::FlowlineBatched, "batched"),
    (Queue::Crossbeam, "crossbeam"),
    (Queue::Kanal, "kanal"),
];

const BATCH: usize = 32;

#[derive(Clone, Copy)]
struct Case {
    senders: usize,
    readers: usize,
    /// What a reader does with each item, in nanoseconds of computing.
    work: u64,
    items: u64,
}

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

fn work(nanos: u64) {
    if nanos > 0 {
        let until = Instant::now() + Duration::from_nanos(nanos);
        while Instant::now() < until {
            std::hint::spin_loop();
        }
    }
}

/// Runs a case. `send` sends the numbers of a range; `read` hands what it gets
/// to the closure, and returns false at the end; `close` is called once
/// everything has been sent.
fn run<S: Send, R: Send>(
    case: Case,
    senders: Vec<S>,
    readers: Vec<R>,
    send: impl Fn(&S, std::ops::Range<u64>) + Sync,
    read: impl Fn(&R, &mut dyn FnMut(u64)) -> bool + Sync,
    close: impl FnOnce(),
) -> f64 {
    let each = case.items / case.senders as u64;
    let start = Barrier::new(case.senders + case.readers + 1);
    let (start, send, read) = (&start, &send, &read);
    thread::scope(|scope| {
        let sending: Vec<_> = (0..)
            .zip(senders)
            .map(|(k, sender)| {
                scope.spawn(move || {
                    start.wait();
                    send(&sender, k * each..(k + 1) * each);
                })
            })
            .collect();
        let reading: Vec<_> = readers
            .into_iter()
            .map(|reader| {
                scope.spawn(move || {
                    let mut sum = 0u64;
                    start.wait();
                    while read(&reader, &mut |item| {
                        sum += black_box(item);
                        work(case.work);
                    }) {}
                    sum
                })
            })
            .collect();
        start.wait();
        let started = Instant::now();
        for sender in sending {
            sender.join().unwrap();
        }
        close();
        let sum: u64 = reading
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .sum();
        let elapsed = started.elapsed();
        let count = each * case.senders as u64;
        assert_eq!(
            sum,
            count * (count - 1) / 2,
            "an item was lost or came twice"
        );
        elapsed.as_nanos() as f64 / count as f64
    })
}

fn measure(queue: Queue, case: Case) -> f64 {
    match queue {
        Queue::Flowline => {
            let flowline = Flowline::<u64>::builder().build();
            run(
                case,
                (0..case.senders).map(|_| flowline.tx().unwrap()).collect(),
                (0..case.readers)
                    .map(|_| flowline.rx(nz(16), nz(64)).unwrap())
                    .collect(),
                |tx, range| range.for_each(|item| tx.send(item).unwrap()),
                |rx, take| rx.get_one().map(take).is_ok(),
                || flowline.graceful_shutdown(),
            )
        }
        Queue::FlowlineBatched => {
            let flowline = Flowline::<u64>::builder().build();
            run(
                case,
                (0..case.senders).map(|_| flowline.tx().unwrap()).collect(),
                (0..case.readers)
                    .map(|_| (flowline.rx(nz(16), nz(64)).unwrap(), RefCell::new(Vec::new())))
                    .collect(),
                |tx, range| {
                    for from in range.clone().step_by(BATCH) {
                        let batch = (from..(from + BATCH as u64).min(range.end)).collect();
                        tx.send_batch(batch).unwrap();
                    }
                },
                |(rx, items), take| {
                    let mut items = items.borrow_mut();
                    let more = rx.get_into(&mut items, nz(BATCH)).is_ok();
                    items.drain(..).for_each(take);
                    more
                },
                || flowline.graceful_shutdown(),
            )
        }
        Queue::Crossbeam => {
            let (tx, rx) = crossbeam_channel::unbounded();
            run(
                case,
                vec![tx; case.senders],
                vec![rx; case.readers],
                |tx, range| range.for_each(|item| tx.send(item).unwrap()),
                |rx, take| rx.recv().map(take).is_ok(),
                || {},
            )
        }
        Queue::Kanal => {
            let (tx, rx) = kanal::unbounded();
            let senders = (0..case.senders).map(|_| tx.clone()).collect();
            drop(tx);
            run(
                case,
                senders,
                (0..case.readers).map(|_| rx.clone()).collect(),
                |tx, range| range.for_each(|item| tx.send(item).unwrap()),
                |rx, take| rx.recv().map(take).is_ok(),
                || {},
            )
        }
    }
}

/// One item to another thread and back, again and again: half of a round trip.
fn one_way(queue: Queue) -> f64 {
    const TRIPS: u64 = 5_000;
    fn time(send: impl Fn(u64), recv: impl Fn() -> u64, echo: impl FnOnce() + Send) -> f64 {
        thread::scope(|scope| {
            scope.spawn(echo);
            let started = Instant::now();
            for trip in 0..TRIPS {
                send(trip);
                assert_eq!(recv(), trip);
            }
            started.elapsed().as_nanos() as f64 / TRIPS as f64 / 2.0
        })
    }
    match queue {
        Queue::Flowline | Queue::FlowlineBatched => {
            let (there, back) = (
                Flowline::<u64>::builder().build(),
                Flowline::<u64>::builder().build(),
            );
            let (tx, echo_rx) = (there.tx().unwrap(), there.rx(nz(1), nz(2)).unwrap());
            let (echo_tx, rx) = (back.tx().unwrap(), back.rx(nz(1), nz(2)).unwrap());
            let echo =
                || (0..TRIPS).for_each(|_| echo_tx.send(echo_rx.get_one().unwrap()).unwrap());
            time(
                |item| tx.send(item).unwrap(),
                || rx.get_one().unwrap(),
                echo,
            )
        }
        Queue::Crossbeam => {
            let (tx, echo_rx) = crossbeam_channel::unbounded();
            let (echo_tx, rx) = crossbeam_channel::unbounded();
            let echo = || (0..TRIPS).for_each(|_| echo_tx.send(echo_rx.recv().unwrap()).unwrap());
            time(|item| tx.send(item).unwrap(), || rx.recv().unwrap(), echo)
        }
        Queue::Kanal => {
            let (tx, echo_rx) = kanal::unbounded();
            let (echo_tx, rx) = kanal::unbounded();
            let echo = || (0..TRIPS).for_each(|_| echo_tx.send(echo_rx.recv().unwrap()).unwrap());
            time(|item| tx.send(item).unwrap(), || rx.recv().unwrap(), echo)
        }
    }
}

/// Runs `measure` for every queue in turn until the time is up; the medians.
fn medians(time: Duration, mut measure: impl FnMut(Queue) -> f64) -> Vec<f64> {
    let mut runs = vec![Vec::new(); QUEUES.len()];
    let started = Instant::now();
    let mut round = 0;
    while round < 3 || started.elapsed() < time {
        for k in 0..QUEUES.len() {
            let k = (k + round) % QUEUES.len();
            runs[k].push(measure(QUEUES[k].0));
        }
        round += 1;
    }
    runs.into_iter()
        .map(|mut runs| {
            runs.sort_by(f64::total_cmp);
            runs[runs.len() / 2]
        })
        .collect()
}

fn print_row(name: &str, figures: &[f64]) {
    print!("{name:<18}");
    figures.iter().for_each(|figure| print!("{figure:>11.1}"));
    println!();
}

fn main() {
    let seconds = std::env::args()
        .nth(1)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(60.0);
    let half = thread::available_parallelism().map_or(2, |cores| (cores.get() / 2).max(2));
    let topologies = [(1, 1), (4, 1), (1, 4), (4, 4), (half, half)];
    let share = Duration::from_secs_f64(seconds / (3 * topologies.len() + 1) as f64);

    print!("{:<18}", "senders x readers");
    QUEUES.iter().for_each(|(_, name)| print!("{name:>11}"));
    println!("   (ns per item)");
    for nanos in [0, 300, 2_000] {
        println!("an item takes a reader {nanos} ns");
        for (senders, readers) in topologies {
            let items = if nanos == 0 {
                400_000
            } else {
                20_000 * readers.min(4) as u64
            };
            let case = Case {
                senders,
                readers,
                work: nanos,
                items,
            };
            let figures = medians(share, |queue| measure(queue, case));
            print_row(&format!("  {senders} x {readers}"), &figures);
        }
    }
    println!("one item at a time, there and back");
    print_row("  one way", &medians(share, one_way));
}
