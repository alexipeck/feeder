//! Small feeders, run by loom through the orders their threads can take.
//!
//! A lost wake or a missed end shows as a deadlock, which loom reports. The
//! moments that matter are too short for the stress tests in `tests/` to hit.
//!
//! ```bash
//! RUSTFLAGS="--cfg loom" cargo test --release --lib
//! ```

use crate::{Feeder, FeederRx, FeederTx, GetError};
use loom::sync::Arc;
use loom::thread;
use std::num::NonZeroUsize;

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    // Every order with up to this many threads interrupted: more finds next
    // to nothing and takes hours.
    builder.preemption_bound = Some(3);
    builder.max_branches = 10_000;
    builder.check(f);
}

fn feeder(lanes: usize) -> Feeder<u32> {
    Feeder::builder().lanes(nz(lanes)).build()
}

fn rx(feeder: &Feeder<u32>) -> FeederRx<u32> {
    feeder.rx(nz(1), nz(2)).unwrap()
}

fn tx(feeder: &Feeder<u32>) -> FeederTx<u32> {
    feeder.tx().unwrap()
}

fn drain(rx: &FeederRx<u32>) -> u32 {
    let mut count = 0;
    while rx.get_one().is_ok() {
        count += 1;
    }
    count
}

#[test]
fn a_send_wakes_a_reader_that_falls_asleep() {
    model(|| {
        let feeder = feeder(1);
        let (tx, rx) = (tx(&feeder), rx(&feeder));
        let reader = thread::spawn(move || rx.get_one());
        tx.send(1).unwrap();
        // The feeder is still open: only the send can have woken it.
        assert_eq!(reader.join().unwrap(), Ok(1));
        drop((feeder, tx));
    });
}

#[test]
fn a_send_on_a_lane_nobody_used_wakes_a_reader() {
    model(|| {
        let feeder = feeder(2);
        let first = tx(&feeder);
        let rx = rx(&feeder);
        let reader = thread::spawn(move || rx.get_one());
        let second = tx(&feeder);
        second.send(1).unwrap();
        assert_eq!(reader.join().unwrap(), Ok(1));
        drop((feeder, first, second));
    });
}

#[test]
fn two_sends_reach_two_readers() {
    model(|| {
        let feeder = feeder(1);
        let (tx, one, two) = (tx(&feeder), rx(&feeder), rx(&feeder));
        let reader = thread::spawn(move || (one.get_one(), one));
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        // Kept until both are done: what a reader fetched is then not given
        // back, and the other has to come for it.
        let here = two.get_one().unwrap();
        let (there, one) = reader.join().unwrap();
        assert_eq!(here + there.unwrap(), 3);
        drop((one, two, feeder, tx));
    });
}

#[test]
fn a_shutdown_ends_a_reader_that_takes_the_last_item() {
    model(|| {
        let feeder = feeder(1);
        let (tx, rx) = (tx(&feeder), rx(&feeder));
        tx.send(1).unwrap();
        let reader = thread::spawn(move || (drain(&rx), rx.get_one()));
        feeder.graceful_shutdown();
        let (count, end) = reader.join().unwrap();
        assert_eq!((count, end), (1, Err(GetError::NoMoreWork)));
        drop(tx);
    });
}

#[test]
fn a_shutdown_ends_the_reader_that_got_nothing() {
    model(|| {
        let feeder = feeder(1);
        let (tx, one, two) = (tx(&feeder), rx(&feeder), rx(&feeder));
        tx.send(1).unwrap();
        feeder.graceful_shutdown();
        let reader = thread::spawn(move || drain(&one));
        let here = drain(&two);
        assert_eq!(here + reader.join().unwrap(), 1);
        drop(tx);
    });
}

#[test]
fn what_a_leaving_reader_held_wakes_another() {
    model(|| {
        let feeder = feeder(1);
        let (tx, leaves, stays) = (tx(&feeder), rx(&feeder), rx(&feeder));
        tx.send_batch(vec![1, 2, 3, 4]).unwrap();
        assert_eq!(leaves.get_one(), Ok(1));
        let leaving = thread::spawn(move || drop(leaves));
        let got: Vec<_> = (0..3).map(|_| stays.get_one().unwrap()).collect();
        assert_eq!(got.iter().sum::<u32>(), 9);
        leaving.join().unwrap();
        drop((feeder, tx));
    });
}

#[test]
fn a_send_is_handed_out_or_refused_when_it_meets_a_shutdown() {
    model(|| {
        let feeder = feeder(1);
        let (tx, rx) = (tx(&feeder), rx(&feeder));
        let sender = thread::spawn(move || u32::from(tx.send(1).is_ok()));
        feeder.graceful_shutdown();
        let got = drain(&rx);
        assert_eq!(got, sender.join().unwrap());
    });
}

#[test]
fn a_cancel_ends_a_waiting_reader() {
    model(|| {
        let feeder = feeder(1);
        let rx = rx(&feeder);
        let reader = thread::spawn(move || rx.get_one());
        feeder.cancel();
        assert_eq!(reader.join().unwrap(), Err(GetError::Cancelled));
    });
}

#[test]
fn a_reader_that_was_cancelled_passes_its_wake_on() {
    model(|| {
        let feeder = feeder(1);
        let (tx, shared, other) = (tx(&feeder), Arc::new(rx(&feeder)), rx(&feeder));
        let waiting = Arc::clone(&shared);
        let cancelled = thread::spawn(move || drop(waiting.get_one()));
        let reader = thread::spawn(move || (other.get_one(), other));
        shared.cancel();
        tx.send(1).unwrap();
        // Only one of the two is still there to take it.
        assert_eq!(reader.join().unwrap().0, Ok(1));
        cancelled.join().unwrap();
        drop((feeder, tx, shared));
    });
}
