# Flowline

Hands items from many senders to many readers, each item to one reader: an unbounded MPMC queue for sharing work out among threads.

```rust
use flowline::Flowline;
use std::num::NonZeroUsize;

let nz = |n| NonZeroUsize::new(n).unwrap();
let flowline = Flowline::<u64>::builder().build();

let workers: Vec<_> = (0..4)
    .map(|_| {
        // Fetch more when fewer than 16 items are at hand, and hold at most 64.
        let rx = flowline.rx(nz(16), nz(64)).unwrap();
        std::thread::spawn(move || {
            let mut sum = 0;
            while let Ok(item) = rx.get_one() {
                sum += item;
            }
            sum
        })
    })
    .collect();

let tx = flowline.tx().unwrap();
for item in 0..1_000 {
    tx.send(item).unwrap();
}
flowline.graceful_shutdown();

let total: u64 = workers.into_iter().map(|worker| worker.join().unwrap()).sum();
assert_eq!(total, 499_500);
```

## How it differs from a channel

- **Readers fetch in batches** into a buffer of their own, so most reads touch nothing another thread writes. Each takes its share of what is waiting, not all of it.
- **Senders have lanes.** Two senders do not get in each other's way.
- **Nothing sticks to a slow reader.** A reader that finds nothing else takes over half of what another one holds.
- **Nothing is lost when a reader leaves.** What it had fetched goes to the others, ahead of newer items.
- **It ends in one of two ways.** `graceful_shutdown` hands out everything that was sent and then tells the readers `NoMoreWork`. `cancel` stops at once. Dropping the last `Flowline` and `FlowlineTx` is a graceful shutdown.
- **It runs no threads of its own**, and has no `unsafe` code.

## What to know before you use it

- **No bound.** A sender never waits, so senders that are faster than the readers for long fill the memory.
- **No readers.** Sends still succeed, and the items wait for the next reader. A graceful shutdown ends once somebody has read them.
- **The marks.** They cost nothing to set higher, and a `high` of a few items makes every reader come back to the shared queues all the time: with 1 and 2, four senders and four readers took three times as long as with 16 and 64. Items a reader holds are not stuck, so 16 and 64 are a good start.
- **Large items.** An item is moved three times on its way. Send items of several kilobytes in a `Box`: with 4 KiB items Flowline took about twice as long as `crossbeam-channel`.
- **Order.** Each sender's items are fetched in the order they were sent, and one sender with one reader gets plain first in, first out. Between senders there is no order, not even if one sent before the other; `FlowlineBuilder::lanes(1)` brings that back for a slower queue. With several readers, items are of course finished in any order.
- **One item at a time through an idle queue** (a ping-pong) takes longer than in the fastest channels: see below.
- **`T: Send + 'static`.**

## Speed

`cargo run --release --example compare` measures it beside `crossbeam-channel` and `kanal` on your machine. How it works, and figures, are in [docs/design.md](docs/design.md).

## Licence

Flowline is available under either the [Apache License 2.0](LICENSE-APACHE) or the [MIT licence](LICENSE-MIT), at your choice.

Unless you state otherwise, any contribution you intentionally submit for inclusion in Flowline, as defined in the Apache-2.0 licence, is licensed under both as above, without additional terms or conditions.
