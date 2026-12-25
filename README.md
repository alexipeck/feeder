# Flowline

An unbounded queue that shares work out among threads: many senders, many readers, each item to one reader.

It does the job of an unbounded MPMC channel, built for the case where a pool of workers takes many items. Senders write to separate lanes and readers fetch several items at a time, so the threads rarely get in each other's way. It has no `unsafe` code and runs no threads of its own.

```toml
[dependencies]
flowline = "0.2"
```

## Example

```rust
use flowline::Flowline;
use std::num::NonZeroUsize;
use std::thread;

let nz = |n| NonZeroUsize::new(n).unwrap();
let flowline = Flowline::<u64>::builder().build();

let workers: Vec<_> = (0..4)
    .map(|_| {
        // Fetch more when fewer than 16 items are at hand, and hold at most 64.
        let rx = flowline.rx(nz(16), nz(64)).unwrap();
        thread::spawn(move || {
            let mut sum = 0;
            while let Ok(item) = rx.get_one() {
                sum += item;
            }
            sum
        })
    })
    .collect();

let tx = flowline.tx().unwrap(); // clone it for each sending thread
for item in 0..1_000 {
    tx.send(item).unwrap();
}
flowline.graceful_shutdown(); // everything sent is still handed out

let total: u64 = workers.into_iter().map(|worker| worker.join().unwrap()).sum();
assert_eq!(total, 499_500);
```

## When to use it

**A good fit:** several threads produce, several threads consume, and there are many small items.

**Use a channel instead** when you need:

- **A bound.** A Flowline sender never waits, so senders that stay faster than the readers fill the memory.
- **Request and reply.** Passing one item back and forth through an idle queue took about twice as long as with `crossbeam-channel`.
- **`select`, or `async`.** Flowline has neither.

## Speed

Nanoseconds per item with no work per item, on a Mac with Apple silicon under light load. `batched` sends and takes 32 items at a time.

| Senders × readers | flowline | batched | crossbeam | kanal |
|---|---|---|---|---|
| 1 × 1 | 9.4 | 5.6 | 10.5 | 16.0 |
| 4 × 4 | 3.9 | 3.7 | 12.2 | 24.0 |
| 5 × 5 | 3.9 | 3.4 | 12.3 | 27.0 |

It does not win everywhere: one sender with four readers was slower on Linux, and so were five of each on a Mac with twice as many busy threads as cores. From about 2 µs of work per item the queues come close together. [All figures](https://github.com/alexipeck/flowline/blob/master/docs/design.md#figures) are in the design notes; measure your own machine with

```bash
cargo run --release --example compare
```

## How it behaves

- **Order.** One sender and one reader get first in, first out. Items of different senders have no order between them, unless you ask for a single lane with `FlowlineBuilder::lanes`, which is slower.
- **Busy readers hold nothing up.** A reader that finds the lanes empty takes half of what another reader has fetched.
- **Readers can come and go.** What a reader had fetched when it is dropped goes to the others, ahead of newer items. Items sent while there is no reader wait for the next one.
- **Two ways to end.** `graceful_shutdown` refuses new items, hands out the rest and then tells every reader `NoMoreWork`. `cancel` stops at once. Dropping the last `Flowline` and `FlowlineTx` is a graceful shutdown.

## Tips

- **Give each thread its own `FlowlineTx` and `FlowlineRx`.** Threads that share one wait for each other.
- **Marks of 16 and 64 are a good start.** `rx(low, high)` says when a reader fetches more and how much it may hold. Very low marks send every reader back to the shared lanes all the time: 1 and 2 took three times as long as 16 and 64.
- **Send items of several kilobytes in a `Box`.** An item is moved three times on its way.
- **Use `send_batch` and `get_into`** where you have several items at once.

## Correctness

The sleeping, stealing and shutdown code is checked with [loom](https://docs.rs/loom), which tries the possible interleavings of small cases. [How it works](https://github.com/alexipeck/flowline/blob/master/docs/design.md) explains the design and its reasons.

## Licence

Flowline is available under either the [Apache License 2.0](https://github.com/alexipeck/flowline/blob/master/LICENSE-APACHE) or the [MIT licence](https://github.com/alexipeck/flowline/blob/master/LICENSE-MIT), at your choice.

Unless you state otherwise, any contribution you intentionally submit for inclusion in Flowline, as defined in the Apache-2.0 licence, is licensed under both as above, without additional terms or conditions.
