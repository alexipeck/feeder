# How Flowline works

```text
sender ─► lane ─┐               ┌─► buffer ─► reader
sender ─► lane ─┼─ (in batches) ┼─► buffer ─► reader
sender ─► lane ─┘               └─► buffer ─► reader
                      ▲                │
                      └── returned ◄───┘ (a reader left)
```

## Why there are no scheduler threads

Up to 0.1, when this crate was called Feeder, readers asked scheduler threads for items, and those moved every item from one channel to another. Each item crossed two channels and woke up to two threads on its way, and about a dozen counters shared by all threads kept track of who had asked for how much. One item took several hundred nanoseconds, and an item sent into an idle flowline 23 µs.

Now the readers fetch for themselves. An item is written into a lane, moved once with many others into a reader's buffer, and handed out.

## Lanes

A new sender goes to the lane with the fewest senders. A lane is two queues with a lock each. Senders write to the back one. Readers take from the front one, and the one that finds it empty swaps the two. So a sender meets a reader about once for each batch, and not for every item.

## Buffers

A reader that holds fewer than `low` items fetches from the lanes, beginning behind the one it fetched from last. From each it takes what waits there divided by the number of readers, rounded up, until it holds `low`, or as many as it was asked for. It never holds more than `high` this way. Taking everything would leave the others to come to it for their part.

A reader that finds the lanes empty takes half of what another one holds. This is why an item cannot be stuck behind a reader that is busy for long.

What a reader that leaves had fetched goes to `returned`, a lane that is looked at before the others.

## Sleeping

A reader with nothing to do looks again for a short while, and then sleeps. What must never happen is that it sleeps while an item waits. It counts itself as idle first, and then looks once more, under the lock of every place an item can be. Whoever puts an item somewhere looks at the idle count while holding the lock of that place. One of the two comes second on that lock and sees what the other did.

So every item that waits beside a sleeper has brought a wake of its own, and no wake may go to waste. A reader that is woken and then leaves empty-handed, because it was cancelled or its time was up, wakes another. One that takes over several items wakes as many others as there are items left, since those that looked while the items were in neither buffer have not seen them. A sender therefore writes nothing shared while nobody sleeps.

## The end

After `graceful_shutdown` the lanes refuse items, so the number sent is final. Each reader counts what it handed out. These counts only grow, so a sum of them may lag behind but is never too high: when it equals the number sent, every item has been handed out, wherever items were being moved meanwhile. Only then are readers told `NoMoreWork`. Until then an idle reader waits, because one that leaves may still give items back.

## Memory

A queue or buffer that has grown past a quarter of a megabyte is given back as soon as it is empty. Smaller ones are kept and used again.

## Checks

`cargo test` runs the ordinary tests. The sleeping, the stealing and the endings are also tested with [loom](https://docs.rs/loom), which goes through the possible interleavings of a small case:

```bash
RUSTFLAGS="--cfg loom" cargo test --release --lib --target-dir target/loom
```

## Figures

Nanoseconds per item, from `cargo run --release --example compare -- 60`. `batched` is Flowline with `send_batch` and `get_into`, 32 items at a time. Compare the columns of a row; two runs differ by more.

A laptop with an Intel processor and Linux, in ordinary use, with about twice as many busy threads as cores:

| Senders × readers | Work per item | flowline | batched | crossbeam | kanal |
|---|---|---|---|---|---|
| 1 × 1 | none | 38.8 | 10.8 | 47.1 | 30.9 |
| 4 × 1 | none | 36.4 | 10.3 | 39.0 | 32.4 |
| 1 × 4 | none | 82.0 | 10.9 | 49.9 | 57.3 |
| 4 × 4 | none | 15.5 | 6.2 | 39.4 | 43.8 |
| 10 × 10 | none | 13.4 | 4.6 | 40.7 | 67.5 |
| 1 × 4 | 300 ns | 95.6 | 92.3 | 152.9 | 183.5 |
| 10 × 10 | 300 ns | 55.8 | 49.8 | 162.4 | 292.9 |
| 10 × 10 | 2,000 ns | 259.7 | 260.8 | 315.7 | 411.9 |
| One item there and back, one way | none | 343.3 | 344.2 | 189.9 | 313.4 |

A Mac with Apple silicon, without work per item, once at lighter load and once with about twice as many busy threads as cores:

| Senders × readers | | flowline | batched | crossbeam | kanal |
|---|---|---|---|---|---|
| 1 × 1 | lighter load | 9.4 | 5.6 | 10.5 | 16.0 |
| 4 × 4 | lighter load | 3.9 | 3.7 | 12.2 | 24.0 |
| 5 × 5 | lighter load | 3.9 | 3.4 | 12.3 | 27.0 |
| 1 × 1 | heavy load | 19.9 | 9.4 | 14.3 | 13.8 |
| 4 × 4 | heavy load | 15.6 | 8.8 | 17.5 | 23.4 |
| 5 × 5 | heavy load | 27.2 | 12.1 | 18.1 | 24.5 |

What they say:

- With several senders and readers, Flowline is the fastest of the three where the cores are free. With one of either it is about level with crossbeam, and one sender with four readers can be slower. With work of 2 µs or more per item, the queues are close together.
- On a machine with more busy threads than cores it can be slower than crossbeam: it uses locks, and a thread may lose its core while it holds one. Batches help.
- Handing single items back and forth takes about twice as long as with crossbeam. Flowline is made for many items, not for replies.
