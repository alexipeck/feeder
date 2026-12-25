# Changelog

## 0.2.0

The first release on crates.io. The crate was called Feeder before, and was used from Git.

For those who used Feeder 0.1:

- The crate is `flowline`, and `Feeder` in the names of its types is `Flowline`.
- Readers fetch items for themselves. There are no scheduler threads any more, so `scheduler_threads` is gone from the builder.
- `stats_snapshot` and `reset_stats` are gone. `Flowline::len` says about how many items wait.
- `get_into`, `get_one_timeout` and `iter` on a reader are new, and so is `FlowlineBuilder::lanes`.
- `send_batch` returns `SendError<Vec<T>>`, like `send`; `SendBatchError` is gone.
