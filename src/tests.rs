use super::*;
use std::sync::Barrier;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

fn make_flowline<T: Send + 'static>() -> Flowline<T, NoStatus> {
    Flowline::<T, NoStatus>::builder().build()
}

fn water(low: usize, high: usize) -> (NonZeroUsize, NonZeroUsize) {
    (
        NonZeroUsize::new(low).unwrap(),
        NonZeroUsize::new(high).unwrap(),
    )
}

#[test]
fn rx_rejects_invalid_water_marks() {
    let flowline = make_flowline::<i32>();
    assert!(matches!(
        flowline.rx(water(2, 2).0, water(2, 2).1),
        Err(AccessError::InvalidWaterMarks)
    ));
    assert!(matches!(
        flowline.rx(water(3, 2).0, water(3, 2).1),
        Err(AccessError::InvalidWaterMarks)
    ));
}

#[test]
fn refill_signals_only_below_low_water() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(2, 4).0, water(2, 4).1).unwrap();
    let tx = flowline.tx().unwrap();
    for i in 0..4 {
        tx.send(i).unwrap();
    }
    std::thread::sleep(Duration::from_millis(50));
    let batch = rx.get(NonZeroUsize::new(2).unwrap()).unwrap();
    assert_eq!(batch.len(), 2);
    std::thread::sleep(Duration::from_millis(50));
    let one = rx.get_one().unwrap();
    assert_eq!(one, 2);
}

#[test]
fn tx_returns_sender_while_running() {
    let flowline = make_flowline::<i32>();
    assert!(flowline.tx().is_ok());
}

#[test]
fn send_returns_ingress_sealed_after_graceful_shutdown() {
    let flowline = make_flowline::<i32>();
    let _rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    flowline.graceful_shutdown();
    assert!(matches!(tx.send(2), Err(SendError::IngressSealed(2))));
}

#[test]
fn send_after_graceful_shutdown_returns_original_item() {
    let flowline = make_flowline::<i32>();
    let _rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    flowline.graceful_shutdown();
    for v in [7i32, 8, 9] {
        match tx.send(v) {
            Err(SendError::IngressSealed(got)) => assert_eq!(got, v),
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[test]
fn send_batch_delivers_items() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(1, 4).0, water(1, 4).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send_batch(vec![1, 2, 3]).unwrap();
    assert_eq!(rx.get_one().unwrap(), 1);
    assert_eq!(rx.get_one().unwrap(), 2);
    assert_eq!(rx.get_one().unwrap(), 3);
}

#[test]
fn send_batch_after_graceful_shutdown_returns_original_items() {
    let flowline = make_flowline::<i32>();
    let _rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    flowline.graceful_shutdown();
    match tx.send_batch(vec![7, 8, 9]) {
        Err(SendError::IngressSealed(items)) => assert_eq!(items, vec![7, 8, 9]),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn immediate_no_more_work_on_empty_graceful_shutdown() {
    let flowline = make_flowline::<i32>();
    flowline.graceful_shutdown();
    assert!(matches!(
        flowline.rx(water(1, 2).0, water(1, 2).1),
        Err(AccessError::NoMoreWork)
    ));
}

#[test]
fn rx_allowed_during_graceful_shutdown() {
    let flowline = make_flowline::<i32>();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    flowline.graceful_shutdown();
    assert!(flowline.rx(water(1, 2).0, water(1, 2).1).is_ok());
}

#[test]
fn rx_rejected_after_cancel() {
    let flowline = make_flowline::<i32>();
    flowline.cancel();
    std::thread::sleep(Duration::from_millis(50));
    assert!(matches!(
        flowline.rx(water(1, 2).0, water(1, 2).1),
        Err(AccessError::Cancelled)
    ));
}

#[test]
fn get_returns_non_empty_vec_up_to_max() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    for i in 0..5 {
        tx.send(i).unwrap();
    }
    let batch = rx.get(NonZeroUsize::new(3).unwrap()).unwrap();
    assert!(!batch.is_empty());
    assert!(batch.len() <= 3);
}

#[test]
fn get_one_returns_single_item() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(42).unwrap();
    assert_eq!(rx.get_one().unwrap(), 42);
}

#[test]
fn try_get_empty_while_running() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    assert!(matches!(
        rx.try_get(NonZeroUsize::new(3).unwrap()),
        TryGet::Empty
    ));
}

#[test]
fn a_shutdown_with_nothing_left_ends_at_once() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    let _ = rx.get_one().unwrap();
    flowline.graceful_shutdown();
    assert!(matches!(
        rx.try_get(NonZeroUsize::new(3).unwrap()),
        TryGet::NoMoreWork
    ));
}

#[test]
fn try_get_no_more_work_after_final_drain() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    let _ = rx.get_one().unwrap();
    flowline.graceful_shutdown();
    drop(tx);
    loop {
        match rx.try_get_one() {
            TryGetOne::Item(_) => continue,
            TryGetOne::NoMoreWork => break,
            TryGetOne::InShutdown | TryGetOne::Empty => {
                std::thread::sleep(Duration::from_millis(10));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[test]
fn cancel_wakes_blocking_get() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let flowline2 = flowline.clone();
    let handle = std::thread::spawn(move || rx.get_one());
    std::thread::sleep(Duration::from_millis(50));
    flowline2.cancel();
    assert_eq!(handle.join().unwrap(), Err(GetError::Cancelled));
}

#[test]
fn receiver_refills_only_consumed_count() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    tx.send(2).unwrap();
    tx.send(3).unwrap();
    assert_eq!(rx.get_one().unwrap(), 1);
    assert_eq!(rx.get_one().unwrap(), 2);
    tx.send(4).unwrap();
    let one = rx.get_one().unwrap();
    assert_eq!(one, 3);
}

#[test]
fn recovered_work_is_prioritized_before_ingress() {
    let flowline = make_flowline::<i32>();
    let rx1 = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(100).unwrap();
    let _ = rx1.get_one().unwrap();
    tx.send(200).unwrap();
    drop(rx1);
    std::thread::sleep(Duration::from_millis(50));
    let rx2 = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    tx.send(300).unwrap();
    let first = rx2.get_one().unwrap();
    assert_eq!(first, 200);
}

#[test]
fn receiver_drop_recovers_buffered_items_without_loss() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(2, 5).0, water(2, 5).1).unwrap();
    let tx = flowline.tx().unwrap();
    for i in 0..10 {
        tx.send(i).unwrap();
    }
    std::thread::sleep(Duration::from_millis(100));
    drop(rx);
    std::thread::sleep(Duration::from_millis(100));
    let rx2 = flowline.rx(water(5, 10).0, water(5, 10).1).unwrap();
    let mut sum = 0i32;
    for _ in 0..20 {
        match rx2.try_get_one() {
            TryGetOne::Item(v) => sum += v,
            TryGetOne::Empty => std::thread::sleep(Duration::from_millis(10)),
            TryGetOne::NoMoreWork => break,
            _ => {}
        }
    }
    assert_eq!(sum, (0..10).sum::<i32>());
}

#[test]
fn multi_worker_preserves_total_count_and_checksum() {
    let flowline = Flowline::<u64>::builder().build();
    let rx = flowline.rx(water(1, 8).0, water(1, 8).1).unwrap();
    let n_producers = 4usize;
    let per_producer = 500usize;
    let mut handles = Vec::new();
    for p in 0..n_producers {
        let tx = flowline.tx().unwrap();
        handles.push(std::thread::spawn(move || {
            let base = (p * per_producer) as u64;
            for i in 0..per_producer {
                tx.send(base + i as u64).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    flowline.graceful_shutdown();
    let expected_sum = (0..(n_producers * per_producer) as u64).sum::<u64>();
    let mut sum = 0u64;
    loop {
        match rx.try_get(NonZeroUsize::new(32).unwrap()) {
            TryGet::Items(batch) => {
                for v in batch {
                    sum += v;
                }
            }
            TryGet::Empty | TryGet::InShutdown => {
                std::thread::sleep(Duration::from_millis(5));
            }
            TryGet::NoMoreWork => break,
            TryGet::Cancelled => panic!("cancelled"),
        }
    }
    assert_eq!(sum, expected_sum);
}

#[test]
fn tuned_water_concurrent_consumers_during_shutdown_completes() {
    let n_consumers = std::thread::available_parallelism()
        .map(NonZeroUsize::get)
        .unwrap_or(4);
    let flowline = Flowline::<u64>::builder().build();
    let water0 = water(16, 64);
    let water_rest = water(8, 32);
    let get_max = NonZeroUsize::new(3).unwrap();
    let n_producers = 4usize;
    let per_producer = 72_500usize / n_producers;
    let expected_count = n_producers * per_producer;

    let mut receivers = Vec::with_capacity(n_consumers);
    for i in 0..n_consumers {
        let (low, high) = if i == 0 { water0 } else { water_rest };
        receivers.push(flowline.rx(low, high).unwrap());
    }

    let tx = flowline.tx().unwrap();
    let received_count = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&received_count);

    let consumer_handles: Vec<_> = receivers
        .into_iter()
        .enumerate()
        .map(|(i, rx)| {
            let count = Arc::clone(&count);
            std::thread::spawn(move || {
                let mut local = 0usize;
                if i == 0 {
                    loop {
                        match rx.get(get_max) {
                            Ok(batch) => local += batch.len(),
                            Err(_) => break,
                        }
                    }
                } else {
                    loop {
                        match rx.get_one() {
                            Ok(_) => local += 1,
                            Err(_) => break,
                        }
                    }
                }
                count.fetch_add(local, Ordering::Relaxed);
            })
        })
        .collect();

    let producer_handles: Vec<_> = (0..n_producers)
        .map(|p| {
            let tx = tx.clone();
            std::thread::spawn(move || {
                let base = (p * per_producer) as u64;
                for i in 0..per_producer {
                    tx.send(base + i as u64).unwrap();
                }
            })
        })
        .collect();
    for h in producer_handles {
        h.join().unwrap();
    }
    flowline.graceful_shutdown();
    drop(tx);
    for h in consumer_handles {
        h.join().unwrap();
    }
    assert_eq!(received_count.load(Ordering::Relaxed), expected_count);
}

#[test]
fn many_receivers_tuned_water_graceful_shutdown_completes() {
    let n_consumers = std::thread::available_parallelism()
        .map(NonZeroUsize::get)
        .unwrap_or(4);
    let flowline = Flowline::<u64>::builder().build();
    let water0 = water(16, 64);
    let water_rest = water(8, 32);
    let get_max = NonZeroUsize::new(3).unwrap();
    let n_producers = 4usize;
    let per_producer = 72_500usize / n_producers;
    let expected_sum = (0..(n_producers * per_producer) as u64).sum::<u64>();

    let mut receivers = Vec::with_capacity(n_consumers);
    for i in 0..n_consumers {
        let (low, high) = if i == 0 { water0 } else { water_rest };
        receivers.push(flowline.rx(low, high).unwrap());
    }

    let mut producers = Vec::new();
    for p in 0..n_producers {
        let tx = flowline.tx().unwrap();
        producers.push(std::thread::spawn(move || {
            let base = (p * per_producer) as u64;
            for i in 0..per_producer {
                tx.send(base + i as u64).unwrap();
            }
        }));
    }
    for h in producers {
        h.join().unwrap();
    }
    flowline.graceful_shutdown();
    drop(flowline.tx().unwrap());

    let mut consumers = Vec::new();
    for (i, rx) in receivers.into_iter().enumerate() {
        consumers.push(std::thread::spawn(move || {
            let mut sum = 0u64;
            if i == 0 {
                loop {
                    match rx.get(get_max) {
                        Ok(batch) => {
                            for v in batch {
                                sum += v;
                            }
                        }
                        Err(_) => break,
                    }
                }
            } else {
                loop {
                    match rx.get_one() {
                        Ok(v) => sum += v,
                        Err(_) => break,
                    }
                }
            }
            sum
        }));
    }
    let mut total = 0u64;
    for h in consumers {
        total += h.join().unwrap();
    }
    assert_eq!(total, expected_sum);
}

#[test]
fn lifecycle_events_emitted_once() {
    let (flowline, status_rx) = Flowline::<i32>::builder().build_with_status();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    let _ = rx.get_one().unwrap();
    flowline.graceful_shutdown();
    drop(tx);
    loop {
        match rx.try_get_one() {
            TryGetOne::Item(_) => continue,
            TryGetOne::NoMoreWork => break,
            _ => std::thread::sleep(Duration::from_millis(10)),
        }
    }
    drop(rx);
    drop(flowline);
    let mut graceful = 0;
    let mut no_more = 0;
    let mut cancelled = 0;
    while let Ok(ev) = status_rx.try_recv() {
        match ev {
            StatusEvent::GracefulShutdownStarted => graceful += 1,
            StatusEvent::NoMoreWork => no_more += 1,
            StatusEvent::Cancelled => cancelled += 1,
            _ => {}
        }
    }
    assert_eq!(graceful, 1);
    assert_eq!(no_more, 1);
    assert_eq!(cancelled, 0);
}

#[test]
fn no_more_work_waits_for_in_flight_items() {
    let flowline = make_flowline::<i32>();
    let rx = flowline.rx(water(1, 3).0, water(1, 3).1).unwrap();
    let tx = flowline.tx().unwrap();
    for i in 0..6 {
        tx.send(i).unwrap();
    }
    let barrier = Arc::new(Barrier::new(2));
    let b = Arc::clone(&barrier);
    let rx_thread = std::thread::spawn(move || {
        b.wait();
        let batch = rx.get(NonZeroUsize::new(3).unwrap()).unwrap();
        (batch, rx)
    });
    barrier.wait();
    flowline.graceful_shutdown();
    drop(tx);
    let (batch, rx) = rx_thread.join().unwrap();
    assert_eq!(batch.len(), 3);
    assert!(flowline.rx(water(1, 2).0, water(1, 2).1).is_ok());
    loop {
        match rx.try_get_one() {
            TryGetOne::Item(_) => {}
            TryGetOne::Empty | TryGetOne::InShutdown => {
                std::thread::sleep(Duration::from_millis(10));
            }
            TryGetOne::NoMoreWork | TryGetOne::Cancelled => break,
        }
    }
    drop(rx);
    std::thread::sleep(Duration::from_millis(100));
    assert!(matches!(
        flowline.rx(water(1, 2).0, water(1, 2).1),
        Err(AccessError::NoMoreWork)
    ));
}

#[test]
fn status_emits_lag_once_then_recovered_once() {
    let (flowline, status_rx) = Flowline::<i32>::builder().build_with_status();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    let _ = rx.get(NonZeroUsize::new(3).unwrap()).unwrap();
    let mut lag_count = 0;
    let mut recovered_count = 0;
    while let Ok(ev) = status_rx.try_recv() {
        match ev {
            StatusEvent::Lagging { .. } => lag_count += 1,
            StatusEvent::Recovered { .. } => recovered_count += 1,
            _ => {}
        }
    }
    assert_eq!(lag_count, 1);
    tx.send(2).unwrap();
    tx.send(3).unwrap();
    tx.send(4).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    let _ = rx.get_one().unwrap();
    while let Ok(ev) = status_rx.try_recv() {
        match ev {
            StatusEvent::Lagging { .. } => {}
            StatusEvent::Recovered { .. } => recovered_count += 1,
            _ => {}
        }
    }
    assert_eq!(recovered_count, 1);
    drop(tx);
    drop(flowline);
}

#[test]
fn status_emits_lifecycle_events() {
    let (flowline, status_rx) = Flowline::<i32>::builder().build_with_status();
    let rx = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let tx = flowline.tx().unwrap();
    tx.send(1).unwrap();
    let _ = rx.get_one().unwrap();
    flowline.graceful_shutdown();
    drop(tx);
    loop {
        match rx.try_get_one() {
            TryGetOne::Item(_) => continue,
            TryGetOne::NoMoreWork => break,
            _ => std::thread::sleep(Duration::from_millis(10)),
        }
    }
    drop(rx);
    drop(flowline);
    let mut events = Vec::new();
    while let Ok(ev) = status_rx.try_recv() {
        events.push(ev);
    }
    assert!(
        events
            .iter()
            .any(|e| matches!(e, StatusEvent::ReceiverRegistered { .. }))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, StatusEvent::GracefulShutdownStarted))
    );
    assert!(events.iter().any(|e| matches!(e, StatusEvent::NoMoreWork)));
}

#[test]
fn flowline_clone_gets_new_monotonic_id() {
    let flowline = make_flowline::<i32>();
    let id1 = flowline.id();
    let flowline2 = flowline.clone();
    let id2 = flowline2.id();
    assert_ne!(id1, id2);
    assert!(id2.0 > id1.0);
}

#[test]
fn receiver_registrations_get_monotonic_ids() {
    let flowline = make_flowline::<i32>();
    let rx1 = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    let rx2 = flowline.rx(water(1, 2).0, water(1, 2).1).unwrap();
    assert!(rx2.id().0 > rx1.id().0);
}

// Sleeping readers are woken by a shutdown with nothing to hand out.
#[test]
fn graceful_shutdown_completes_with_idle_receivers() {
    for receivers in 1..=4 {
        for _ in 0..10 {
            let flowline = Flowline::<u32>::builder().build();
            let low = NonZeroUsize::new(1).unwrap();
            let high = NonZeroUsize::new(2).unwrap();
            let rxs: Vec<_> = (0..receivers)
                .map(|_| flowline.rx(low, high).unwrap())
                .collect();
            for rx in &rxs {
                assert!(matches!(rx.try_get_one(), TryGetOne::Empty));
            }
            std::thread::sleep(Duration::from_millis(5));
            flowline.graceful_shutdown();
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            loop {
                match rxs[0].try_get_one() {
                    TryGetOne::NoMoreWork => break,
                    TryGetOne::Empty | TryGetOne::InShutdown => {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "no NoMoreWork with {receivers} receivers"
                        );
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    _ => panic!("unexpected result after graceful shutdown"),
                }
            }
        }
    }
}

#[test]
fn nobody_stays_registered_as_asleep() {
    let flowline = make_flowline::<u32>();
    let tx = flowline.tx().unwrap();
    let readers: Vec<_> = (0..4)
        .map(|k| {
            let rx = flowline.rx(water(1, 4).0, water(1, 4).1).unwrap();
            std::thread::spawn(move || {
                let wait = Duration::from_micros(50 * (k + 1));
                loop {
                    match rx.get_one_timeout(wait) {
                        Err(GetTimeoutError::NoMoreWork) => return rx,
                        Err(GetTimeoutError::Cancelled) => panic!("not cancelled"),
                        _ => {}
                    }
                }
            })
        })
        .collect();
    for i in 0..5_000 {
        tx.send(i).unwrap();
        if i % 5 == 0 {
            std::thread::sleep(Duration::from_micros(60));
        }
    }
    flowline.graceful_shutdown();
    let _readers: Vec<_> = readers.into_iter().map(|r| r.join().unwrap()).collect();
    let (registered, wakes, idle) = flowline.source.core.parked();
    assert_eq!((registered, wakes, idle), (0, 0, 0));
}
