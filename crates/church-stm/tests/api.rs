//! Clones share state, `Debug` and `Default` work, and the smaller operations of the containers and helpers.
#![cfg(feature = "std")]

use church_stm::{
    Counter, Gauge, RateWindow, Semaphore, StateMachine, TArray, TBQueue, TMVar, TMap, TQueue,
    TSet, TVar, atomically_blocking,
};

#[test]
fn a_clone_of_a_container_is_the_same_container() {
    let q = TQueue::<u32>::default();
    let q2 = q.clone();
    atomically_blocking(|tx| q.push(tx, 1));
    assert_eq!(atomically_blocking(|tx| q2.pop(tx)), 1);
    let b = TBQueue::<u32>::new(0); // a capacity of 0 is made 1
    assert_eq!(b.capacity(), 1);
    let b2 = b.clone();
    atomically_blocking(|tx| b.push(tx, 5));
    assert_eq!(
        (
            atomically_blocking(|tx| b2.len(tx)),
            atomically_blocking(|tx| b2.is_empty(tx))
        ),
        (1, false)
    );
    assert_eq!(atomically_blocking(|tx| b2.try_pop(tx)), Some(5));
    assert_eq!(atomically_blocking(|tx| b2.try_pop(tx)), None);
    let m = TMVar::new(3u8);
    let m2 = m.clone();
    assert_eq!(atomically_blocking(|tx| m2.take(tx)), 3);
    assert!(atomically_blocking(|tx| m.is_empty(tx)));
    let a = TArray::new(2, &0u8);
    let a2 = a.clone();
    atomically_blocking(|tx| Ok(a.set(tx, 0, 9)));
    assert_eq!(atomically_blocking(|tx| a2.get(tx, 0)), Some(9));
    let map: TMap<u8, u8> = TMap::default();
    let map2 = map.clone();
    atomically_blocking(|tx| map.insert(tx, 1, 2));
    assert_eq!(atomically_blocking(|tx| map2.get(tx, &1)), Some(2));
    let set: TSet<u8> = TSet::default();
    let set2 = set.clone();
    atomically_blocking(|tx| set.insert(tx, 7));
    assert!(atomically_blocking(|tx| set2.contains(tx, &7)));
}

#[test]
fn debug_shows_the_type_without_reading_it_and_a_tvar_shows_its_value() {
    assert!(format!("{:?}", TQueue::<u8>::new()).contains("TQueue"));
    assert!(format!("{:?}", TBQueue::<u8>::new(2)).contains("TBQueue"));
    assert!(format!("{:?}", TMVar::<u8>::empty()).contains("TMVar"));
    assert!(format!("{:?}", TArray::new(1, &0u8)).contains("TArray"));
    assert!(format!("{:?}", TSet::<u8>::new()).contains("TSet"));
    assert!(
        format!("{:?}", TMap::<u8, u8>::with_buckets(0)).contains("buckets: 1"),
        "at least one bucket"
    );
    assert!(format!("{:?}", Counter::new(4)).contains('4'));
    assert!(format!("{:?}", Gauge::new(1.5)).contains("1.5"));
    assert!(format!("{:?}", StateMachine::new("idle")).contains("idle"));
    assert!(format!("{:?}", Semaphore::new(2)).contains('2'));
    assert!(format!("{:?}", RateWindow::new(10)).contains("RateWindow"));
    let v = TVar::new(7u8);
    assert!(format!("{v:?}").contains("TVar") && format!("{v:?}").contains('7'));
    let seen = atomically_blocking(|tx| Ok(format!("{tx:?}")));
    assert!(seen.contains("Tx"), "{seen}");
}

#[test]
fn the_remaining_container_operations_do_what_they_say() {
    let m = TMVar::new(1u8);
    assert_eq!(atomically_blocking(|tx| m.read(tx)), 1);
    assert_eq!(atomically_blocking(|tx| m.try_take(tx)), Some(1));
    assert_eq!(atomically_blocking(|tx| m.try_take(tx)), None);
    let q = TQueue::new();
    atomically_blocking(|tx| q.push(tx, "a"));
    assert!(!atomically_blocking(|tx| q.is_empty(tx)));
    let arr = TArray::<u8>::from_fn(0, |_| 0);
    assert!(arr.is_empty());
    assert_eq!(atomically_blocking(|tx| arr.modify(tx, 3, |v| v)), None);
    let map: TMap<&str, i32> = TMap::new();
    assert_eq!(atomically_blocking(|tx| map.entries(tx)), vec![]);
    let set: TSet<u8> = TSet::new();
    assert!(atomically_blocking(|tx| set.is_empty(tx)));
    assert_eq!(atomically_blocking(|tx| set.len(tx)), 0);
}

#[test]
fn helpers_expose_their_values_and_a_counter_goes_both_ways() {
    let c = Counter::new(5);
    assert_eq!(atomically_blocking(|tx| c.get(tx)), 5);
    assert_eq!(atomically_blocking(|tx| c.add(tx, -7)), -2);
    let g = Gauge::new(0.0);
    atomically_blocking(|tx| g.set(tx, -4.0));
    assert_eq!(
        (atomically_blocking(|tx| g.min(tx)), g.value()),
        (-4.0, -4.0)
    );
    let s = Semaphore::new(1);
    assert_eq!(atomically_blocking(|tx| s.available(tx)), 1);
    let m = StateMachine::new(1u8);
    assert_eq!(atomically_blocking(|tx| m.current(tx)), 1);
    assert!(
        !atomically_blocking(|tx| m.transition_if(tx, &9, 2)),
        "wrong state: nothing changes"
    );
    assert_eq!(m.state(), 1);
}

#[test]
fn swap_returns_the_old_value_and_a_write_to_another_type_of_variable_does_not_clash() {
    let a = TVar::new(1u8);
    let b = TVar::new(String::from("x"));
    let old = atomically_blocking(|tx| {
        tx.write(&b, "y".to_string());
        tx.swap(&a, 2)
    });
    assert_eq!(
        (old, a.read_atomic(), b.read_atomic()),
        (1, 2, "y".to_string())
    );
}
