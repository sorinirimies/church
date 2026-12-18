//! Public deadline operations under sustained insertion, cancellation and rescheduling.
use church_schedule::Deadlines;

#[test]
fn many_generations_keep_only_live_timers_in_deadline_and_insertion_order() {
    let mut deadlines = Deadlines::new();
    #[cfg_attr(kani, allow(unused_variables))] // kani ignores assert messages
    for generation in 0..30_u64 {
        let mut expected = Vec::new();
        for n in 0..1_000_u64 {
            let id = deadlines.insert(500 + n % 17, n);
            if n % 4 == 0 {
                assert_eq!(deadlines.cancel(id), Some(n));
                assert_eq!(deadlines.cancel(id), None);
            } else {
                let mut due = 500 + n % 17;
                if n % 3 == 0 {
                    due = 100 + n % 13;
                    assert!(deadlines.reschedule(id, due));
                    if n % 5 == 0 {
                        assert_eq!(deadlines.cancel(id), Some(n));
                        continue;
                    }
                    if n % 7 == 0 {
                        due = 200 + n % 11;
                        assert!(deadlines.reschedule(id, due));
                    }
                }
                expected.push((due, n));
            }
        }
        expected.sort_unstable();
        assert_eq!(deadlines.len(), expected.len(), "generation {generation}");
        for (due, value) in expected {
            assert_eq!(deadlines.next(), Some(due));
            assert_eq!(deadlines.pop_due(due), Some(value));
        }
        assert!(deadlines.is_empty());
        assert_eq!(deadlines.pop_due(u64::MAX), None);
    }
}
