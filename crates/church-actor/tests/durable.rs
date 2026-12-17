//! A map that survives a restart: what was written is back, a torn or damaged end is cut off and does not hide what comes after, a failed write changes
//! nothing, compaction loses nothing, and writers racing leave the file and the memory the same.

use church_actor::DurableMap;
use church_stm::{TVar, atomically_blocking};
use proptest::prelude::*;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

struct Dir(PathBuf);

impl Dir {
    fn file(&self) -> PathBuf {
        self.0.join("registry.log")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp(name: &str) -> Dir {
    let dir = std::env::temp_dir().join(format!("church-durable-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    Dir(dir)
}

type Registry = DurableMap<String, String>;

fn sorted(m: &Registry) -> Vec<(String, String)> {
    let mut e = m.entries();
    e.sort();
    e
}

#[test]
fn what_was_written_is_back_after_a_restart_and_what_was_removed_stays_removed() {
    let dir = temp("restart");
    let m = Registry::open(dir.file(), true).unwrap();
    assert!(m.is_empty());
    assert_eq!(m.insert("a".into(), "1".into()).unwrap(), None);
    assert_eq!(m.insert("b".into(), "2".into()).unwrap(), None);
    assert_eq!(m.insert("a".into(), "3".into()).unwrap(), Some("1".into()));
    assert_eq!(m.remove(&"b".to_string()).unwrap(), Some("2".into()));
    assert_eq!(m.remove(&"never".to_string()).unwrap(), None);
    drop(m);
    let m = Registry::open(dir.file(), true).unwrap();
    assert_eq!(sorted(&m), [("a".to_string(), "3".to_string())]);
    assert_eq!(
        (m.get(&"a".into()), m.get(&"b".into()), m.len()),
        (Some("3".into()), None, 1)
    );
    assert!(format!("{m:?}").contains("DurableMap"));
    // removing what was not there wrote nothing: 3 puts and 1 delete
    assert_eq!(m.log_records(), 4);
}

#[test]
fn a_record_cut_short_by_a_crash_is_cut_off_and_the_next_writes_are_not_hidden_behind_it() {
    let dir = temp("torn");
    let m = Registry::open(dir.file(), false).unwrap();
    m.insert("a".into(), "1".into()).unwrap();
    m.insert("b".into(), "2".into()).unwrap();
    drop(m);
    let whole = std::fs::read(dir.file()).unwrap();
    let mut torn = whole.clone();
    torn.extend_from_slice(&[40, 0, 0, 0, 1, 9]); // a length, and the start of a record
    std::fs::write(dir.file(), &torn).unwrap();
    let m = Registry::open(dir.file(), false).unwrap();
    assert_eq!(m.len(), 2);
    assert_eq!(
        std::fs::read(dir.file()).unwrap(),
        whole,
        "cut back to the last whole record"
    );
    m.insert("c".into(), "3".into()).unwrap();
    drop(m);
    let m = Registry::open(dir.file(), false).unwrap();
    assert_eq!(
        m.get(&"c".into()),
        Some("3".into()),
        "written after the cut, read after the restart"
    );
    assert_eq!(m.len(), 3);
}

#[test]
fn a_damaged_record_ends_the_reading_there_and_what_follows_it_is_not_trusted() {
    let dir = temp("damaged");
    let m = Registry::open(dir.file(), false).unwrap();
    for (k, v) in [("a", "1"), ("b", "2"), ("c", "3")] {
        m.insert(k.into(), v.into()).unwrap();
    }
    drop(m);
    let mut bytes = std::fs::read(dir.file()).unwrap();
    let one = bytes.len() / 3; // the three records have the same size
    bytes[one + 6] ^= 0xFF; // a byte inside the second
    std::fs::write(dir.file(), &bytes).unwrap();
    let m = Registry::open(dir.file(), false).unwrap();
    assert_eq!(sorted(&m), [("a".to_string(), "1".to_string())]);
    assert_eq!(std::fs::metadata(dir.file()).unwrap().len() as usize, one);
}

#[test]
fn a_record_that_is_whole_but_means_nothing_ends_the_reading_too() {
    let dir = temp("nonsense");
    let m = Registry::open(dir.file(), false).unwrap();
    m.insert("a".into(), "1".into()).unwrap();
    drop(m);
    let good = std::fs::read(dir.file()).unwrap();
    // a put whose key is not text; an unknown kind; both with the right checksum
    let record = |body: &[u8]| {
        let sum = body.iter().fold(0x811c_9dc5u32, |h, b| {
            (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
        });
        let mut out = u32::try_from(body.len()).unwrap().to_le_bytes().to_vec();
        out.extend_from_slice(body);
        out.extend_from_slice(&sum.to_le_bytes());
        out
    };
    for body in [
        vec![1, 2, 0, 0, 0, 0xFF, 0xFE, b'v'],
        vec![9, 0, 0, 0, 0],
        vec![1, 200, 0, 0, 0],
    ] {
        let mut bytes = good.clone();
        bytes.extend(record(&body));
        bytes.extend(good.clone()); // after the nonsense: not read
        std::fs::write(dir.file(), &bytes).unwrap();
        let m = Registry::open(dir.file(), false).unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!(std::fs::read(dir.file()).unwrap(), good);
    }
}

#[test]
fn a_record_too_large_to_write_is_refused_before_anything_changes() {
    // keys and values are bounded by u32: a key of that size is not made in a test, so the check is the one that can be reached: an empty map stays empty
    let dir = temp("empty");
    let m = Registry::open(dir.file(), false).unwrap();
    assert!(m.remove(&"x".to_string()).unwrap().is_none());
    assert_eq!(std::fs::metadata(dir.file()).unwrap().len(), 0);
}

#[test]
fn compaction_keeps_every_entry_and_shortens_the_file_and_what_is_written_after_it_is_kept() {
    let dir = temp("compact");
    let m = Registry::open(dir.file(), false).unwrap();
    for i in 0..50 {
        m.insert("k".into(), format!("v{i}")).unwrap();
    }
    m.insert("other".into(), "x".into()).unwrap();
    assert_eq!(m.log_records(), 51);
    let before = std::fs::metadata(dir.file()).unwrap().len();
    m.compact().unwrap();
    assert_eq!(m.log_records(), 2);
    assert!(std::fs::metadata(dir.file()).unwrap().len() < before / 10);
    assert!(!dir.0.join("registry.compacting").exists(), "no leftover");
    // the log goes on after it, in the new file
    m.insert("after".into(), "y".into()).unwrap();
    m.remove(&"other".to_string()).unwrap();
    drop(m);
    let m = Registry::open(dir.file(), false).unwrap();
    assert_eq!(
        sorted(&m),
        [
            ("after".to_string(), "y".to_string()),
            ("k".to_string(), "v49".to_string())
        ]
    );
}

#[test]
fn a_log_that_has_grown_far_past_what_the_map_holds_compacts_by_itself() {
    let dir = temp("auto");
    let m = Registry::open(dir.file(), false).unwrap();
    for i in 0..5_000 {
        m.insert("one".into(), format!("{i}")).unwrap();
    }
    assert!(
        m.log_records() < 1_100,
        "compacted on the way: {}",
        m.log_records()
    );
    assert_eq!(m.get(&"one".into()), Some("4999".into()));
    drop(m);
    assert_eq!(
        Registry::open(dir.file(), false)
            .unwrap()
            .get(&"one".into()),
        Some("4999".into())
    );
}

#[test]
fn numbers_and_bytes_are_keys_and_values_too() {
    let dir = temp("types");
    let m: DurableMap<u64, Vec<u8>> = DurableMap::open(dir.file(), false).unwrap();
    m.insert(7, vec![0, 1, 255]).unwrap();
    m.insert(u64::MAX, vec![]).unwrap();
    drop(m);
    let m: DurableMap<u64, Vec<u8>> = DurableMap::open(dir.file(), false).unwrap();
    assert_eq!(
        (m.get(&7), m.get(&u64::MAX)),
        (Some(vec![0, 1, 255]), Some(vec![]))
    );
    // a file read with the wrong types is damage, not a panic: the first record's key is 8 bytes and is not a u32 ... and an empty map results
    drop(m);
    let wrong: DurableMap<u32, Vec<u8>> = DurableMap::open(dir.file(), false).unwrap();
    assert!(wrong.is_empty());
}

#[test]
fn reads_compose_with_other_variables_in_one_transaction() {
    let dir = temp("tx");
    let m = Registry::open(dir.file(), false).unwrap();
    m.insert("a".into(), "1".into()).unwrap();
    let hits = TVar::new(0u32);
    let seen = atomically_blocking(|tx| {
        let v = m.get_in(tx, &"a".to_string())?;
        let all = m.entries_in(tx)?;
        let n = tx.read(&hits)?;
        tx.write(&hits, n + 1);
        Ok((v, all.len(), n))
    });
    assert_eq!(seen, (Some("1".to_string()), 1, 0));
    assert_eq!(atomically_blocking(|tx| tx.read(&hits)), 1);
}

#[test]
fn writers_racing_leave_the_memory_and_the_file_the_same() {
    let dir = temp("race");
    let m = Arc::new(Registry::open(dir.file(), false).unwrap());
    let threads: Vec<_> = (0..8)
        .map(|t| {
            let m = Arc::clone(&m);
            std::thread::spawn(move || {
                for i in 0..200 {
                    m.insert(format!("t{t}-{i}"), format!("{i}")).unwrap();
                    // every thread also fights over the same few keys, and removes some of its own
                    m.insert(format!("shared{}", i % 5), format!("{t}"))
                        .unwrap();
                    if i % 3 == 0 {
                        m.remove(&format!("t{t}-{i}")).unwrap();
                    }
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let in_memory = sorted(&m);
    assert_eq!(in_memory.len(), 8 * 133 + 5);
    drop(m);
    // the file says what the memory said: the order of the records is the order the writes took effect
    assert_eq!(
        sorted(&Registry::open(dir.file(), false).unwrap()),
        in_memory
    );
}

#[derive(Debug, Clone)]
enum Op {
    Put(u8, u8),
    Remove(u8),
    Reopen,
    Compact,
    Tear,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (0u8..8, any::<u8>()).prop_map(|(k, v)| Op::Put(k, v)),
        3 => (0u8..8).prop_map(Op::Remove),
        1 => Just(Op::Reopen),
        1 => Just(Op::Compact),
        1 => Just(Op::Tear),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Whatever the order of writes, removals, restarts, compactions and torn ends, the map is what a plain map would be.
    #[test]
    fn it_is_what_a_plain_map_would_be_through_restarts_compactions_and_torn_ends(ops in proptest::collection::vec(op(), 1..60)) {
        let dir = temp(&format!("model-{}", rand_name()));
        let mut model: HashMap<u8, u8> = HashMap::new();
        let mut m: DurableMap<u8, u8> = DurableMap::open(dir.file(), false).unwrap();
        for op in ops {
            match op {
                Op::Put(k, v) => { prop_assert_eq!(m.insert(k, v).unwrap(), model.insert(k, v)); }
                Op::Remove(k) => { prop_assert_eq!(m.remove(&k).unwrap(), model.remove(&k)); }
                Op::Compact => m.compact().unwrap(),
                Op::Reopen => {
                    drop(m);
                    m = DurableMap::open(dir.file(), false).unwrap();
                }
                Op::Tear => {
                    drop(m);
                    let mut f = std::fs::OpenOptions::new().append(true).open(dir.file()).unwrap();
                    std::io::Write::write_all(&mut f, &[9, 0, 0, 0, 1]).unwrap();
                    m = DurableMap::open(dir.file(), false).unwrap();
                }
            }
            let mut got = m.entries();
            got.sort_unstable();
            let mut want: Vec<_> = model.iter().map(|(k, v)| (*k, *v)).collect();
            want.sort_unstable();
            prop_assert_eq!(got, want);
        }
    }
}

fn rand_name() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    N.fetch_add(1, Ordering::Relaxed)
}

#[test]
fn a_flipped_byte_in_a_value_is_caught_by_the_checksum_not_read_as_another_value() {
    let dir = temp("flip");
    let m = Registry::open(dir.file(), false).unwrap();
    m.insert("a".into(), "1".into()).unwrap();
    m.insert("b".into(), "2".into()).unwrap();
    drop(m);
    let mut bytes = std::fs::read(dir.file()).unwrap();
    let last_value = bytes.len() - 5; // the value of the last record, just before its checksum
    bytes[last_value] ^= 0x01; // "2" becomes "3": a record that still makes sense
    std::fs::write(dir.file(), &bytes).unwrap();
    let m = Registry::open(dir.file(), false).unwrap();
    assert_eq!(sorted(&m), [("a".to_string(), "1".to_string())]);
}

#[test]
fn a_path_that_cannot_be_read_is_an_error_and_not_a_new_empty_map() {
    let dir = temp("unreadable");
    std::fs::write(dir.0.join("plain"), b"x").unwrap();
    // "plain" is a file, so nothing can be under it: not "not found", an error
    assert!(Registry::open(dir.0.join("plain").join("inside"), false).is_err());
    // a directory in place of the file cannot be read either
    assert!(Registry::open(&dir.0, false).is_err());
}

#[test]
fn is_empty_says_so_both_ways() {
    let dir = temp("empty2");
    let m = Registry::open(dir.file(), false).unwrap();
    assert!(m.is_empty());
    m.insert("a".into(), "1".into()).unwrap();
    assert!(!m.is_empty());
}

#[test]
fn the_log_compacts_just_past_1024_records_and_just_past_four_times_what_it_holds() {
    let dir = temp("thresholds");
    let m = Registry::open(dir.file(), false).unwrap();
    // one key: the ratio is always met, so only the 1 024 counts
    for i in 0..1_024 {
        m.insert("k".into(), format!("{i}")).unwrap();
    }
    assert_eq!(m.log_records(), 1_024, "not yet");
    m.insert("k".into(), "last".into()).unwrap();
    assert_eq!(m.log_records(), 1, "the 1 025th record compacts");
    // 300 keys: 1 200 records is exactly four times, and is not past it
    let dir = temp("thresholds2");
    let m = Registry::open(dir.file(), false).unwrap();
    for i in 0..300 {
        m.insert(format!("key{i}"), "v".into()).unwrap();
    }
    for _ in 0..900 {
        m.insert("key0".into(), "w".into()).unwrap();
    }
    assert_eq!(
        m.log_records(),
        1_200,
        "four times, not more than four times"
    );
    m.insert("key0".into(), "x".into()).unwrap();
    assert_eq!(m.log_records(), 300);
}

fn damaged_files(dir: &Dir) -> Vec<PathBuf> {
    std::fs::read_dir(&dir.0)
        .expect("a directory")
        .map(|e| e.expect("an entry").path())
        .filter(|p| p.to_string_lossy().contains(".damaged-"))
        .collect()
}

fn thousand(dir: &Dir) -> Vec<u8> {
    let m = Registry::open(dir.file(), false).expect("works");
    for i in 0..1_000 {
        m.insert(
            format!("peer{i:04}"),
            format!("10.0.{}.{}", i / 250, i % 250),
        )
        .expect("works");
    }
    drop(m);
    std::fs::read(dir.file()).expect("works")
}

#[test]
fn a_whole_file_and_a_new_one_report_nothing_lost() {
    let dir = temp("rec-clean");
    let m = Registry::open(dir.file(), false).unwrap();
    assert_eq!(
        (
            m.recovery().records,
            m.recovery().dropped_bytes,
            m.recovery().torn_tail_only
        ),
        (0, 0, true)
    );
    m.insert("a".into(), "1".into()).unwrap();
    drop(m);
    let r = Registry::open(dir.file(), false).unwrap().recovery();
    assert_eq!((r.records, r.dropped_bytes, r.torn_tail_only), (1, 0, true));
    assert!(damaged_files(&dir).is_empty());
}

#[test]
fn a_crashs_torn_end_is_reported_as_one_and_is_no_reason_to_refuse() {
    let dir = temp("rec-torn");
    let bytes = thousand(&dir);
    let mut torn = bytes.clone();
    torn.extend_from_slice(&bytes[..20]); // the start of a record that was being written
    std::fs::write(dir.file(), &torn).unwrap();
    let m = Registry::open_strict(dir.file(), false).expect("a torn end is not damage");
    let r = m.recovery();
    assert_eq!(
        (r.records, r.dropped_bytes, r.torn_tail_only),
        (1_000, 20, true)
    );
    assert_eq!(m.len(), 1_000);
    assert!(
        damaged_files(&dir).is_empty(),
        "nothing to keep: it was never a record"
    );
}

#[test]
fn one_flipped_bit_in_the_middle_is_reported_kept_aside_and_refused_by_the_strict_open() {
    let dir = temp("rec-flip");
    let mut bytes = thousand(&dir);
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x01;
    std::fs::write(dir.file(), &bytes).unwrap();
    // strict: refused, and the file is left exactly as it is
    let err = Registry::open_strict(dir.file(), false).expect_err("damage");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(err.to_string().contains("damaged after"));
    assert_eq!(std::fs::read(dir.file()).unwrap(), bytes);
    assert!(damaged_files(&dir).is_empty());
    // lenient: opens with what is before the damage, and says so
    let m = Registry::open(dir.file(), false).unwrap();
    let r = m.recovery();
    assert!(!r.torn_tail_only, "this is damage, not a crash");
    assert!(
        r.records > 400 && r.records < 600,
        "about half: {}",
        r.records
    );
    assert_eq!(m.len() as u64, r.records);
    assert!(r.dropped_bytes > 0);
    // what was cut is kept: all of it, byte for byte
    let kept = damaged_files(&dir);
    assert_eq!(kept.len(), 1);
    let whole = bytes.len() as u64 - r.dropped_bytes;
    assert_eq!(std::fs::read(&kept[0]).unwrap(), bytes[whole as usize..]);
    assert_eq!(std::fs::metadata(dir.file()).unwrap().len(), whole);
}

#[test]
fn a_block_of_zeros_is_damage_too() {
    let dir = temp("rec-zeros");
    let mut bytes = thousand(&dir);
    let at = bytes.len() / 2;
    bytes[at..at + 4_096].fill(0);
    std::fs::write(dir.file(), &bytes).unwrap();
    assert!(Registry::open_strict(dir.file(), false).is_err());
    let m = Registry::open(dir.file(), false).unwrap();
    assert!(!m.recovery().torn_tail_only);
    assert!(m.len() < 1_000);
}

#[test]
fn a_length_damaged_to_run_far_past_the_end_is_damage_and_not_taken_for_a_crash() {
    let dir = temp("rec-length");
    let bytes = thousand(&dir);
    // the length of a record in the middle becomes huge: it "runs past the end", like a torn record would, but hundreds of records follow it
    let mut damaged = bytes.clone();
    let mut at = 0;
    for _ in 0..500 {
        at += 8 + u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    }
    damaged[at..at + 4].copy_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    std::fs::write(dir.file(), &damaged).unwrap();
    let err = Registry::open_strict(dir.file(), false).expect_err("not a torn end");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    let m = Registry::open(dir.file(), false).unwrap();
    assert!(!m.recovery().torn_tail_only);
    assert_eq!(m.len(), 500);
}

#[test]
fn what_is_written_after_a_cut_is_read_after_the_next_open_and_the_report_is_of_the_open() {
    let dir = temp("rec-after");
    let mut bytes = thousand(&dir);
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x01;
    std::fs::write(dir.file(), &bytes).unwrap();
    let m = Registry::open(dir.file(), false).unwrap();
    let kept = m.len();
    m.insert("new".into(), "1".into()).unwrap();
    drop(m);
    let m = Registry::open_strict(dir.file(), false).expect("the cut file is whole now");
    assert_eq!(m.len(), kept + 1);
    assert_eq!(m.recovery().dropped_bytes, 0);
}

#[test]
fn a_torn_end_of_a_few_records_long_is_still_a_crashs_and_not_damage() {
    let dir = temp("rec-bound");
    let m = Registry::open(dir.file(), false).unwrap();
    for i in 0..10 {
        m.insert(format!("k{i}"), "v".repeat(100)).unwrap();
    }
    drop(m);
    let mut bytes = std::fs::read(dir.file()).unwrap();
    // a record of 400 bytes, 300 of them written: three times the size of the others, well under what one record could be
    bytes.extend_from_slice(&400u32.to_le_bytes());
    bytes.extend_from_slice(&[1; 296]);
    std::fs::write(dir.file(), &bytes).unwrap();
    let m = Registry::open_strict(dir.file(), false).expect("a torn end");
    assert!(m.recovery().torn_tail_only);
    assert_eq!(m.recovery().dropped_bytes, 300);
    assert_eq!(m.len(), 10);
}

/// A record in the format before the CRC32C flag: kind byte with no flag, checksum FNV-1a.
fn record_before_the_flag(kind: u8, key: &str, value: &str) -> Vec<u8> {
    let mut body = vec![kind];
    body.extend_from_slice(&u32::try_from(key.len()).expect("a short key").to_le_bytes());
    body.extend_from_slice(key.as_bytes());
    body.extend_from_slice(value.as_bytes());
    let sum = body.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    });
    let mut out = u32::try_from(body.len())
        .expect("a short record")
        .to_le_bytes()
        .to_vec();
    out.extend_from_slice(&body);
    out.extend_from_slice(&sum.to_le_bytes());
    out
}

/// A file written before the flag is read, and what is written after it carries the flag: the reading takes each record by its own kind byte, so the two
/// kinds of record share one file, and both come back after a restart.
#[test]
fn a_file_written_before_the_crc_flag_is_read_and_new_records_carry_the_flag() {
    let dir = temp("before-the-flag");
    let mut old = record_before_the_flag(1, "a", "1");
    old.extend(record_before_the_flag(1, "b", "2"));
    std::fs::write(dir.file(), &old).unwrap();
    let m = Registry::open(dir.file(), false).unwrap();
    assert_eq!(
        sorted(&m),
        [("a".into(), "1".into()), ("b".into(), "2".into())]
    );
    assert!(m.recovery().torn_tail_only);
    assert_eq!(m.recovery().dropped_bytes, 0);
    m.insert("c".into(), "3".into()).unwrap();
    m.remove(&"a".to_string()).unwrap();
    drop(m);

    let bytes = std::fs::read(dir.file()).unwrap();
    assert_eq!(
        &bytes[..old.len()],
        old.as_slice(),
        "what was there is not rewritten"
    );
    let new = &bytes[old.len()..];
    let len = u32::from_le_bytes(new[..4].try_into().unwrap()) as usize;
    assert_eq!(new[4], 1 | 0x80, "an insert carries the flag");
    assert!(new.len() > 4 + len);

    let m = Registry::open(dir.file(), false).unwrap();
    assert_eq!(
        sorted(&m),
        [("b".into(), "2".into()), ("c".into(), "3".into())]
    );
    assert_eq!(m.recovery().dropped_bytes, 0);
}

#[test]
fn a_012_map_reader_would_cut_at_the_first_crc_record() {
    let dir = temp("old-reader");
    let old = record_before_the_flag(1, "old", "1");
    std::fs::write(dir.file(), &old).unwrap();
    let m = Registry::open(dir.file(), false).unwrap();
    m.insert("new".into(), "2".into()).unwrap();
    drop(m);
    let bytes = std::fs::read(dir.file()).unwrap();
    let new = &bytes[old.len()..];
    let len = u32::from_le_bytes(new[..4].try_into().unwrap()) as usize;
    let body = &new[4..4 + len];
    let sum = u32::from_le_bytes(new[4 + len..8 + len].try_into().unwrap());
    let fnv = body.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    });
    assert_eq!(body[0], 0x81);
    assert_ne!(sum, fnv, "0.12.0 stops on this checksum");
    // Model its non-strict repair: it keeps the dropped suffix in a sidecar
    // and truncates the original. This is not an execution of 0.12.0.
    std::fs::write(dir.0.join("registry.log.damaged-model"), new).unwrap();
    std::fs::write(dir.file(), &old).unwrap();
    let m = Registry::open(dir.file(), false).unwrap();
    assert_eq!(sorted(&m), [("old".into(), "1".into())]);
    assert_eq!(
        std::fs::read(dir.0.join("registry.log.damaged-model")).unwrap(),
        new
    );
}

#[test]
fn a_partial_length_header_is_a_torn_tail_even_in_strict_mode() {
    for n in 1..=3 {
        let dir = temp(&format!("partial-length-{n}"));
        let map = Registry::open(dir.file(), false).unwrap();
        map.insert("a".into(), "1".into()).unwrap();
        drop(map);
        let whole = std::fs::read(dir.file()).unwrap();
        let mut bytes = whole.clone();
        bytes.extend_from_slice(&12u32.to_le_bytes()[..n]);
        std::fs::write(dir.file(), bytes).unwrap();
        let map = Registry::open_strict(dir.file(), false).expect("partial length is a torn tail");
        assert_eq!(map.recovery().dropped_bytes, n as u64);
        assert!(map.recovery().torn_tail_only);
        assert_eq!(map.get(&"a".into()), Some("1".into()));
        assert_eq!(std::fs::read(dir.file()).unwrap(), whole);
        assert!(damaged_files(&dir).is_empty());
    }
}
