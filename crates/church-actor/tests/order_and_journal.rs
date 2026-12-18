//! Ordered delivery, and the journal that carries undelivered messages over a restart.

use church_actor::{
    Actor, Codec, CodecError, Confirmation, Context, Entry, FileJournal, FnCodec, Journal,
    MemoryNetwork, MemoryTransport, Node, NodeConfig, NodeId, RemoteError, spawn,
};
use church_schedule::Schedule;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

fn codec() -> impl Codec<u32> {
    FnCodec::new(
        |n: &u32| n.to_le_bytes().to_vec(),
        |b: &[u8]| {
            <[u8; 4]>::try_from(b)
                .map(u32::from_le_bytes)
                .map_err(|_| CodecError("not 4 bytes".into()))
        },
    )
}

struct Sink(mpsc::UnboundedSender<u32>);

impl Actor for Sink {
    type Message = u32;
    async fn handle(&mut self, m: u32, _: &Context<u32>) {
        let _ = self.0.send(m);
    }
}

fn config(resends: u32, ordered: bool) -> NodeConfig {
    NodeConfig {
        resend: Schedule::constant(Duration::from_millis(50)).take(resends),
        ordered,
        ..NodeConfig::default()
    }
}

/// Node a sends eleven messages to b; the first frame of message 0 is lost, so it arrives (resent) after the others. What b's actor got, in order.
async fn late_first_message(ordered: bool, window: usize) -> (Vec<u32>, u64) {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let cfg = NodeConfig {
        dedupe_window: window,
        ..config(40, ordered)
    };
    let a = Node::new(ida.clone(), net.endpoint(&ida), cfg.clone());
    let b = Node::new(idb.clone(), net.endpoint(&idb), cfg);
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 64);
    b.expose("sink", &actor.addr(), codec());
    let _running = (a.start(), b.start());
    let to_b = a.remote(&idb, "sink", codec());
    net.drop_next(1);
    let mut sends = Vec::new();
    for n in 0..=10u32 {
        let to_b = to_b.clone();
        sends.push(tokio::spawn(async move { to_b.send_confirmed(&n).await }));
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    for s in sends {
        assert_eq!(s.await.expect("a send"), Ok(Confirmation::Delivered));
    }
    let mut got = Vec::new();
    while let Ok(m) = out.try_recv() {
        got.push(m);
    }
    (got, b.stats().backpressure)
}

#[tokio::test(start_paused = true)]
async fn with_ordered_delivery_a_message_that_had_to_be_sent_again_still_arrives_first() {
    let (plain, _) = late_first_message(false, 4096).await;
    assert_eq!(
        plain.last(),
        Some(&0),
        "without it, the resent one comes last"
    );
    let (ordered, _) = late_first_message(true, 4096).await;
    assert_eq!(ordered, (0..=10).collect::<Vec<u32>>());
    // and with room to hold only three ahead of their turn: the rest are made to wait (sent again), the order is the same
    let (ordered, backpressure) = late_first_message(true, 3).await;
    assert_eq!(ordered, (0..=10).collect::<Vec<u32>>());
    assert!(backpressure > 0);
}

#[tokio::test(start_paused = true)]
async fn ordered_delivery_does_not_wait_for_ever_for_a_message_its_sender_gave_up_on() {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let a = Node::new(ida.clone(), net.endpoint(&ida), config(2, true));
    let b = Node::new(idb.clone(), net.endpoint(&idb), config(2, true));
    let (tx, mut out) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 64);
    b.expose("sink", &actor.addr(), codec());
    let _running = (a.start(), b.start());
    let to_b = a.remote(&idb, "sink", codec());
    // message 0 is lost three times over: given up on
    net.drop_next(3);
    assert_eq!(to_b.send_confirmed(&0).await, Ok(Confirmation::Undelivered));
    for n in 1..=5u32 {
        assert_eq!(to_b.send_confirmed(&n).await, Ok(Confirmation::Delivered));
    }
    let mut got = Vec::new();
    while let Ok(m) = out.try_recv() {
        got.push(m);
    }
    assert_eq!(got, [1, 2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn ordered_delivery_keeps_the_order_through_a_full_mailbox_and_a_network_that_loses_frames() {
    let net = MemoryNetwork::new();
    let (ida, idb) = (NodeId::new("a"), NodeId::new("b"));
    let a = Node::new(ida.clone(), net.endpoint(&ida), config(400, true));
    let b = Node::new(idb.clone(), net.endpoint(&idb), config(400, true));
    let (tx, mut out) = mpsc::unbounded_channel();
    // a mailbox of two: most frames find it full the first time
    let actor = spawn(Sink(tx), 2);
    b.expose("sink", &actor.addr(), codec());
    let _running = (a.start(), b.start());
    let to_b = a.remote(&idb, "sink", codec());
    let mut sends = Vec::new();
    for n in 0..200u32 {
        if n % 7 == 0 {
            net.drop_next(1);
        }
        if n % 11 == 0 {
            net.duplicate_next(1);
        }
        let to_b = to_b.clone();
        sends.push(tokio::spawn(async move { to_b.send_confirmed(&n).await }));
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    for s in sends {
        assert_eq!(s.await.expect("a send"), Ok(Confirmation::Delivered));
    }
    let mut got = Vec::new();
    while let Ok(m) = out.try_recv() {
        got.push(m);
    }
    assert_eq!(got, (0..200).collect::<Vec<u32>>(), "each once, in order");
}

/// A directory of its own for one test, removed when the test ends (also when it fails).
struct Temp(std::path::PathBuf);

impl Temp {
    fn journal(&self) -> std::path::PathBuf {
        self.0.join("outbox.journal")
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp(name: &str) -> Temp {
    let dir = std::env::temp_dir().join(format!("church-journal-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    Temp(dir)
}

fn entry(peer: &str, payload: &[u8]) -> Entry {
    Entry {
        peer: NodeId::new(peer),
        actor: "sink".into(),
        payload: payload.to_vec(),
    }
}

#[test]
fn journal_rewrite_keeps_many_small_and_large_records_and_allows_later_appends() {
    let dir = temp("buffered-rewrite");
    let path = dir.journal();
    let journal = FileJournal::open(&path, false).unwrap();
    for i in 0..512_u32 {
        journal.append(&entry("peer", &i.to_le_bytes())).unwrap();
    }
    let removed = journal.append(&entry("peer", b"discard")).unwrap();
    journal.remove(removed).unwrap();
    journal.append(&entry("peer", &[3; 16_384])).unwrap();
    let before = journal.pending().unwrap();
    drop(journal);

    let journal = FileJournal::open(&path, false).unwrap();
    assert_eq!(journal.pending().unwrap(), before);
    let rewritten = std::fs::read(&path).unwrap();
    drop(journal);
    let journal = FileJournal::open(&path, true).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), rewritten);
    assert_eq!(journal.pending().unwrap(), before);
    let after_id = journal.append(&entry("peer", b"after")).unwrap();
    drop(journal);
    let recovered = FileJournal::open(&path, false).unwrap().pending().unwrap();
    assert_eq!(&recovered[..before.len()], before);
    assert_eq!(recovered.last(), Some(&(after_id, entry("peer", b"after"))));
}

#[test]
fn a_file_journal_keeps_what_is_not_crossed_out_across_reopening_and_ignores_a_torn_end() {
    let dir = temp("file");
    let path = dir.journal();
    let j = FileJournal::open(&path, true).expect("a new journal");
    let one = j.append(&entry("b", b"one")).unwrap();
    let two = j.append(&entry("c", b"")).unwrap();
    let three = j.append(&entry("b", &[7; 1000])).unwrap();
    j.remove(two).unwrap();
    j.remove(999).unwrap(); // crossing out what is not there changes nothing
    let pending = j.pending().unwrap();
    assert_eq!(
        pending,
        [(one, entry("b", b"one")), (three, entry("b", &[7; 1000]))]
    );
    assert!(format!("{j:?}").contains("outbox.journal"));
    drop(j);

    // the process died in the middle of a record: all but the last bytes of one more are at the end of the file
    let whole = std::fs::read(&path).unwrap();
    let j = FileJournal::open(&path, true).unwrap();
    j.append(&entry("b", b"never finished")).unwrap();
    drop(j);
    let mut torn = std::fs::read(&path).unwrap();
    torn.truncate(torn.len() - 5);
    std::fs::write(&path, &torn).unwrap();

    let j = FileJournal::open(&path, false).expect("reopened");
    assert_eq!(j.pending().unwrap(), pending, "the torn record is ignored");
    assert!(
        std::fs::metadata(&path).unwrap().len() < whole.len() as u64,
        "rewritten without what was crossed out"
    );
    // numbers go on after the highest that is left
    let four = j.append(&entry("b", b"four")).unwrap();
    assert!(four > three);
    j.remove(one).unwrap();
    j.remove(three).unwrap();
    j.remove(four).unwrap();
    drop(j);
    assert!(
        FileJournal::open(&path, false)
            .unwrap()
            .pending()
            .unwrap()
            .is_empty()
    );

    // a flipped bit in a record ends the reading there, it does not invent a message
    let j = FileJournal::open(&path, false).unwrap();
    j.append(&entry("b", b"good")).unwrap();
    j.append(&entry("b", b"spoiled")).unwrap();
    drop(j);
    let mut bytes = std::fs::read(&path).unwrap();
    let last = bytes.len() - 6;
    bytes[last] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();
    let left = FileJournal::open(&path, false).unwrap().pending().unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].1, entry("b", b"good"));

    // what cannot be written is refused, not cut
    let long = "x".repeat(70_000);
    assert!(NodeId::try_new(&long).is_err());
    assert!(
        FileJournal::open(path.parent().unwrap(), false).is_err(),
        "a directory is not a journal"
    );
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .expect("a runtime")
}

fn journaled(net: &MemoryNetwork, path: &std::path::Path) -> Node<MemoryTransport> {
    let id = NodeId::new("a");
    Node::new(
        id.clone(),
        net.endpoint(&id),
        NodeConfig {
            journal: Some(Arc::new(
                FileJournal::open(path, true).expect("the journal"),
            )),
            ..config(1_000, false)
        },
    )
}

#[test]
fn a_node_that_dies_with_messages_undelivered_sends_them_in_its_next_life() {
    let dir = temp("node");
    let path = dir.journal();
    let net = MemoryNetwork::new();
    let idb = NodeId::new("b");

    // node b lives in a runtime of its own, through both lives of a
    let world_b = runtime();
    let (tx, mut out) = mpsc::unbounded_channel();
    let b = Node::new(idb.clone(), net.endpoint(&idb), config(10, false));
    let _b_alive = world_b.block_on(async {
        let actor = spawn(Sink(tx), 64);
        b.expose("sink", &actor.addr(), codec());
        (b.start(), actor)
    });

    // the first life: one message arrives, then b cannot be reached and three more are sent into the void
    let first_life = runtime();
    first_life.block_on(async {
        let a = journaled(&net, &path);
        let _running = a.start();
        let to_b = a.remote(&idb, "sink", codec());
        assert_eq!(to_b.send_confirmed(&1).await, Ok(Confirmation::Delivered));
        net.partition(a.id(), &idb);
        for n in [2, 3, 4] {
            to_b.send(&n).await.expect("accepted");
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(a.outstanding(), 3);
    });
    // the node dies: every task of it is gone, with what it held in memory
    drop(first_life);
    net.heal();
    assert_eq!(out.try_recv(), Ok(1));
    assert!(
        out.try_recv().is_err(),
        "nothing else arrived in the first life"
    );

    // the second life finds the three in its journal and sends them; the one that was delivered is not sent again
    let second_life = runtime();
    second_life.block_on(async {
        let a = journaled(&net, &path);
        let _running = a.start();
        assert_eq!(a.recover().await.expect("the journal"), 3);
        let mut got = Vec::new();
        while got.len() < 3 {
            got.push(
                tokio::time::timeout(Duration::from_secs(10), out.recv())
                    .await
                    .expect("recovered messages arrive")
                    .expect("open"),
            );
        }
        got.sort_unstable();
        assert_eq!(got, [2, 3, 4]);
        for _ in 0..200 {
            if a.outstanding() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(a.stats().journal_errors, 0);
    });
    drop(second_life);
    // delivered and crossed out: a third life has nothing to do
    assert!(
        FileJournal::open(&path, false)
            .unwrap()
            .pending()
            .unwrap()
            .is_empty()
    );
    assert_eq!(b.stats().received, 4);
}

/// A journal that cannot be written.
struct Broken;

impl Journal for Broken {
    fn append(&self, _: &Entry) -> std::io::Result<u64> {
        Err(std::io::Error::other("disk full"))
    }
    fn remove(&self, _: u64) -> std::io::Result<()> {
        Err(std::io::Error::other("disk full"))
    }
    fn pending(&self) -> std::io::Result<Vec<(u64, Entry)>> {
        Err(std::io::Error::other("unreadable"))
    }
}

#[tokio::test]
async fn a_message_that_cannot_be_written_down_is_not_sent_and_the_sender_is_told() {
    let net = MemoryNetwork::new();
    let id = NodeId::new("a");
    let a = Node::new(
        id.clone(),
        net.endpoint(&id),
        NodeConfig {
            journal: Some(Arc::new(Broken)),
            ..config(1, false)
        },
    );
    let to_b = a.remote(&NodeId::new("b"), "sink", codec());
    let refused = to_b.send(&1).await;
    assert_eq!(refused, Err(RemoteError::Journal("disk full".into())));
    assert!(refused.unwrap_err().to_string().contains("disk full"));
    assert_eq!(
        (a.outstanding(), net.sent(), a.stats().journal_errors),
        (0, 0, 1)
    );
    assert!(a.recover().await.is_err());
    // without a journal there is nothing to recover
    let plain = Node::new(id.clone(), net.endpoint(&id), config(1, false));
    assert_eq!(plain.recover().await.unwrap(), 0);
    assert!(format!("{:?}", NodeConfig::default()).contains("ordered"));
}

/// FNV-1a, as the journal writes it: a test that makes records of its own needs the same checksum.
fn fnv(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    })
}

fn raw_record(body: &[u8]) -> Vec<u8> {
    let mut out = u32::try_from(body.len())
        .expect("a small body")
        .to_le_bytes()
        .to_vec();
    out.extend_from_slice(body);
    out.extend_from_slice(&fnv(body).to_le_bytes());
    out
}

#[test]
fn a_journal_whose_numbers_are_used_up_is_refused_and_left_as_it_was() {
    let dir = temp("last-number");
    let path = dir.journal();
    // a whole, well-formed entry that carries the highest number: the one after it does not exist
    let mut last = vec![1];
    last.extend_from_slice(&u64::MAX.to_le_bytes());
    last.extend_from_slice(&[1, 0, b'b', 1, 0, b'a', b'x']);
    let bytes = raw_record(&last);
    std::fs::write(&path, &bytes).unwrap();
    let Err(err) = FileJournal::open(&path, false) else {
        panic!("no number is left for the next entry");
    };
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);

    // one below the end still opens, and holds its entry
    let mut near = vec![1];
    near.extend_from_slice(&(u64::MAX - 1).to_le_bytes());
    near.extend_from_slice(&[1, 0, b'b', 1, 0, b'a', b'x']);
    std::fs::write(&path, raw_record(&near)).unwrap();
    let journal = FileJournal::open(&path, false).unwrap();
    assert_eq!(journal.pending().unwrap().len(), 1);
    let before = std::fs::read(&path).unwrap();
    let err = journal
        .append(&entry("b", b"new"))
        .expect_err("no restart-safe number remains");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    drop(journal);
    assert_eq!(
        FileJournal::open(&path, false)
            .unwrap()
            .pending()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn a_journal_reads_what_is_whole_and_skips_what_makes_no_sense() {
    let dir = temp("garbled");
    let path = dir.journal();
    let j = FileJournal::open(&path, false).unwrap();
    let one = j.append(&entry("b", b"one")).unwrap();
    drop(j);
    let good = std::fs::read(&path).unwrap();

    // a record whose checksum is right but whose body is too short to hold a number is skipped, the ones after it are read
    let mut bytes = raw_record(&[1, 2, 3]);
    bytes.extend_from_slice(&good);
    // an unknown kind of record is skipped too
    bytes.extend_from_slice(&raw_record(&[9, 0, 0, 0, 0, 0, 0, 0, 0]));
    // a put whose peer name is not text, and one whose name is cut short, add nothing
    let mut bad_utf8 = vec![1];
    bad_utf8.extend_from_slice(&77u64.to_le_bytes());
    bad_utf8.extend_from_slice(&[2, 0, 0xFF, 0xFE]);
    bytes.extend_from_slice(&raw_record(&bad_utf8));
    let mut cut = vec![1];
    cut.extend_from_slice(&78u64.to_le_bytes());
    cut.extend_from_slice(&[9, 0, b'x']);
    bytes.extend_from_slice(&raw_record(&cut));
    // a length that runs past the end of the file, and a record whose checksum is missing, end the reading
    let mut with_torn_tail = bytes.clone();
    with_torn_tail.extend_from_slice(&1000u32.to_le_bytes());
    with_torn_tail.extend_from_slice(&[1, 2, 3]);
    std::fs::write(&path, &with_torn_tail).unwrap();
    let recovered = FileJournal::open(&path, false).unwrap();
    assert_eq!(recovered.skipped_on_open(), 4);
    assert_eq!(recovered.pending().unwrap(), [(one, entry("b", b"one"))]);
    drop(recovered);

    let mut no_sum = bytes;
    no_sum.extend_from_slice(&3u32.to_le_bytes());
    no_sum.extend_from_slice(&[1, 2, 3, 4]);
    std::fs::write(&path, &no_sum).unwrap();
    let left = FileJournal::open(&path, false).unwrap().pending().unwrap();
    assert_eq!(left, [(one, entry("b", b"one"))]);
}

#[test]
fn a_journal_refuses_a_name_it_cannot_write_and_a_path_it_cannot_open() {
    let dir = temp("refuse");
    let j = FileJournal::open(dir.journal(), false).unwrap();
    assert!(NodeId::try_new(&"n".repeat(70_000)).is_err());
    let long_actor = Entry {
        peer: NodeId::new("b"),
        actor: "a".repeat(70_000),
        payload: vec![],
    };
    assert!(j.append(&long_actor).is_err());
    assert!(j.pending().unwrap().is_empty(), "nothing was written");

    // a path under a file is not "not found": it is an error, not a fresh journal
    let under_a_file = dir.0.join("outbox.journal").join("inside");
    assert!(FileJournal::open(under_a_file, false).is_err());
}

/// CRC32C, bit by bit: the check value of "123456789" is the standard one. The journal writes it after the flag on each record's kind byte.
fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0x82f6_3b78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// Each record chooses its checksum independently, including deletes in both formats.
#[test]
fn a_journal_replays_interleaved_legacy_and_crc_records() {
    let dir = temp("mixed-checksums");
    let path = dir.journal();
    let make = |kind: u8, id: u64, payload: Option<&[u8]>| {
        let mut body = vec![kind];
        body.extend_from_slice(&id.to_le_bytes());
        if let Some(payload) = payload {
            body.extend_from_slice(&[1, 0, b'b', 4, 0]);
            body.extend_from_slice(b"sink");
            body.extend_from_slice(payload);
        }
        let sum = if kind & 0x80 == 0 {
            fnv(&body)
        } else {
            crc32c(&body)
        };
        let mut record = (body.len() as u32).to_le_bytes().to_vec();
        record.extend_from_slice(&body);
        record.extend_from_slice(&sum.to_le_bytes());
        record
    };
    let mut bytes = make(1, 7, Some(b"old"));
    bytes.extend(make(0x81, 8, Some(b"new")));
    bytes.extend(make(2, 7, None));
    bytes.extend(make(1, 9, Some(b"legacy")));
    bytes.extend(make(0x82, 8, None));
    bytes.extend(make(0x81, 10, Some(b"crc")));
    std::fs::write(&path, bytes).unwrap();
    let journal = FileJournal::open(&path, false).unwrap();
    assert_eq!(journal.skipped_on_open(), 0);
    assert_eq!(
        journal.pending().unwrap(),
        [(9, entry("b", b"legacy")), (10, entry("b", b"crc"))]
    );
}

/// A journal written before the flag (kind 1, FNV-1a) is read, and opening it writes what it keeps again in the current format: every record carries the
/// flag and its CRC32C. A later append is read back after another open.
#[test]
fn a_journal_written_before_the_crc_flag_is_read_and_written_again_with_it() {
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    let dir = temp("legacy-format");
    let path = dir.journal();
    // a put of entry 7 to peer "b", actor "sink", payload "old", in the earlier format
    let mut old = vec![1];
    old.extend_from_slice(&7u64.to_le_bytes());
    old.extend_from_slice(&[1, 0, b'b', 4, 0]);
    old.extend_from_slice(b"sinkold");
    std::fs::write(&path, raw_record(&old)).unwrap();

    let journal = FileJournal::open(&path, false).unwrap();
    assert_eq!(journal.pending().unwrap(), [(7, entry("b", b"old"))]);
    // the open wrote the entry again: its kind byte has the flag, and its checksum is the CRC32C of the body
    let bytes = std::fs::read(&path).unwrap();
    let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let body = &bytes[4..4 + len];
    assert_eq!(body[0], 1 | 0x80);
    assert_eq!(bytes.len(), 4 + len + 4);
    assert_eq!(
        u32::from_le_bytes(bytes[4 + len..].try_into().unwrap()),
        crc32c(body)
    );
    journal.append(&entry("b", b"new")).unwrap();
    drop(journal);
    let again = FileJournal::open(&path, false).unwrap();
    assert_eq!(
        again.pending().unwrap(),
        [(7, entry("b", b"old")), (8, entry("b", b"new"))]
    );
    assert_eq!(again.skipped_on_open(), 0);
}

#[test]
fn journal_preserves_the_original_before_repairing_corruption_or_a_torn_tail() {
    for torn in [false, true] {
        let dir = temp(if torn {
            "backup-torn"
        } else {
            "backup-corrupt"
        });
        let path = dir.journal();
        let j = FileJournal::open(&path, false).unwrap();
        for n in 0..3 {
            j.append(&entry("b", &[n])).unwrap();
        }
        drop(j);
        let mut bytes = std::fs::read(&path).unwrap();
        let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize + 8;
        if torn {
            bytes.truncate(bytes.len() - 2);
        } else {
            bytes[len + 5] ^= 1;
        }
        std::fs::write(&path, &bytes).unwrap();
        let j = FileJournal::open(&path, false).unwrap();
        assert_eq!(j.pending().unwrap().len(), if torn { 2 } else { 1 });
        let backups: Vec<_> = std::fs::read_dir(&dir.0)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.to_string_lossy().contains(".damaged-"))
            .collect();
        assert_eq!(backups.len(), 1);
        assert_eq!(std::fs::read(&backups[0]).unwrap(), bytes);
        assert_ne!(std::fs::read(&path).unwrap(), bytes);
        drop(j);
        FileJournal::open(&path, false).unwrap();
        assert_eq!(
            std::fs::read_dir(&dir.0)
                .unwrap()
                .filter(|e| e
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .contains(".damaged-"))
                .count(),
            1
        );
    }
}

#[test]
fn a_012_journal_reader_would_discard_new_crc_records_without_a_backup() {
    let dir = temp("old-reader");
    let path = dir.journal();
    let j = FileJournal::open(&path, false).unwrap();
    j.append(&entry("b", b"pending")).unwrap();
    drop(j);
    let bytes = std::fs::read(&path).unwrap();
    let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let body = &bytes[4..4 + len];
    let sum = u32::from_le_bytes(bytes[4 + len..8 + len].try_into().unwrap());
    assert_eq!(body[0], 0x81);
    assert_eq!(sum, crc32c(body));
    // 0.12.0 checks every body with FNV-1a, stops at the mismatch, and
    // rewrites its empty live set. This models that code, not an old binary.
    assert_ne!(sum, fnv(body));
    std::fs::write(&path, []).unwrap();
    assert!(
        FileJournal::open(&path, false)
            .unwrap()
            .pending()
            .unwrap()
            .is_empty()
    );
    assert_eq!(std::fs::read_dir(&dir.0).unwrap().count(), 1);
}

#[test]
fn a_checksum_valid_but_malformed_journal_record_is_backed_up_before_it_is_skipped() {
    let dir = temp("backup-malformed");
    let path = dir.journal();
    let mut bytes = raw_record(&[99]);
    let j = FileJournal::open(&path, false).unwrap();
    j.append(&entry("b", b"kept")).unwrap();
    drop(j);
    bytes.extend(std::fs::read(&path).unwrap());
    std::fs::write(&path, &bytes).unwrap();
    let j = FileJournal::open(&path, false).unwrap();
    assert_eq!(j.skipped_on_open(), 1);
    assert_eq!(j.pending().unwrap(), [(1, entry("b", b"kept"))]);
    let backup = std::fs::read_dir(&dir.0)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.to_string_lossy().contains(".damaged-"))
        .expect("backup");
    assert_eq!(std::fs::read(backup).unwrap(), bytes);
}

#[test]
fn legacy_journal_with_oversized_peer_does_not_panic_or_lose_backup() {
    let dir = temp("legacy-oversized-peer");
    let path = dir.journal();
    let mut body = vec![1];
    body.extend(1u64.to_le_bytes());
    body.extend(u16::MAX.to_le_bytes());
    body.extend(vec![b'x'; usize::from(u16::MAX)]);
    body.extend([1, 0, b'a', b'p']);
    let original = raw_record(&body);
    std::fs::write(&path, &original).expect("legacy journal");
    let journal = FileJournal::open(&path, false).expect("skip invalid peer");
    assert_eq!(journal.skipped_on_open(), 1);
    assert!(journal.pending().expect("pending").is_empty());
    let backups = std::fs::read_dir(&dir.0)
        .expect("directory")
        .filter_map(Result::ok)
        .filter(|f| f.file_name().to_string_lossy().contains(".damaged-"))
        .collect::<Vec<_>>();
    assert_eq!(backups.len(), 1);
    assert_eq!(std::fs::read(backups[0].path()).expect("backup"), original);
}
