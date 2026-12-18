//! The receiver's memory across a restart: a message that was handed to an actor and acknowledged (and whose acknowledgement the sender never heard) is not
//! handed over again by the node that restarted, when a store keeps what it had seen; the memory is saved before the acknowledgement goes out; and a store that
//! fails is counted and does not stop the node.

use church_actor::delivery::{Core, CoreConfig, DedupeError, Inbox, Verdict};
use church_actor::{
    Actor, Codec, CodecError, Confirmation, Context, DedupeStore, FileDedupeStore, FnCodec, Frame,
    MemoryNetwork, MemoryTransport, Node, NodeConfig, NodeId, Transport, spawn,
};
use church_schedule::Schedule;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

fn id(s: &str) -> NodeId {
    NodeId::new(s)
}

fn number() -> impl Codec<u32> {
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

/// A store in memory that writes down what happened to it and can fail.
#[derive(Default)]
struct MemStore {
    bytes: Mutex<Option<Vec<u8>>>,
    log: Arc<Mutex<Vec<String>>>,
    fail_load: AtomicBool,
    fail_save: AtomicBool,
    saves: AtomicU32,
}

impl DedupeStore for MemStore {
    fn load(&self) -> Result<Option<Vec<u8>>, String> {
        if self.fail_load.load(Ordering::SeqCst) {
            return Err("unreadable".into());
        }
        Ok(self.bytes.lock().expect("a store").clone())
    }
    fn save(&self, state: &[u8]) -> Result<(), String> {
        self.log.lock().expect("a log").push("save".into());
        if self.fail_save.load(Ordering::SeqCst) {
            return Err("full".into());
        }
        self.saves.fetch_add(1, Ordering::SeqCst);
        *self.bytes.lock().expect("a store") = Some(state.to_vec());
        Ok(())
    }
}

/// A transport that writes down every acknowledgement it sends, in the same log the store writes to.
struct Logging {
    inner: MemoryTransport,
    log: Arc<Mutex<Vec<String>>>,
}

impl Transport for Logging {
    type Error = <MemoryTransport as Transport>::Error;
    async fn send(&self, to: &NodeId, frame: Vec<u8>) -> Result<(), Self::Error> {
        if Frame::decode(&frame).is_ok_and(|f| f.kind == church_actor::Kind::Ack) {
            self.log.lock().expect("a log").push("ack".into());
        }
        self.inner.send(to, frame).await
    }
    async fn receive(&self) -> Result<Option<(NodeId, Vec<u8>)>, Self::Error> {
        self.inner.receive().await
    }
}

struct Mailbox(Vec<u32>);

impl Inbox for Mailbox {
    fn accepts(&self, actor: &str) -> bool {
        actor == "sink"
    }
    fn deliver(&mut self, _: &NodeId, _: &str, payload: &[u8]) -> Verdict {
        self.0
            .push(u32::from_le_bytes(payload.try_into().expect("4 bytes")));
        Verdict::Delivered
    }
}

fn data(session: u64, seq: u64, low: u64, n: u32) -> Vec<u8> {
    Frame::data(session, seq, "sink", n.to_le_bytes().to_vec())
        .with_low(low)
        .encode()
}

#[test]
fn what_was_seen_is_exported_and_taken_back_so_a_repeat_is_a_duplicate_after_a_restart() {
    let mut first = Core::new(id("b"), 1, CoreConfig::default());
    let mut inbox = Mailbox(Vec::new());
    for seq in [1, 2, 4] {
        first.on_frame(0, &id("a"), &data(7, seq, 1, 100 + seq as u32), &mut inbox);
    }
    first.on_frame(0, &id("c"), &data(9, 1, 1, 1), &mut inbox);
    assert_eq!(inbox.0.len(), 4);
    let saved = first.take_dedupe_if_changed().expect("it changed");
    assert!(
        first.take_dedupe_if_changed().is_none(),
        "and then nothing new"
    );
    // a restarted node: nothing seen, until it takes the memory back
    let mut second = Core::new(id("b"), 2, CoreConfig::default());
    second.import_dedupe(&saved).expect("memory");
    let mut again = Mailbox(Vec::new());
    for seq in [1, 2, 4] {
        second.on_frame(1, &id("a"), &data(7, seq, 1, 100 + seq as u32), &mut again);
    }
    second.on_frame(1, &id("c"), &data(9, 1, 1, 1), &mut again);
    assert!(
        again.0.is_empty(),
        "everything seen before is a duplicate: {:?}",
        again.0
    );
    assert_eq!(second.stats().duplicates, 4);
    // 3 was never seen: it is new, and fills the gap
    second.on_frame(2, &id("a"), &data(7, 3, 1, 103), &mut again);
    assert_eq!(again.0, [103]);
    // a node that took nothing back delivers them all again
    let mut forgetful = Core::new(id("b"), 3, CoreConfig::default());
    let mut all = Mailbox(Vec::new());
    for seq in [1, 2, 4] {
        forgetful.on_frame(0, &id("a"), &data(7, seq, 1, 1), &mut all);
    }
    assert_eq!(all.0.len(), 3);
}

#[test]
fn a_sender_in_a_later_session_is_not_taken_back_to_an_earlier_one_and_the_same_session_keeps_the_higher_run()
 {
    let mut saved_core = Core::new(id("b"), 1, CoreConfig::default());
    let mut inbox = Mailbox(Vec::new());
    for seq in 1..=3 {
        saved_core.on_frame(0, &id("a"), &data(5, seq, 1, 1), &mut inbox);
    }
    let saved = saved_core.export_dedupe();
    // this node already knows a newer session of "a": the saved older one must not wipe it
    let mut core = Core::new(id("b"), 2, CoreConfig::default());
    let mut now = Mailbox(Vec::new());
    core.on_frame(0, &id("a"), &data(9, 1, 1, 1), &mut now);
    core.import_dedupe(&saved).expect("memory");
    core.on_frame(1, &id("a"), &data(9, 1, 1, 1), &mut now);
    assert_eq!(
        now.0.len(),
        1,
        "the newer session is still known: the repeat is a duplicate"
    );
    // the same session: the run it already has is kept if it is higher
    let mut same = Core::new(id("b"), 2, CoreConfig::default());
    let mut m = Mailbox(Vec::new());
    for seq in 1..=10 {
        same.on_frame(0, &id("a"), &data(5, seq, 1, 1), &mut m);
    }
    same.import_dedupe(&saved).expect("memory");
    same.on_frame(1, &id("a"), &data(5, 10, 1, 1), &mut m);
    assert_eq!(m.0.len(), 10, "10 was seen and still is");
    // a sender beyond max_senders is not taken
    let mut small = Core::new(
        id("b"),
        3,
        CoreConfig {
            max_senders: 1,
            ..CoreConfig::default()
        },
    );
    let mut many_inbox = Mailbox(Vec::new());
    let mut many = Core::new(id("b"), 4, CoreConfig::default());
    for sender in ["a", "c"] {
        many.on_frame(0, &id(sender), &data(5, 1, 1, 1), &mut many_inbox);
    }
    small.import_dedupe(&many.export_dedupe()).expect("memory");
    let mut after = Mailbox(Vec::new());
    for sender in ["a", "c"] {
        small.on_frame(0, &id(sender), &data(5, 1, 1, 1), &mut after);
    }
    assert!(
        after.0.is_empty(),
        "one sender was taken back (its repeat is a duplicate), the other is new and refused: the node holds one"
    );
    let stats = small.stats();
    assert_eq!((stats.duplicates, stats.refused), (1, 1));
}

#[test]
fn saved_memory_that_is_cut_short_damaged_or_of_another_kind_is_refused_and_changes_nothing() {
    let mut core = Core::new(id("b"), 1, CoreConfig::default());
    let mut inbox = Mailbox(Vec::new());
    core.on_frame(0, &id("a"), &data(5, 1, 1, 1), &mut inbox);
    let good = core.export_dedupe();
    let mut fresh = Core::new(id("b"), 2, CoreConfig::default());
    assert_eq!(
        fresh.import_dedupe(&good[..good.len() - 1]),
        Err(DedupeError::Damaged)
    );
    assert_eq!(fresh.import_dedupe(&[]), Err(DedupeError::Format));
    assert_eq!(
        fresh.import_dedupe(b"CSS1 something else entirely"),
        Err(DedupeError::Format)
    );
    let mut flipped = good.clone();
    flipped[8] ^= 1;
    assert_eq!(fresh.import_dedupe(&flipped), Err(DedupeError::Damaged));
    // a count that says more senders than there are, with a right checksum; and bytes left over
    #[cfg_attr(kani, allow(unused_variables))] // kani ignores assert messages
    for (cut, what) in [(0usize, "lying count"), (1, "left over")] {
        let mut body = good[..good.len() - 4].to_vec();
        if cut == 0 {
            body[4] = 9;
        } else {
            body.push(0);
        }
        let sum = body.iter().fold(0x811c_9dc5u32, |h, b| {
            (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
        });
        body.extend_from_slice(&sum.to_le_bytes());
        assert_eq!(
            fresh.import_dedupe(&body),
            Err(DedupeError::Damaged),
            "{what}"
        );
    }
    let mut again = Mailbox(Vec::new());
    fresh.on_frame(0, &id("a"), &data(5, 1, 1, 1), &mut again);
    assert_eq!(again.0.len(), 1, "nothing was taken from any of those");
    assert_eq!(
        DedupeError::Damaged.to_string(),
        "saved memory of seen messages damaged"
    );
    assert_eq!(
        DedupeError::Format.to_string(),
        "saved memory of seen messages in another format"
    );
}

fn node(
    net: &MemoryNetwork,
    name: &str,
    store: Option<Arc<dyn DedupeStore>>,
    log: Option<Arc<Mutex<Vec<String>>>>,
) -> Node<Logging> {
    let me = id(name);
    let transport = Logging {
        inner: net.endpoint(&me),
        log: log.unwrap_or_default(),
    };
    Node::new(
        me,
        transport,
        NodeConfig {
            resend: Schedule::constant(Duration::from_millis(50)).take(20),
            dedupe_store: store,
            ..NodeConfig::default()
        },
    )
}

/// Run the scenario: "a" sends one message to "b"; b takes it and acknowledges, a never hears (the acknowledgement is lost); b restarts; a sends again. How many
/// times the actor of the second life gets it, and how many the first did.
async fn restart_scenario(store: Option<Arc<dyn DedupeStore>>) -> (usize, usize) {
    let net = MemoryNetwork::new();
    let a = node(&net, "a", None, None);
    let _ha = a.start();
    let first_count;
    {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let b = node(&net, "b", store.clone(), None);
        let actor = spawn(Sink(tx), 8);
        b.expose("sink", &actor.addr(), number());
        let _hb = b.start();
        net.drop_next_acks(1);
        let remote = a.remote(&id("b"), "sink", number());
        let _ = remote.send(&7).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        let mut got = 0;
        while rx.try_recv().is_ok() {
            got += 1;
        }
        first_count = got;
        // b stops here: its node and actor are dropped
    }
    // b starts again, with the same store (or none): a's resend arrives
    let (tx, mut rx) = mpsc::unbounded_channel();
    let b = node(&net, "b", store, None);
    let actor = spawn(Sink(tx), 8);
    b.expose("sink", &actor.addr(), number());
    let _hb = b.start();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut second = 0;
    while rx.try_recv().is_ok() {
        second += 1;
    }
    (first_count, second)
}

#[tokio::test(start_paused = true)]
async fn without_a_store_a_message_the_sender_sent_again_after_a_restart_is_delivered_twice_and_with_one_it_is_not()
 {
    let (first, second) = restart_scenario(None).await;
    assert_eq!(
        (first, second),
        (1, 1),
        "forgotten: the second life delivers it again"
    );
    let store: Arc<dyn DedupeStore> = Arc::new(MemStore::default());
    let (first, second) = restart_scenario(Some(store)).await;
    assert_eq!(
        (first, second),
        (1, 0),
        "remembered: the first life's delivery is the only one"
    );
}

#[tokio::test(start_paused = true)]
async fn the_memory_is_saved_before_the_acknowledgement_goes_out() {
    let net = MemoryNetwork::new();
    let store = Arc::new(MemStore::default());
    let as_store: Arc<dyn DedupeStore> = store.clone();
    let a = node(&net, "a", None, None);
    let b = node(&net, "b", Some(as_store), Some(Arc::clone(&store.log)));
    let (tx, _rx) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 8);
    b.expose("sink", &actor.addr(), number());
    let (_ha, _hb) = (a.start(), b.start());
    let remote = a.remote(&id("b"), "sink", number());
    assert_eq!(remote.send_confirmed(&1).await, Ok(Confirmation::Delivered));
    let log = store.log.lock().expect("a log").clone();
    assert_eq!(log, ["save", "ack"], "record, then acknowledge");
    // a repeat of what was seen changes nothing: it is acknowledged again without a save
    let before = store.saves.load(Ordering::SeqCst);
    net.duplicate_next(1);
    assert_eq!(remote.send_confirmed(&2).await, Ok(Confirmation::Delivered));
    assert_eq!(
        store.saves.load(Ordering::SeqCst),
        before + 1,
        "one save for the new message, none for its repeat"
    );
}

#[test]
fn file_incremental_store_replaces_one_sender_and_restores_the_others() {
    use church_actor::IncrementalDedupeStore;

    let dir =
        std::env::temp_dir().join(format!("church-dedupe-incremental-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir(&dir).expect("temporary directory");
    let path = dir.join("dedupe");
    let a = id("a");
    let b = id("b");
    let c = id("c");
    let snapshot = |peer: &NodeId, seq| {
        let mut core = Core::new(id("receiver"), 1, CoreConfig::default());
        core.on_frame(0, peer, &data(1, seq, 1, 7), &mut Mailbox(Vec::new()));
        core.export_dedupe()
    };
    let store = IncrementalDedupeStore::open(&path, 2).expect("open");
    assert_eq!(store.load().expect("read empty"), None);
    assert!(store.save_sender(&b, &snapshot(&a, 1)).is_err());
    store.save_sender(&a, &snapshot(&a, 1)).expect("save a");
    store.save_sender(&b, &snapshot(&b, 1)).expect("save b");
    assert!(store.save_sender(&c, &snapshot(&c, 1)).is_err());
    let latest = snapshot(&a, 2);
    store.save_sender(&a, &latest).expect("replace a at limit");
    drop(store);

    assert!(IncrementalDedupeStore::open(&path, 1).is_err());
    let store = IncrementalDedupeStore::open(&path, 2).expect("reopen");
    let mut restored = Core::new(id("receiver"), 1, CoreConfig::default());
    restored
        .import_dedupe(&store.load().expect("read").expect("saved"))
        .expect("combined snapshot");
    let mut inbox = Mailbox(Vec::new());
    restored.on_frame(0, &a, &data(1, 2, 1, 7), &mut inbox);
    restored.on_frame(0, &b, &data(1, 1, 1, 7), &mut inbox);
    assert!(inbox.0.is_empty());
    assert_eq!(restored.stats().duplicates, 2);

    // a node reads a store of this kind one sender at a time: every snapshot is whole by itself, and together they are the same memory
    assert!(store.supports_sender_updates());
    let mut streamed = Core::new(id("receiver"), 1, CoreConfig::default());
    let mut visited = 0;
    store
        .visit_snapshots(&mut |bytes| {
            visited += 1;
            streamed.import_dedupe(bytes).expect("one sender's memory");
        })
        .expect("visited");
    assert_eq!(visited, 2);
    let mut inbox = Mailbox(Vec::new());
    streamed.on_frame(0, &a, &data(1, 2, 1, 7), &mut inbox);
    streamed.on_frame(0, &b, &data(1, 1, 1, 7), &mut inbox);
    assert!(inbox.0.is_empty());
    assert_eq!(streamed.stats().duplicates, 2);
    // the whole memory in one piece is not what this store takes
    let whole = store.load().expect("read").expect("saved");
    assert!(store.save(&whole).is_err());
    drop(store);

    // and a store that only replaces the whole says so when asked for one sender
    let plain = FileDedupeStore::new(dir.join("plain"));
    assert!(!plain.supports_sender_updates());
    assert!(plain.save_sender(&a, &latest).is_err());
    std::fs::remove_dir_all(dir).expect("remove fixture");
}

#[tokio::test(start_paused = true)]
async fn incremental_store_writes_one_sender_and_retries_unconfirmed_updates() {
    use std::collections::BTreeMap;
    #[derive(Default)]
    struct Store {
        records: Mutex<BTreeMap<String, Vec<u8>>>,
        fail: AtomicBool,
    }
    impl DedupeStore for Store {
        fn load(&self) -> Result<Option<Vec<u8>>, String> {
            panic!("snapshot load must not be used")
        }
        fn save(&self, _: &[u8]) -> Result<(), String> {
            panic!("snapshot save must not be used")
        }
        fn supports_sender_updates(&self) -> bool {
            true
        }
        fn visit_snapshots(&self, visit: &mut dyn FnMut(&[u8])) -> Result<(), String> {
            for bytes in self.records.lock().unwrap().values() {
                visit(bytes);
            }
            Ok(())
        }
        fn save_sender(&self, sender: &NodeId, bytes: &[u8]) -> Result<(), String> {
            assert_eq!(&bytes[..8], b"CDD1\x01\x00\x00\x00");
            if self.fail.swap(false, Ordering::Relaxed) {
                return Err("interrupted".into());
            }
            self.records
                .lock()
                .unwrap()
                .insert(sender.as_str().into(), bytes.to_vec());
            Ok(())
        }
    }
    let net = MemoryNetwork::new();
    let a = net.endpoint(&id("a"));
    let c = net.endpoint(&id("c"));
    let store = Arc::new(Store::default());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 8);
    let b = node(&net, "b", Some(store.clone()), None);
    b.expose("sink", &actor.addr(), number());
    let hb = b.start();
    for peer in [&a, &c] {
        peer.send(&id("b"), data(1, 1, 1, 7)).await.unwrap();
        assert!(peer.receive().await.unwrap().is_some());
        rx.recv().await.unwrap();
    }
    store.fail.store(true, Ordering::Relaxed);
    let next = data(1, 2, 1, 8);
    a.send(&id("b"), next.clone()).await.unwrap();
    assert!(a.receive().await.unwrap().is_some());
    rx.recv().await.unwrap();
    assert_eq!(b.stats().dedupe_errors, 1);
    a.send(&id("b"), next.clone()).await.unwrap();
    assert!(a.receive().await.unwrap().is_some());
    assert_eq!(store.records.lock().unwrap().len(), 2);
    hb.stop();
    while hb.is_running() {
        tokio::task::yield_now().await;
    }
    let b = node(&net, "b", Some(store), None);
    b.expose("sink", &actor.addr(), number());
    let _hb = b.start();
    a.send(&id("b"), next).await.unwrap();
    c.send(&id("b"), data(1, 1, 1, 7)).await.unwrap();
    a.receive().await.unwrap();
    c.receive().await.unwrap();
    assert_eq!(b.stats().duplicates, 2);
    assert!(rx.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_driver_keeps_sending_but_cannot_take_an_ack_from_a_pending_save() {
    struct PausedStore {
        entered: tokio::sync::Notify,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl DedupeStore for PausedStore {
        fn load(&self) -> Result<Option<Vec<u8>>, String> {
            Ok(None)
        }

        fn save(&self, _: &[u8]) -> Result<(), String> {
            self.entered.notify_one();
            self.release
                .lock()
                .expect("release")
                .recv_timeout(Duration::from_secs(5))
                .map_err(|e| e.to_string())
        }
    }

    let net = MemoryNetwork::new();
    let (release, wait) = std::sync::mpsc::channel();
    let store = Arc::new(PausedStore {
        entered: tokio::sync::Notify::new(),
        release: Mutex::new(wait),
    });
    let a = net.endpoint(&id("a"));
    let b = node(&net, "b", Some(store.clone()), None);
    let (tx, _rx) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 8);
    b.expose("sink", &actor.addr(), number());
    let _hb = b.start();
    a.send(&id("b"), data(1, 1, 1, 7))
        .await
        .expect("incoming message");
    let bound = Duration::from_secs(2);
    tokio::time::timeout(bound, store.entered.notified())
        .await
        .expect("save started");

    b.remote(&id("a"), "sink", number())
        .send(&8)
        .await
        .expect("post outbound data");
    let (_, frame) = tokio::time::timeout(bound, a.receive())
        .await
        .expect("driver still working")
        .expect("receive")
        .expect("frame");
    assert_eq!(
        Frame::decode(&frame).expect("valid frame").kind,
        church_actor::Kind::Data
    );

    release.send(()).expect("allow save to finish");
    tokio::time::timeout(bound, async {
        loop {
            let (_, frame) = a.receive().await.expect("receive").expect("frame");
            if Frame::decode(&frame).expect("valid frame").kind == church_actor::Kind::Ack {
                break;
            }
        }
    })
    .await
    .expect("ack after save");
}

#[tokio::test(start_paused = true)]
async fn a_store_that_cannot_be_read_holds_damage_or_cannot_be_written_is_counted_and_the_node_goes_on()
 {
    let net = MemoryNetwork::new();
    // unreadable
    let unreadable = Arc::new(MemStore::default());
    unreadable.fail_load.store(true, Ordering::SeqCst);
    assert_eq!(
        node(&net, "x1", Some(unreadable), None)
            .stats()
            .dedupe_errors,
        1
    );
    // damaged
    let damaged = Arc::new(MemStore::default());
    *damaged.bytes.lock().expect("a store") = Some(b"not memory".to_vec());
    assert_eq!(
        node(&net, "x2", Some(damaged), None).stats().dedupe_errors,
        1
    );
    // unwritable: the message is still delivered and acknowledged
    let full = Arc::new(MemStore::default());
    full.fail_save.store(true, Ordering::SeqCst);
    let a = node(&net, "a", None, None);
    let b = node(&net, "b", Some(full), None);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let actor = spawn(Sink(tx), 8);
    b.expose("sink", &actor.addr(), number());
    let (_ha, _hb) = (a.start(), b.start());
    let remote = a.remote(&id("b"), "sink", number());
    assert_eq!(remote.send_confirmed(&5).await, Ok(Confirmation::Delivered));
    assert_eq!(rx.recv().await, Some(5));
    assert_eq!(b.stats().dedupe_errors, 1);
    assert_eq!(
        node(&net, "y", None, None).stats().dedupe_errors,
        0,
        "no store, no errors"
    );
}

#[test]
fn a_file_store_keeps_the_memory_across_a_new_handle_and_replaces_it_whole() {
    let dir = std::env::temp_dir().join(format!("church-dedupe-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    let path = dir.join("seen.state");
    let store = FileDedupeStore::new(&path);
    assert_eq!(store.load(), Ok(None));
    store.save(b"one").expect("saved");
    store.save(b"two and longer").expect("saved");
    assert_eq!(
        FileDedupeStore::new(&path).load(),
        Ok(Some(b"two and longer".to_vec()))
    );
    assert!(!dir.join("seen.saving").exists());
    assert!(FileDedupeStore::new(&dir).load().is_err());
    assert!(
        FileDedupeStore::new(path.join("inside"))
            .save(b"x")
            .is_err()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn maximum_multibyte_sender_round_trips_without_aliasing() {
    let mut first = Core::new(id("receiver"), 1, CoreConfig::default());
    let name = format!("{}é", "a".repeat(65_529));
    let sender = id(&name);
    first.on_frame(0, &sender, &data(7, 1, 1, 1), &mut Mailbox(Vec::new()));
    // Include another sender: a bad long name must not make the entire snapshot unreadable.
    first.on_frame(0, &id("short"), &data(8, 1, 1, 2), &mut Mailbox(Vec::new()));
    let mut restarted = Core::new(id("receiver"), 2, CoreConfig::default());
    restarted
        .import_dedupe(&first.export_dedupe())
        .expect("valid UTF-8 snapshot");
    assert_eq!(restarted.peer_session(&id("short")), Some(8));
    assert_eq!(restarted.peer_session(&id(&name)), Some(7));
    assert_eq!(restarted.peer_session(&id(&"a".repeat(65_529))), None);
}
