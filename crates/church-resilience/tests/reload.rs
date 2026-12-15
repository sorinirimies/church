//! Hot reload of the TOML configuration: what did not change keeps its state, what did is built again, a file that is not valid is refused and the patterns in use stay.
#![cfg(all(feature = "tokio", feature = "config"))]

use church_resilience::{CircuitState, ConfigHandle, Policy, Rejected};
use std::path::PathBuf;
use std::time::Duration;

struct Dir(PathBuf);

impl Dir {
    fn file(&self) -> PathBuf {
        self.0.join("resilience.toml")
    }
    fn write(&self, text: &str) {
        std::fs::write(self.file(), text).expect("written");
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn dir(name: &str) -> Dir {
    let d = std::env::temp_dir().join(format!("church-reload-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("a directory");
    Dir(d)
}

const V1: &str = r#"
[circuit_breakers.payments]
failure_threshold = 2
reset_timeout = "30s"

[bulkheads.db]
max_concurrent = 4
max_waiting = 0

[time_limiters.search]
timeout = "1s"
"#;

#[tokio::test]
async fn what_did_not_change_keeps_its_state_and_what_did_is_built_again() {
    let d = dir("state");
    d.write(V1);
    let handle = ConfigHandle::open(d.file()).expect("a valid file");
    // the breaker is open, and a call is running through the bulkhead's slot
    let before = handle.current();
    before.circuit_breaker("payments").expect("there").trip();
    assert_eq!(
        before.circuit_breaker("payments").expect("there").state(),
        CircuitState::Open
    );
    // the file changes the bulkhead and adds a retry; the breaker is the same
    d.write(
        &V1.replace("max_concurrent = 4", "max_concurrent = 9")
            .replace(
                "[time_limiters.search]",
                "[retries.api]\nretries = 3\n\n[time_limiters.search]",
            ),
    );
    let report = handle.reload().expect("valid");
    assert_eq!(report.changed, ["bulkheads/db"]);
    assert_eq!(report.added, ["retries/api"]);
    assert!(report.removed.is_empty());
    assert_eq!(
        report.kept,
        ["circuit_breakers/payments", "time_limiters/search"]
    );
    assert!(report.is_change());
    let after = handle.current();
    assert_eq!(
        after.circuit_breaker("payments").expect("there").state(),
        CircuitState::Open,
        "the open breaker stayed open through the reload"
    );
    assert_eq!(
        after.bulkhead("db").expect("there").statistics().available,
        9,
        "the bulkhead is the new one"
    );
    assert!(after.retry("api").is_ok());
    // what a call held before the reload goes on with what it held
    assert_eq!(
        before.bulkhead("db").expect("there").statistics().available,
        4
    );
    assert_eq!(handle.reloads(), 1);
}

#[tokio::test]
async fn a_section_removed_is_gone_for_new_lookups_and_a_reload_that_changes_nothing_says_so() {
    let d = dir("remove");
    d.write(V1);
    let handle = ConfigHandle::open(d.file()).expect("a valid file");
    d.write(&V1.replace("[time_limiters.search]\ntimeout = \"1s\"\n", ""));
    let report = handle.reload().expect("valid");
    assert_eq!(report.removed, ["time_limiters/search"]);
    assert!(handle.current().time_limiter("search").is_err());
    let same = handle.reload().expect("valid");
    assert!(!same.is_change(), "nothing different: {same:?}");
    assert_eq!(
        handle.reloads(),
        1,
        "a reload that changed nothing is not counted"
    );
}

#[tokio::test]
async fn a_file_that_does_not_parse_or_has_an_unknown_key_is_refused_and_what_is_in_use_stays() {
    let d = dir("bad");
    d.write(V1);
    let handle = ConfigHandle::open(d.file()).expect("a valid file");
    handle
        .current()
        .circuit_breaker("payments")
        .expect("there")
        .trip();
    for (text, what) in [
        (
            "[circuit_breakers.payments\nfailure_threshold = ",
            "not toml",
        ),
        (
            "[circuit_breakers.payments]\nfailure_treshold = 2\n",
            "a misspelt key",
        ),
        ("[nonsense.x]\na = 1\n", "an unknown section"),
        (
            "[time_limiters.search]\ntimeout = \"soon\"\n",
            "a duration that is not one",
        ),
    ] {
        d.write(text);
        assert!(handle.reload().is_err(), "{what}");
        assert!(handle.last_error().is_some(), "{what}");
        // nothing was applied: the breaker is the open one, the bulkhead is there
        let now = handle.current();
        assert_eq!(
            now.circuit_breaker("payments").expect("kept").state(),
            CircuitState::Open,
            "{what}"
        );
        assert!(now.bulkhead("db").is_ok(), "{what}");
    }
    assert_eq!(handle.failures(), 4);
    assert_eq!(handle.reloads(), 0);
    // a file that is gone is refused too, and a good one afterwards is taken and clears the error
    std::fs::remove_file(d.file()).expect("removed");
    assert!(handle.reload().is_err());
    d.write(&V1.replace("max_concurrent = 4", "max_concurrent = 5"));
    assert!(handle.reload().expect("valid").is_change());
    assert_eq!(handle.last_error(), None);
    assert_eq!(
        handle
            .current()
            .bulkhead("db")
            .expect("there")
            .statistics()
            .available,
        5
    );
    assert!(ConfigHandle::open(d.0.join("missing.toml")).is_err());
    assert!(format!("{handle:?}").contains("ConfigHandle"));
}

#[tokio::test]
async fn reload_if_changed_reads_the_file_only_when_it_is_different() {
    let d = dir("stamp");
    d.write(V1);
    let handle = ConfigHandle::open(d.file()).expect("a valid file");
    assert!(
        handle.reload_if_changed().expect("fine").is_none(),
        "untouched"
    );
    // a different length is different whatever the clock says
    d.write(&format!("{V1}\n[bulkheads.cache]\nmax_concurrent = 2\n"));
    let report = handle
        .reload_if_changed()
        .expect("valid")
        .expect("it changed");
    assert_eq!(report.added, ["bulkheads/cache"]);
    assert!(
        handle.reload_if_changed().expect("fine").is_none(),
        "and then it is as read"
    );
}

#[tokio::test]
async fn a_watching_task_applies_a_change_and_a_bad_file_does_not_stop_it() {
    let d = dir("watch");
    d.write(V1);
    let handle = std::sync::Arc::new(ConfigHandle::open(d.file()).expect("a valid file"));
    let task = handle.watch(Duration::from_millis(20));
    d.write("not toml at all [[[");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(handle.failures() >= 1 && handle.last_error().is_some());
    assert!(
        handle.current().bulkhead("db").is_ok(),
        "the good configuration is still in use"
    );
    d.write(&V1.replace("max_concurrent = 4", "max_concurrent = 7"));
    for _ in 0..100 {
        if handle
            .current()
            .bulkhead("db")
            .expect("there")
            .statistics()
            .available
            == 7
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        handle
            .current()
            .bulkhead("db")
            .expect("there")
            .statistics()
            .available,
        7,
        "the next good file was taken"
    );
    assert_eq!(handle.last_error(), None);
    task.abort();
}

#[tokio::test]
async fn a_policy_taken_from_the_handle_runs_and_one_taken_after_a_reload_is_the_new_one() {
    let d = dir("use");
    d.write(V1);
    let handle = ConfigHandle::open(d.file()).expect("a valid file");
    let limiter = handle
        .current()
        .time_limiter("search")
        .expect("there")
        .clone();
    let r: Result<u32, Rejected<String>> = limiter.execute(|| async { Ok(1) }).await;
    assert_eq!(r, Ok(1));
    d.write(&V1.replace("timeout = \"1s\"", "timeout = \"1ms\""));
    handle.reload().expect("valid");
    let fresh = handle
        .current()
        .time_limiter("search")
        .expect("there")
        .clone();
    let slow: Result<u32, Rejected<String>> = fresh
        .execute(|| async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(1)
        })
        .await;
    assert_eq!(
        slow,
        Err(Rejected::TimedOut),
        "the new timeout of 1 ms applies"
    );
    assert_eq!(
        limiter.statistics().total,
        1,
        "the old instance kept its own counts"
    );
}

#[tokio::test]
async fn a_rate_limiter_added_or_changed_by_a_reload_is_built_as_the_file_says() {
    const LIMITER: &str = "\n[rate_limiters.api]\nper_second = 100.0\nburst = 1\n";
    let d = dir("limiter");
    d.write(V1);
    let handle = ConfigHandle::open(d.file()).expect("a valid file");
    // added by a reload, refusing (the default): the second call at once has no token
    d.write(&format!("{V1}{LIMITER}"));
    let report = handle.reload().expect("valid");
    assert_eq!(report.added, ["rate_limiters/api"]);
    let current = handle.current();
    let limiter = current.rate_limiter("api").expect("there");
    let call = || limiter.execute(|| async { Ok::<_, Rejected<String>>(1) });
    assert_eq!(call().await, Ok(1));
    assert_eq!(call().await, Err(Rejected::RateLimited));
    // changed to waiting: a new limiter, and its second call waits for its token instead of being refused
    d.write(&format!("{V1}{LIMITER}wait = true\n"));
    let report = handle.reload().expect("valid");
    assert_eq!(report.changed, ["rate_limiters/api"]);
    let current = handle.current();
    let limiter = current.rate_limiter("api").expect("there");
    let call = || limiter.execute(|| async { Ok::<_, Rejected<String>>(1) });
    assert_eq!(call().await, Ok(1));
    let second = tokio::time::timeout(Duration::from_secs(30), call())
        .await
        .expect("a token comes");
    assert_eq!(second, Ok(1));
    assert_eq!(limiter.statistics().rejected, 0);
}
