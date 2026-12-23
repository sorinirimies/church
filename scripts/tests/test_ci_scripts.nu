#!/usr/bin/env nu
# ── Church · test_ci_scripts.nu ───────────────────────────────────
# The decisions the CI scripts make, without network, git or cargo.

use std/assert
use runner.nu *
use ../ci/deps_update.nu [present commit_message series lock_versions downgrades pins pins_changed next_patch upgrade_message only_dependency_commits VET]
use ../ci/publish_crate.nu [already_published package_args]
use ../ci/apt.nu [commands]
use ../ci/extra_checks.nu [has_features semver_skip]
use ../ci/shuttle.nu [shuttle_args shuttle_flags]
use ../ci/verus_linux.nu [verified_archive SHA256]
use ../ci/size_budget.nu [profile_problems budget_kb verdicts]
use ../ci/lint_audit.nu [allows_in to_expect]
use ../ci/gitea_release.nu [release_payload]
use ../ci/auto_merge.nu [decide checks_green sweep_action]
use ../ci/actions_update.nu [uses major_of bump PINNED]

use ../ci/mutants.nu [passes mutants_args missed_count]
use ../ci/no_std.nu [TARGETS NO_ATOMICS CRATES build_args]
use ../ci/integration_coverage.nu [uncovered appearances]
use ../project.nu [PUBLISH]

def "test shuttle: retain flags and target only the instrumented integration test" [] {
    assert equal (shuttle_flags "") "--cfg shuttle"
    assert equal (shuttle_flags "-C opt-level=1") "-C opt-level=1 --cfg shuttle"
    assert equal (shuttle_args) [test --locked -p church-stm --test shuttle]
}

def "test verus: refuse archives that do not match the pinned digest" [] {
    let sample = 0x[61 62 63]
    let hash = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    assert (verified_archive $sample $hash)
    assert not (verified_archive 0x[61 62 64] $hash)
    assert not (verified_archive $sample $SHA256)
}

def "test mutants: survivors and errors fail the night, timeouts do not" [] {
    assert (passes 0 0)
    assert (passes 3 0) "a mutant that hangs the tests is caught"
    # exit 3 hides exit 2: with a timeout and a survivor cargo-mutants says 3
    assert (not (passes 3 1)) "a survivor behind a timeout"
    assert (not (passes 0 1))
    # 4 is a baseline that fails: no mutant was tried
    for code in [1 2 4 70] { assert (not (passes $code 0)) $"exit ($code)" }
    let dir = (mktemp -d)
    assert equal (missed_count ($dir | path join "none.txt")) 0
    "a.rs:1:1: replace x\n\nb.rs:2:2: replace y\n" | save ($dir | path join "missed.txt")
    assert equal (missed_count ($dir | path join "missed.txt")) 2
    rm -rf $dir
    assert equal (mutants_args church-stm) [mutants -p church-stm --in-place --no-shuffle]
}

def "test no_std: every no_std crate is built for 32-bit chips" [] {
    assert equal ($CRATES | get crate) [church-clock church-stm church-schedule church-saga church-seal church-resilience]
    assert ("riscv32imac-unknown-none-elf" in $TARGETS)
    assert equal ($CRATES | where not needs_atomics | get crate) [church-clock church-saga church-seal] $"those also built for ($NO_ATOMICS)"
    assert equal (build_args church-seal [--no-default-features] thumbv7em-none-eabihf) [clippy -p church-seal --no-default-features --target thumbv7em-none-eabihf -- -D warnings]
}

def "test deps_update: commit message is a dated chore deps" [] {
    assert equal (commit_message "2026-01-02") "chore(deps): nightly cargo update 2026-01-02"
}

def "test deps_update: only existing lockfiles are touched" [] {
    let root = ($env.CURRENT_FILE | path dirname | path join ".." "..")
    cd $root
    assert equal (present ["Cargo.lock" "no/such/Cargo.lock"]) ["Cargo.lock"]
    # An ignored lockfile (some repos ignore fuzz/Cargo.lock) is not staged.
    assert equal (present ["Cargo.toml" "scripts/project.nu"] ["scripts/project.nu"]) ["Cargo.toml"]
}

def "test deps_update: a raised requirement is a release, formatting is not" [] {
    let before = "[package]\nname = \"x\"\nversion = \"0.1.0\"\n\n[dependencies]\na = \"1.0\"\nb = { version = \"0.3\", optional = true }\n" | from toml
    let reordered = "[package]\nversion = \"0.1.0\"\nname = \"x\"\n[dependencies]\nb = { optional = true, version = \"0.3\" }\na = \"1.0\"\n" | from toml
    assert not (pins_changed $before $reordered)
    assert (pins_changed $before ($before | upsert dependencies.a "1.0.5"))
    assert (pins_changed $before ($before | upsert dependencies.b.version "0.3.2"))
}

def "test deps_update: dev and target requirements count" [] {
    let base = {package: {name: x}, dev-dependencies: {c: "2"}, target: {"cfg(unix)": {dependencies: {d: "0.1"}}}}
    assert equal (pins $base) {"dev-dependencies c": "2", "cfg(unix) dependencies d": "0.1"}
    assert (pins_changed $base ($base | upsert target."cfg(unix)".dependencies.d "0.2"))
    assert not (pins_changed $base $base)
}

def "test deps_update: the next patch version" [] {
    assert equal (next_patch "0.4.7") "0.4.8"
    assert equal (next_patch "1.2.9") "1.2.10"
    assert equal (next_patch "1.0.0-rc.1") "1.0.0"
    assert equal (upgrade_message "2026-01-02") "chore(deps): upgrade dependencies 2026-01-02"
}

def "test deps_update: workspace requirements count" [] {
    let ws = {workspace: {dependencies: {a: "1", b: {version: "0.2"}}}}
    assert equal (pins $ws) {"workspace a": "1", "workspace b": "0.2"}
    assert (pins_changed $ws ($ws | upsert workspace.dependencies.b.version "0.3"))
}

def "test publish_crate: a re-release counts as success" [] {
    assert (already_published "error: crate version `0.1.0` is already uploaded")
    assert (already_published "error: crate kv@0.1.0 already exists on crates.io index")
    assert not (already_published "error: failed to verify package tarball")
}

def "test apt: nothing to install runs nothing" [] {
    assert equal (commands [] false) []
}

def "test apt: update then install, with sudo unless root" [] {
    let c = commands [libxkbcommon-dev] false
    assert equal ($c | length) 2
    assert equal ($c.0 | first 2) [sudo apt-get]
    assert ($c.0 | any {|a| $a == update })
    assert equal ($c.1 | last) libxkbcommon-dev
    assert equal ((commands [x] true).0.0) apt-get
}

def "test publish_crate: one -p per crate, in order" [] {
    assert equal (package_args [core app]) [-p core -p app]
    assert equal (package_args []) []
}



const PR = {number: 7, author: {login: "app/dependabot"}, headRefOid: "abc", state: "OPEN"}

def "test auto_merge: a green dependabot pr is merged, majors included" [] {
    assert (decide ($PR | insert title "ci(deps): bump softprops/action-gh-release from 2 to 3") "abc").merge
}

def "test auto_merge: others, closed prs and moved branches are left" [] {
    assert not (decide ($PR | update author {login: "sorinirimies"}) "abc").merge
    assert not (decide ($PR | update state "MERGED") "abc").merge
    assert not (decide $PR "def").merge
}

def "test auto_merge: the sweep needs every check passed" [] {
    assert (checks_green [{conclusion: "SUCCESS"} {conclusion: "SKIPPED"} {state: "SUCCESS"}])
    assert not (checks_green [{conclusion: "SUCCESS"} {conclusion: "FAILURE"}])
    assert not (checks_green [{conclusion: "SUCCESS"} {status: "IN_PROGRESS", conclusion: ""}])
    assert not (checks_green [])
}

def "test auto_merge: the sweep merges green prs, rebases conflicts and waits otherwise" [] {
    let pr = $PR | insert mergeable "MERGEABLE" | insert statusCheckRollup [{conclusion: "SUCCESS"}]
    assert equal (sweep_action $pr) "merge"
    assert equal (sweep_action ($pr | update mergeable "CONFLICTING")) "rebase"
    assert equal (sweep_action ($pr | update statusCheckRollup [{conclusion: "FAILURE"}])) "wait"
    assert equal (sweep_action ($pr | update author {login: "someone"})) "wait"
}

def "test gitea_release: payload carries tag, title and notes" [] {
    assert equal (release_payload "v1.2.3" "KV" "notes") { tag_name: "v1.2.3", name: "KV v1.2.3", body: "notes" }
}

def "test actions_update: finds every action and major" [] {
    let text = "steps:\n  - uses: actions/checkout@v4\n  - uses: Swatinem/rust-cache@v2\n  - uses: hustcer/setup-nu@v3\n"
    assert equal (uses $text | get repo) ["actions/checkout" "Swatinem/rust-cache" "hustcer/setup-nu"]
    assert equal (uses $text | get major) [4 2 3]
}

def "test actions_update: major of a release tag" [] {
    assert equal (major_of "v5.2.0") 5
    assert equal (major_of "v12") 12
    assert equal (major_of "release-1") null
}

def "test actions_update: bumps older majors only" [] {
    let text = "- uses: Swatinem/rust-cache@v2\n- uses: hustcer/setup-nu@v3\n- uses: foo/bar@v9\n"
    let out = bump $text { "Swatinem/rust-cache": 3, "hustcer/setup-nu": 3, "foo/bar": 1 }
    assert ($out | str contains "Swatinem/rust-cache@v3")
    assert ($out | str contains "hustcer/setup-nu@v3")
    assert ($out | str contains "foo/bar@v9")
}

def "test actions_update: pinned actions never move" [] {
    let text = "- uses: actions/checkout@v4\n"
    assert equal (bump $text { "actions/checkout": 6 }) $text
    assert ("actions/upload-artifact" in $PINNED)
}

def "test actions_update: v1 does not touch v10" [] {
    let out = bump "- uses: a/b@v1\n- uses: a/b@v10\n" { "a/b": 2 }
    assert equal $out "- uses: a/b@v2\n- uses: a/b@v10\n"
}

const LOCK = '[[package]]
name = "syn"
version = "1.0.109"

[[package]]
name = "syn"
version = "2.0.100"

[[package]]
name = "wasi"
version = "0.11.0+wasi-snapshot-preview1"
'

def "test deps_update: lock_versions keeps the highest version and drops build metadata" [] {
    assert equal (lock_versions $LOCK) {"syn@1": "1.0.109", "syn@2": "2.0.100", "wasi@0.11": "0.11.0"}
}

def "test deps_update: series groups semver-compatible versions" [] {
    assert equal (["1.4.2" "0.53.5" "0.0.3" "2.0.0-rc.1" "0.11.0+wasi"] | each {|v| series $v }) ["1" "0.53" "0.0.3" "2" "0.11"]
}

# windows-targets 0.53 left flashkraft's lock and 0.52 stayed: no downgrade.
def "test deps_update: a series that drops out is no downgrade" [] {
    let before = lock_versions '[[package]]
name = "w"
version = "0.52.6"

[[package]]
name = "w"
version = "0.53.5"
'
    let after = lock_versions '[[package]]
name = "w"
version = "0.52.6"
'
    assert equal (downgrades $before $after) []
    let yanked = lock_versions '[[package]]
name = "w"
version = "0.53.4"
'
    assert equal (downgrades $before $yanked) ["w@0.53 0.53.5 -> 0.53.4"]
}

def "test deps_update: downgrades lists lowered packages only" [] {
    let before = {syn: "2.0.100", serde: "1.0.200", gone: "1.0.0"}
    let after = {syn: "2.0.101", serde: "1.0.199", new: "0.1.0"}
    assert equal (downgrades $before $after) ["serde 1.0.200 -> 1.0.199"]
}

def "test deps_update: a crate kept at two versions is no downgrade" [] {
    let lock = lock_versions $LOCK
    assert equal (downgrades $lock $lock) []
}

def "test extra_checks: features exist only when declared" [] {
    assert (has_features {features: {serde: []}})
    assert not (has_features {features: {}})
    assert not (has_features {package: {name: x}})
}

def "test extra_checks: semver skips an unpublished crate only" [] {
    assert ((semver_skip 404) | str contains "not published")
    assert equal (semver_skip 200) null
}

def "test size_budget: a slim release profile has no problems" [] {
    let slim = {profile: {release: {lto: true, codegen-units: 1, strip: true, opt-level: "s"}}}
    assert equal (profile_problems $slim) []
    assert equal (profile_problems {profile: {release: {lto: "fat", codegen-units: 1, strip: "symbols", opt-level: "z"}}}) []
}

def "test size_budget: each missing or weak setting is named" [] {
    let p = (profile_problems {profile: {release: {lto: false, codegen-units: 16}}})
    assert equal ($p | length) 4
    assert ($p | any {|l| $l | str contains "lto" })
    assert ($p | any {|l| $l | str contains "strip" })
    assert equal (profile_problems {package: {name: x}} | length) 4
}

def "test size_budget: a per-binary budget beats the default" [] {
    assert equal (budget_kb "a" {default: 100, a: 500}) 500
    assert equal (budget_kb "b" {default: 100, a: 500}) 100
}

def "test size_budget: over means strictly more KiB than the budget" [] {
    let r = (verdicts [{bin: "a", bytes: 102400} {bin: "b", bytes: 102401}] {default: 100})
    assert equal ($r | get over) [false true]
    assert equal ($r | get kb) [100 101]
}

def "test lint_audit: finds outer and inner allow attributes, with their line" [] {
    let src = "fn a() {}\n#[allow(dead_code, reason = \"x\")]\nfn b() {}\n    #![allow(unused)]\n#[expect(dead_code)]\n"
    assert equal (allows_in $src | get line) [2 4]
    assert equal (allows_in $src | first | get text) '#[allow(dead_code, reason = "x")]'
}

def "test lint_audit: keep-allow lines and other attributes are left alone" [] {
    assert equal (allows_in "#[allow(unused)] // keep-allow\n#[derive(Debug)]\n// #[allow(x)] in prose\nlet allow = 1;\n") []
}

def "test lint_audit: fix turns allow into expect and keeps the layout" [] {
    let src = "#[allow(dead_code)]\nfn a() {}\n  #![allow(unused)]\n#[allow(x)] // keep-allow\n"
    assert equal (to_expect $src) "#[expect(dead_code)]\nfn a() {}\n  #![expect(unused)]\n#[allow(x)] // keep-allow\n"
    assert equal (to_expect "fn a() {}") "fn a() {}"
}

def main [] { run-tests }

def "test integration_coverage: a crate no test names is reported, one that is used is not" [] {
    let sources = ["use church_stm::TVar;" "church_actor::Node::new(); church_seal::Channel::new()"]
    assert equal (uncovered [church-stm church-actor church-seal church-sim] $sources) [church-sim]
    assert equal (uncovered [church-stm] []) [church-stm]
    # a name that only starts like another crate's is not that crate's
    assert equal (uncovered [church-stm] ["church_stm_extras::x()"]) [church-stm]
    # the bare word is not a use of it: a comment, a string
    assert equal (uncovered [church-clock] ["// church_clock is nice"]) [church-clock]
}

def "test integration_coverage: the report counts the files each crate is in" [] {
    let files = {"a.rs": "church_stm::x(); church_stm::y()" "b.rs": "church_stm::z() church_actor::w()"}
    assert equal (appearances [church-stm church-actor church-sim] $files) [{crate: church-stm files: 2} {crate: church-actor files: 1} {crate: church-sim files: 0}]
}

def "test integration_coverage: every published crate is in the integration tests today" [] {
    let sources = (glob crates/church-integration/tests/*.rs | each {|f| open --raw $f })
    assert equal (uncovered $PUBLISH $sources) []
}

def "test deps_update: an unattended release only when nothing but dependency bumps came since the last one" [] {
    assert (only_dependency_commits [])
    assert (only_dependency_commits ["chore(deps): bump toml from 0.9 to 1.2" "ci(deps): bump softprops/action-gh-release from 2 to 3" "chore(deps): nightly cargo update 2026-12-10" "chore: bump version to 0.8.0"])
    assert (not (only_dependency_commits ["chore(deps): bump toml" "feat(church-actor): monitors"]))
    assert (not (only_dependency_commits ["fix: a bug"]))
    assert (not (only_dependency_commits ["test: more"]))
    # a bump that only looks like one
    assert (not (only_dependency_commits ["feat: chore(deps) in the middle"]))
}

def "test deps_update: the vet record is a directory the nightly stages with the lockfiles" [] {
    assert equal $VET "supply-chain"
    assert ($VET | path exists)
}
