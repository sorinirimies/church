#!/usr/bin/env nu
# ──────────────────────────────────────────────────────────────────────────────
# Church — Nightly dependency update helpers (used by deps-update.yml)
# ──────────────────────────────────────────────────────────────────────────────
#   nu scripts/ci/deps_update.nu sync               reset to origin/main (scheduled runs start stale)
#   nu scripts/ci/deps_update.nu update             cargo update here and in fuzz/; fails on a downgrade
#   nu scripts/ci/deps_update.nu changed            prints changed=true|false (→ $GITHUB_OUTPUT)
#   nu scripts/ci/deps_update.nu commit <bot> <mail> commit the lockfiles, push to main
#   nu scripts/ci/deps_update.nu upgrade            cargo upgrade (compatible pins) + update
#   nu scripts/ci/deps_update.nu release <bot> <mail> commit, bump the patch, push, release
#
# With AUTO_RELEASE (scripts/project.nu) the GitHub nightly upgrades the
# requirements and ships a changed one as a patch release; a lockfile-only change
# is committed and nothing is released. A library's users only see its
# requirements, never its lockfile, so a library sets it.
# ──────────────────────────────────────────────────────────────────────────────

use ../bump_version.nu [compare_versions]
use ../version.nu [cargo_version]
use ../project.nu [AUTO_RELEASE]

export const LOCKFILES = ["Cargo.lock" "fuzz/Cargo.lock"]

# What `cargo vet` records (when the repository uses it): refreshed with the lockfile, committed with it.
export const VET = "supply-chain"

# A version's semver-compatible series: 1.4.2 → 1, 0.53.5 → 0.53, 0.0.3 → 0.0.3.
export def series [version: string]: nothing -> string {
    let p = $version | split row "+" | first | split row "-" | first | split row "."
    if $p.0 != "0" { $p.0 } else if ($p | get -o 1) != "0" { $"0.($p.1)" } else { $p | str join "." }
}

# Each package series' highest locked version, keyed `name@series` (a lockfile
# can hold several series of a crate), without build metadata (`+wasi-…`), which
# does not order versions. A series that drops out (its last dependent moved on)
# is then no downgrade.
export def lock_versions [lock: string]: nothing -> record {
    $lock | from toml | get package
    | each {|p| let v = $p.version | split row "+" | first; {key: $"($p.name)@(series $v)", v: $v} }
    | group-by key | transpose key rows
    | reduce -f {} {|p, acc|
        let top = $p.rows.v | reduce {|v, m| if (compare_versions $v $m) > 0 { $v } else { $m } }
        $acc | insert $p.key $top
    }
}

# Package series whose highest locked version went down: a stale registry cache
# or a yanked release can do that, and the build still passes.
export def downgrades [before: record, after: record]: nothing -> list<string> {
    $after | transpose name version
    | where {|p| ($before | get -o $p.name) != null and (compare_versions $p.version ($before | get $p.name)) < 0 }
    | each {|p| $"($p.name) ($before | get $p.name) -> ($p.version)" }
}

# The lockfiles to commit: those in this checkout (fuzz/ is optional) that git does
# not ignore (`git add` refuses an ignored file).
export def present [files: list<string>, ignored: list<string> = []] {
    $files | where {|f| ($f | path exists) and $f not-in $ignored }
}

# Of `files`, those a .gitignore excludes.
def ignored [files: list<string>]: nothing -> list<string> {
    ^git check-ignore ...$files | complete | get stdout | lines
}

export def commit_message [date: string] {
    $"chore\(deps\): nightly cargo update ($date)"
}

const KINDS = ["dependencies" "dev-dependencies" "build-dependencies"]

# Every dependency requirement of a parsed Cargo.toml, as `kind name` → version
# (`target.<cfg>.<kind>` and `workspace.dependencies` included). Formatting and
# key order don't matter.
export def pins [cargo: record]: nothing -> record {
    let tables = ($KINDS | each {|k| {prefix: $k, deps: ($cargo | get -o $k | default {})} })
        | append {prefix: "workspace", deps: ($cargo | get -o workspace.dependencies | default {})}
        | append ($cargo | get -o target | default {} | transpose cfg t | each {|row|
            $KINDS | each {|k| {prefix: $"($row.cfg) ($k)", deps: ($row.t | get -o $k | default {})} }
        } | flatten)
    $tables | each {|t|
        $t.deps | transpose name spec | each {|d|
            let v = if ($d.spec | describe) == "string" { $d.spec } else { $d.spec | get -o version | default "" }
            {key: $"($t.prefix) ($d.name)", value: $v}
        }
    } | flatten | reduce --fold {} {|it, acc| $acc | insert $it.key $it.value }
}

# Did a dependency requirement change between two parsed Cargo.toml files?
export def pins_changed [before: record, after: record]: nothing -> bool {
    (pins $before) != (pins $after)
}

# The next patch version: 0.4.7 → 0.4.8 (a pre-release ships as its release: 1.0.0-rc.1 → 1.0.0).
export def next_patch [version: string]: nothing -> string {
    let core = ($version | split row "-" | first | split row "." | each { into int })
    if ($version | str contains "-") { $core | str join "." } else { [$core.0 $core.1 ($core.2 + 1)] | str join "." }
}

# Whether a patch release may be made unattended from the commits since the last tag (their subjects): only if every one is a dependency bump or the version
# bump of a release. Anything else (a feature, a fix, a refactor) is work that needs a person to choose the version: the nightly then commits the upgrade and
# leaves the release to `just release-all`. Without this a nightly raising one requirement would publish unreleased, perhaps breaking, work as a patch.
export def only_dependency_commits [subjects: list<string>]: nothing -> bool {
    $subjects | all {|s|
        ($s | str starts-with "chore(deps)") or ($s | str starts-with "ci(deps)") or ($s | str starts-with "chore: bump version")
    }
}

export def upgrade_message [date: string] {
    $"chore\(deps\): upgrade dependencies ($date)"
}

def today [] { date now | date to-timezone UTC | format date "%Y-%m-%d" }

# A manifest as committed, parsed.
def committed [manifest: string] { ^git show $"HEAD:($manifest)" | from toml }

# The workspace's manifests, relative: the root and every member.
def manifests []: nothing -> list<string> {
    let m = ^cargo metadata --no-deps --format-version 1 | from json
    $m.packages.manifest_path | each {|p| $p | path relative-to $m.workspace_root } | prepend Cargo.toml | uniq
}

def "main sync" [] {
    ^git fetch origin main
    ^git checkout -B main origin/main
    ^git reset --hard origin/main
    ^git log -1 --oneline
}

# cargo update in `dir`, failing if it lowered any package's version.
def update_in [dir: string] {
    let lock = $dir | path join "Cargo.lock"
    let before = if ($lock | path exists) { lock_versions (open --raw $lock | decode utf-8) } else { {} }
    do { cd $dir; ^cargo update }
    let down = downgrades $before (lock_versions (open --raw $lock | decode utf-8))
    if ($down | is-not-empty) { error make {msg: $"cargo update downgraded: ($down | str join ', ')"} }
}

def "main update" [] {
    update_in "."
    if ("fuzz/Cargo.toml" | path exists) { update_in "fuzz" }
    refresh_vet
}

# Keep the record of what was reviewed in step with what is locked: a bump brings versions nobody has reviewed, and `cargo vet` reports them (it never blocks a merge:
# see security.yml). The new ones are written as exemptions, "not reviewed", which is what they are. Only where the repository uses cargo vet and the tool is there.
def refresh_vet [] {
    if not ($VET | path exists) { return }
    if (which cargo-vet | is-empty) {
        print -e "supply-chain/ is there but cargo-vet is not installed: the exemptions are not refreshed"
        return
    }
    do { ^cargo vet regenerate imports } | complete | ignore
    ^cargo vet regenerate exemptions
}

# What to stage for a commit of the update: the lockfiles, and what cargo vet records.
def staged [] {
    let vet = if ($VET | path exists) { [$VET] } else { [] }
    (present $LOCKFILES (ignored $LOCKFILES)) ++ $vet
}

# The subjects of the commits since the last tag (all of them when there is none).
def commits_since_tag []: nothing -> list<string> {
    let tag = (do { ^git describe --tags --abbrev=0 } | complete)
    let range = if $tag.exit_code == 0 { $"($tag.stdout | str trim)..HEAD" } else { "HEAD" }
    ^git log --format=%s $range | lines
}

def "main changed" [] {
    let files = (present $LOCKFILES) ++ (if ($VET | path exists) { [$VET] } else { [] })
    let r = do { ^git diff --quiet -- ...$files } | complete
    let raised = (manifests | any {|m| pins_changed (committed $m) (open $m) })
    let releasable = only_dependency_commits (commits_since_tag)
    if $raised and $AUTO_RELEASE and not $releasable {
        print -e "requirements were raised, but main has work since the last release that is not a dependency bump: committed without a release"
    }
    let release = $AUTO_RELEASE and $raised and $releasable
    let changed = $raised or $r.exit_code != 0
    # stdout is $GITHUB_OUTPUT: key=value lines only; the human part goes to stderr.
    if $changed { print -e (^git diff --stat) }
    print $"changed=($changed)"
    print $"release=($release)"
}

def "main commit" [bot: string, email: string] {
    ^git config user.name $bot
    ^git config user.email $email
    # the manifests too: they only differ when the requirements were raised and no release was made for it
    ^git add ...(manifests) ...(staged)
    let raised = (manifests | any {|m| pins_changed (committed $m) (open $m) })
    let date = (date now | date to-timezone UTC | format date "%Y-%m-%d")
    ^git commit -m (if $raised { upgrade_message $date } else { commit_message $date })
    ^git push origin HEAD:main
}

# Raise the compatible requirements in the manifests (cargo-edit), then the lockfiles.
def "main upgrade" [] {
    ^cargo upgrade
    main update
}

# Commit the upgraded requirements, bump the patch version (changelog, tag) and push.
# The tag push starts release.yml only when it was made with a PAT (GH_PAT, so
# HAS_PAT=true); a GITHUB_TOKEN push starts no workflow, so then it is dispatched.
def "main release" [bot: string, email: string] {
    ^git config user.name $bot
    ^git config user.email $email
    ^git add ...(manifests) ...(staged)
    ^git commit -m (upgrade_message (today))
    let next = next_patch (cargo_version (open Cargo.toml))
    ^nu scripts/bump_version.nu $next --yes --skip-checks
    ^git push --follow-tags origin HEAD:main
    if ($env.HAS_PAT? | default "false") != "true" {
        ^gh workflow run release.yml --ref main -f $"tag=v($next)"
    }
    print $"released=v($next)"
}

def main [] { print "usage: nu scripts/ci/deps_update.nu (sync | update | upgrade | changed | commit <bot> <email> | release <bot> <email>)" }
