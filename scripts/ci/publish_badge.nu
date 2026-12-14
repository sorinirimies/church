#!/usr/bin/env nu
# Commit a badge json file to the `badges` branch (created as an orphan if missing).
#   nu scripts/ci/publish_badge.nu <file.json>
def main [file: string] {
    let src = ($file | path expand)
    git config user.name "github-actions[bot]"
    git config user.email "41898282+github-actions[bot]@users.noreply.github.com"
    let exists = (git ls-remote --exit-code --heads origin badges | complete | get exit_code) == 0
    if $exists {
        git fetch origin badges
        git checkout badges
    } else {
        git checkout --orphan badges
        git rm -rf . | ignore
    }
    cp $src downloads.json
    git add downloads.json
    if (git diff --cached --quiet | complete | get exit_code) != 0 {
        git commit -m "chore: update downloads badge"
        git push origin badges
    }
}
