#!/usr/bin/env nu
use std/assert
use runner.nu *
use ../ci/verus.nu [window_body make_proof]

const SIG = 'fn window_has_room(floor: u64, seq: u64, stored: usize, window: usize) -> bool {'

def "test production body is inserted unchanged" [] {
    let source = $"($SIG)\n    seq == floor + 1 || stored < window\n}"
    let body = (window_body $source)
    assert equal $body "\n    seq == floor + 1 || stored < window"
    assert equal (make_proof $source "before /* PRODUCTION_BODY */ after") $"before ($body) after"
}

def "test changed or duplicate signatures fail closed" [] {
    assert (try { window_body "fn changed() {}"; false } catch { true })
    assert (try { window_body $"($SIG) true\n} ($SIG) false\n}"; false } catch { true })
}

def "test nested missing or empty bodies fail closed" [] {
    assert (try { window_body $"($SIG) if true { true } else { false }\n}"; false } catch { true })
    assert (try { window_body $"($SIG) true"; false } catch { true })
    assert (try { window_body $"($SIG)\n}"; false } catch { true })
    assert (try { window_body $"($SIG) true // comment\n}"; false } catch { true })
}

def "test missing or duplicate markers fail closed" [] {
    let source = $"($SIG) true\n}"
    assert (try { make_proof $source "missing"; false } catch { true })
    assert (try { make_proof $source "/* PRODUCTION_BODY */ /* PRODUCTION_BODY */"; false } catch { true })
}

def main [] { run-tests }
