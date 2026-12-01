#!/usr/bin/env python3
"""ENC-1761 / chart-fill SPEC D-f: "No node reads the wall clock, in live or in fill."

Gate: no node source (src/nodes/, include/krn/nodes/) names a clock or a timed
wait. Comments and string literals are stripped first, so prose that explains
the rule ("the wall clock used to ...") does not trip it; code does.

Scope: the node directories only, as the ticket asks. A node that calls a
helper elsewhere which reads the clock is not caught here; review covers that.

Exit 0 pass, 1 violation, 2 could not run (no node sources found — a gate that
scans nothing must not pass). `--selftest` runs the matcher against inputs that
violate it and inputs that must not, and needs no source tree.

Usage: check_no_wall_clock.py <repo-root>
       check_no_wall_clock.py --selftest
"""
import os
import re
import sys

SCAN_DIRS = ("src/nodes", "include/krn/nodes")
EXTS = (".cpp", ".hpp", ".h", ".cc")

FORBIDDEN = [
    (re.compile(r"\bsystem_clock\b"), "std::chrono::system_clock"),
    (re.compile(r"\bsteady_clock\b"), "std::chrono::steady_clock"),
    (re.compile(r"\bhigh_resolution_clock\b"), "std::chrono::high_resolution_clock"),
    (re.compile(r"\butc_clock\b|\btai_clock\b|\bgps_clock\b|\bfile_clock\b"), "a std::chrono clock"),
    (re.compile(r"\bwait_for\s*\("), "a timed wait (wait_for)"),
    (re.compile(r"\bwait_until\s*\("), "a timed wait (wait_until)"),
    (re.compile(r"\btry_lock_for\s*\(|\btry_lock_until\s*\("), "a timed lock"),
    (re.compile(r"\bsleep_for\s*\(|\bsleep_until\s*\("), "a sleep"),
    (re.compile(r"\b(steady|system|deadline|high_resolution|basic_waitable|basic_deadline)_timer\b"), "an asio timer"),
    (re.compile(r"\b(microsec|second)_clock\b|\bposix_time\s*::\s*\w*clock"), "a boost clock"),
    (re.compile(r"\bclock_gettime\s*\(|\bgettimeofday\s*\(|\btimespec_get\s*\("), "a C clock call"),
    # time(...) / clock() — bare, std:: or :: qualified; not a member (x.time()).
    (re.compile(r"(?:^|[^\w.>:]|\bstd::|(?:^|[^\w])::)time\s*\(\s*(nullptr|NULL|0|&\w+)?\s*\)"), "a C clock call (time)"),
    (re.compile(r"(?:^|[^\w.>:]|\bstd::|(?:^|[^\w])::)clock\s*\(\s*\)"), "a C clock call (clock)"),
]

_STRIP = re.compile(
    r'//[^\n]*'                      # line comment
    r'|/\*.*?\*/'                    # block comment
    r'|"(?:\\.|[^"\\\n])*"'          # string literal
    # char literal; not a C++14 digit separator (1'000'000), which follows a
    # digit or hex letter and would otherwise swallow code up to the next '.
    r"|(?<![0-9A-Fa-f])'(?:\\.|[^'\\\n])'",
    re.S)


def strip(src):
    # Keep newlines so reported line numbers stay right.
    return _STRIP.sub(lambda m: "\n" * m.group(0).count("\n"), src)


def violations(src):
    out = []
    code = strip(src)
    for n, line in enumerate(code.split("\n"), 1):
        for rx, what in FORBIDDEN:
            if rx.search(line):
                out.append((n, what, line.strip()))
    return out


def selftest():
    bad = [
        "auto t = std::chrono::system_clock::now();",
        "auto t = std::chrono::steady_clock::now();",
        "cv.wait_for(lk, period, pred);",
        "cv.wait_until(lk, target);",
        "std::this_thread::sleep_for(1ms);",
        "boost::asio::steady_timer t(ioc);",
        "auto t = time(nullptr);",
        "auto t = std::time(nullptr);",
        "auto t = ::time(nullptr);",
        "auto c = std::clock();",
        "auto t = boost::posix_time::microsec_clock::universal_time();",
        "asio::high_resolution_timer t(ioc);",
        "constexpr long k = 1'000'000'000; sleep_for(d); char c='x';",
    ]
    good = [
        "// the system_clock used to drive this; cv.wait_for(lk) was here",
        "/* steady_clock */ int x = 0;",
        'log("wait_until( is gone");',
        "std::int64_t eventTimeNs = sv.eventTimeNs;",
        "int lifetime(int); x.time(); runtime(0);",
        "auto c = a.clock(); auto d = p->clock(); auto e = Foo::time();",
        "char q = '\\''; constexpr long k = 1'000'000;",
    ]
    ok = True
    for s in bad:
        if not violations(s):
            print("SELFTEST FAIL: not caught: " + s)
            ok = False
    for s in good:
        v = violations(s)
        if v:
            print("SELFTEST FAIL: false positive: " + s + " -> " + str(v))
            ok = False
    print("selftest: " + ("ok" if ok else "FAILED"))
    return 0 if ok else 1


def main(argv):
    if len(argv) == 2 and argv[1] == "--selftest":
        return selftest()
    if len(argv) != 2:
        print(__doc__)
        return 2
    root = argv[1]
    files = []
    for d in SCAN_DIRS:
        p = os.path.join(root, d)
        if not os.path.isdir(p):
            print("check_no_wall_clock: missing directory " + p)
            return 2
        for dirpath, _, names in os.walk(p):
            for name in sorted(names):
                if name.endswith(EXTS):
                    files.append(os.path.join(dirpath, name))
    if not files:
        print("check_no_wall_clock: scanned nothing under " + root)
        return 2
    bad = 0
    for f in sorted(files):
        with open(f, encoding="utf-8") as fh:
            for n, what, line in violations(fh.read()):
                print("%s:%d: %s: %s" % (os.path.relpath(f, root), n, what, line))
                bad += 1
    if bad:
        print("check_no_wall_clock: %d violation(s) in %d files scanned "
              "(chart-fill SPEC D-f: no node reads the wall clock)" % (bad, len(files)))
        return 1
    print("check_no_wall_clock: ok, %d node sources scanned" % len(files))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
