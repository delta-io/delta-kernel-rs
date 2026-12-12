#!/usr/bin/env python3
"""Aggregates a samply (Firefox Profiler format) profile into per-function times.

Reads the .json.gz samply writes with `samply record --save-only -o <file>.json.gz` and
prints the top functions by self time and by inclusive (stack) time, with source file names
when available. With `--collapsed <out>` also writes folded stacks for
`inferno-flamegraph`.

Frames of the profiled binary are post-symbolicated with `atos` from its symbol and line
tables (build the bench with `CARGO_PROFILE_BENCH_DEBUG=line-tables-only` for file:line).
System libraries cannot go through atos; their frames print as `library+0xoffset`. Open the
profile in the Firefox Profiler (https://profiler.firefox.com) for a ready-made view.
"""

import argparse
import gzip
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path


def load(path):
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt") as f:
        return json.load(f)


def leaf_name(symbol):
    """Extracts the leaf function name from a Rust v0 mangled symbol.

    Full v0 demangling is overkill for attribution: the atos file:line carries the
    module context, so only the trailing identifier is needed. Scans for decimal-length
    prefixed identifiers (v0 encodes lengths in decimal, with '_' only when the next
    character would be ambiguous); crate tags, integer literals, and disambiguator
    hashes are filtered.
    """
    if not symbol.startswith("_R"):
        return symbol
    # Crate sections ("Cs<hash>_<crate>") are skipped whole, including the crate name
    # that follows the hash: neither is a function name. Spans are merged so the scan
    # can jump over them in O(1) (symbols can be thousands of characters long).
    spans = []
    for m in re.finditer(r"C[a-z]?[0-9a-zA-Z]{4,}_", symbol):
        a, b = m.span()
        m2 = re.match(r"([0-9]+)_?", symbol[b:])
        if m2:
            length = int(m2.group(1))
            name_len = len(m2.group(0))
            if length > 0 and b + name_len + length <= len(symbol):
                b += name_len + length  # skip the crate name whole
        spans.append((a, b))
    spans.sort()
    merged = []
    for a, b in spans:
        if merged and a <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], b))
        else:
            merged.append((a, b))
    next_span = 0
    best = None
    i, n = 0, len(symbol)
    while i < n:
        if next_span < len(merged) and i >= merged[next_span][0]:
            i = merged[next_span][1]
            next_span += 1
            continue
        if not symbol[i].isdigit():
            i += 1
            continue
        j = i
        while j < n and symbol[j].isdigit():
            j += 1
        if j < n and symbol[j] == "_":  # ambiguity escape before a digit
            j += 1
        if i > 0 and symbol[i - 1] == "B":
            i = j  # backreference ("B<hex>_"), not an identifier length
            continue
        try:
            length = int(symbol[i:j].rstrip("_"), 10)
        except ValueError:
            i += 1
            continue
        if length <= 0 or j + length > n:
            i += 1
            continue
        name = symbol[j:j + length]
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            i = j + length
            continue
        if re.fullmatch(r"h[0-9a-f]+", name):
            i = j + length  # integer literal section: skip its body
            continue
        if len(name) >= 12 and re.fullmatch(r"[0-9a-zA-Z]+", name):
            i = j + length  # disambiguator-style hash
            continue
        best = name
        i = j + length
    return best or symbol


TEXT_VMADDR = 0x100000000  # static __TEXT vmaddr of a macOS arm64 executable


def _atos_batch(binary, load_addr, addrs):
    """atos <binary>: returns {addr: 'name' or 'name [file:line]'} for the given vmaddrs.

    Batches are large: atos pays a multi-second binary+DWARF load per invocation, so
    thousands of addresses per call keep the total in seconds.
    """
    out = {}
    chunk = 4000
    for i in range(0, len(addrs), chunk):
        batch = addrs[i:i + chunk]
        try:
            proc = subprocess.run(
                ["atos", "-o", str(binary), "-l", hex(load_addr)]
                + [hex(a) for a in batch],
                capture_output=True, text=True, timeout=600,
            )
            lines = proc.stdout.strip().splitlines()
        except Exception as e:
            print(f"atos batch failed ({e})", flush=True)
            lines = []
        if len(lines) != len(batch):
            print(f"atos returned {len(lines)} lines for {len(batch)} addresses", flush=True)
        for a, line in zip(batch, lines):
            line = line.strip()
            # Strip suffixes anchored at the line end, innermost last: a trailing
            # "(file:line)", then "+ <offset>", then "(in library)". The binary name can
            # contain hex that looks like symbol content, so order matters.
            m = re.search(r"\(([^():]+):(\d+)\)\s*$", line)
            loc = ""
            if m:
                loc = f"{m.group(1)}:{m.group(2)}"
                line = line[: m.start()].strip()
            line = re.sub(r"\s*\+\s*[\da-fx]+\s*$", "", line).strip()
            line = re.sub(r"\s*\(in [^)]*\)\s*$", "", line).strip()
            name = leaf_name(line)
            out[a] = f"{name} [{loc}]" if loc else name
    return out


def binary_identity(lib, path):
    """A cache key that changes when the binary is rebuilt: the profile's code or breakpad id,
    else the path plus its modification time."""
    for field in ("codeId", "breakpadId"):
        if lib.get(field):
            return f"{field}:{lib[field]}"
    try:
        return f"{path}:{os.stat(path).st_mtime_ns}"
    except OSError:
        return f"{path}:unknown"


def load_symbol_cache(cache_path):
    """{binary identity: {address: symbol}}; anything else (e.g. an older flat cache) is
    dropped."""
    if not cache_path or not cache_path.exists():
        return {}
    try:
        cache = json.loads(cache_path.read_text())
    except ValueError:
        return {}
    if not isinstance(cache, dict):
        return {}
    return {ident: {int(a): sym for a, sym in entries.items()}
            for ident, entries in cache.items() if isinstance(entries, dict)}


def symbolicate(profile, cache_path=None):
    """Rewrites frame names in place using atos for the profiled binary.

    samply's --save-only profiles carry raw addresses for the main binary; atos resolves
    function names and file:line from its symbol table and line tables. Frames of system
    libraries keep their hex address, prefixed with the library name. Addresses are
    symbolicated once globally, then applied per thread (every thread has its own
    funcTable, so a per-thread pass would re-run atos hundreds of times).
    """
    libs = profile["libs"]
    by_name = {lib["name"]: lib for lib in libs}

    # Collect the unique (lib name, address) pairs across all threads.
    per_lib_addrs = {}
    thread_frames = []  # (thread, frame_lib list)
    for thread in profile["threads"]:
        ft = thread["funcTable"]
        rt = thread["resourceTable"]
        frames = thread["frameTable"]
        frame_lib = []
        for i in range(frames["length"]):
            f_idx = frames["func"][i]
            entry = None
            if f_idx is not None and 0 <= f_idx < ft["length"]:
                r = ft["resource"][f_idx]
                if r is not None and 0 <= r < rt["length"]:
                    lib_idx = rt["lib"][r]
                    if lib_idx is not None and 0 <= lib_idx < len(libs):
                        entry = (libs[lib_idx]["name"], frames["address"][i])
            frame_lib.append(entry)
            if entry is not None:
                per_lib_addrs.setdefault(entry[0], set()).add(entry[1])
        thread_frames.append((thread, frame_lib))

    # One atos pass per unique address of the profiled binary, with a cross-run cache keyed by
    # binary identity so a rebuild never reuses stale symbols.
    cache_path = Path(cache_path) if cache_path else None
    cache = load_symbol_cache(cache_path)
    resolved = {}  # profiled lib name -> {vmaddr: symbol}
    for lib_name, addrs in per_lib_addrs.items():
        lib = by_name.get(lib_name)
        path = lib and (lib.get("debugPath") or lib.get("path"))
        if not path or not lib_name.startswith("amt_planning"):
            continue  # only the profiled binary; system libs keep raw names
        known = cache.setdefault(binary_identity(lib, path), {})
        missing = sorted(a + TEXT_VMADDR for a in addrs if (a + TEXT_VMADDR) not in known)
        if missing:
            known.update(_atos_batch(path, TEXT_VMADDR, missing))
            if cache_path:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                cache_path.write_text(json.dumps(
                    {ident: {str(a): sym for a, sym in entries.items()}
                     for ident, entries in cache.items()}))
        resolved[lib_name] = known

    for thread, frame_lib in thread_frames:
        strings = thread_strings(thread)
        ft = thread["funcTable"]
        # func's string slot -> symbol. Unsymbolicated names are unique per func, so the
        # string-slot overwrite cannot collide between different funcs.
        new_strings = {}
        for i, entry in enumerate(frame_lib):
            slot = ft["name"][thread["frameTable"]["func"][i]]
            if entry is None:
                cur = strings[slot]
                if re.fullmatch(r"[0-9a-f]{4,}", cur) and slot not in new_strings:
                    new_strings[slot] = "<unresolved>"  # samply hex fragment
                continue
            lib_name, addr = entry
            if slot in new_strings:
                continue
            sym = resolved.get(lib_name, {}).get(addr + TEXT_VMADDR)
            if sym is None:
                sym = f"{lib_name}+0x{addr:x}"
            new_strings[slot] = sym
        for slot, sym in new_strings.items():
            strings[slot] = sym
        thread["stringArray"] = strings


def thread_strings(thread):
    if "stringTable" in thread:
        return thread["stringTable"]["array"]
    return thread["stringArray"]


def aggregate_thread(thread, interval_ms, want_collapsed=False):
    """Returns (self_ns_by_func_key, incl_ns_by_func_key, total_ns, collapsed_by_stack_str).

    Sample weights prefer `threadCPUDelta` (CPU time per sample, so idle threads contribute
    nothing), then `weight`, then `timeDeltas`, then the profile interval.

    Weights are aggregated per stack index first (samples repeat stacks heavily), then each
    distinct stack is walked once via its parent pointers, so the pass is O(distinct stacks
    x depth) instead of O(samples x depth).
    """
    strings = thread_strings(thread)
    func_table = thread["funcTable"]
    frame_table = thread["frameTable"]
    stack_table = thread["stackTable"]
    samples = thread["samples"]

    n_funcs = func_table["length"]
    func_name = [strings[i] for i in func_table["name"]]
    func_file = [
        strings[func_table["fileName"][i]]
        if func_table["fileName"][i] is not None and func_table["fileName"][i] >= 0
        else ""
        for i in range(n_funcs)
    ]
    func_line = [
        func_table["lineNumber"][i]
        if func_table["lineNumber"][i] is not None and func_table["lineNumber"][i] >= 0
        else None
        for i in range(n_funcs)
    ]

    def key(func_idx):
        name = func_name[func_idx]
        file = func_file[func_idx]
        line = func_line[func_idx]
        loc = f"{file}:{line}" if line is not None else file
        return f"{name} [{loc}]" if loc else name

    stack_frame = stack_table["frame"]
    stack_prefix = stack_table["prefix"]
    frame_func = frame_table["func"]
    stack_key = [key(frame_func[f]) for f in stack_frame]

    # 1) Aggregate sample weights per stack index.
    weight_by_stack = {}
    total_ns = 0.0
    length = samples["length"]
    stacks = samples["stack"]
    weights = samples.get("weight")
    deltas = samples.get("timeDeltas")
    cpu = samples.get("threadCPUDelta")
    for i in range(length):
        if cpu is not None:
            c = cpu[i]
            if c is None:
                continue
            ns = c * 1e3  # microseconds to nanoseconds
        elif weights is not None:
            ns = weights[i] * 1e6
        elif deltas is not None:
            ns = deltas[i] * 1e6
        else:
            ns = interval_ms * 1e6
        if ns <= 0:
            continue
        s = stacks[i]
        if s is None or s == -1:
            continue
        total_ns += ns
        weight_by_stack[s] = weight_by_stack.get(s, 0.0) + ns

    # 2) Walk each weighted stack once, root to leaf, via parent pointers.
    self_ns = {}
    incl_ns = {}
    collapsed = {}
    for s, ns in weight_by_stack.items():
        seen = set()
        cur = s
        first = True
        while cur != -1 and cur is not None:
            k = stack_key[cur]
            if k not in seen:
                seen.add(k)
                incl_ns[k] = incl_ns.get(k, 0.0) + ns
            if first:
                self_ns[k] = self_ns.get(k, 0.0) + ns
                first = False
            cur = stack_prefix[cur]
        if want_collapsed:
            frames = []
            cur = s
            while cur != -1 and cur is not None:
                frames.append(stack_key[cur])
                cur = stack_prefix[cur]
            frames.reverse()
            collapsed[";".join(frames)] = collapsed.get(";".join(frames), 0.0) + ns

    return self_ns, incl_ns, total_ns, collapsed


def top(entries, n, total_ns):
    rows = sorted(entries.items(), key=lambda kv: -kv[1])[:n]
    for name, ns in rows:
        print(f"{ns / 1e6:>12.1f} ms  {ns / total_ns * 100 if total_ns else 0:5.1f}%  {name}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("profile")
    ap.add_argument("--top", type=int, default=25)
    ap.add_argument("--collapsed")
    ap.add_argument("--thread", default=None, help="only threads whose name contains this")
    ap.add_argument("--min-percent", type=float, default=0.5,
                    help="drop frames below this inclusive percent from collapsed output")
    ap.add_argument("--no-symbolicate", action="store_true",
                    help="skip atos post-symbolication of the profiled binary's frames")
    ap.add_argument("--symbol-cache", default=None,
                    help="json file caching binary identity -> address -> symbol across runs")
    args = ap.parse_args()

    t0 = time.time()
    profile = load(args.profile)
    print(f"loaded in {time.time() - t0:.1f}s", flush=True)
    if not args.no_symbolicate:
        t0 = time.time()
        symbolicate(profile, cache_path=getattr(args, "symbol_cache", None))
        print(f"symbolicated in {time.time() - t0:.1f}s", flush=True)
    interval = profile["meta"].get("interval", 1.0)
    threads = profile["threads"]
    if args.thread:
        threads = [t for t in threads if args.thread in t.get("name", "")]

    all_self, all_incl = {}, {}
    grand_total = 0.0
    collapsed_out = {}
    for t in threads:
        name = t.get("name", "?")
        self_ns, incl_ns, total, collapsed = aggregate_thread(
            t, interval, want_collapsed=bool(args.collapsed))
        if total == 0:
            continue
        print(f"\n=== thread {name!r}: {total / 1e6:.0f} ms of samples ===")
        print(f"-- top {args.top} by SELF time --")
        top(self_ns, args.top, total)
        print(f"-- top {args.top} by INCLUSIVE time --")
        top(incl_ns, args.top, total)
        for k, v in self_ns.items():
            all_self[k] = all_self.get(k, 0.0) + v
        for k, v in incl_ns.items():
            all_incl[k] = all_incl.get(k, 0.0) + v
        for k, v in collapsed.items():
            collapsed_out[k] = collapsed_out.get(k, 0.0) + v
        grand_total += total

    print(f"\n=== ALL threads: {grand_total / 1e6:.0f} ms of samples ===")
    print(f"-- top {args.top} by SELF time --")
    top(all_self, args.top, grand_total)
    print(f"-- top {args.top} by INCLUSIVE time --")
    top(all_incl, args.top, grand_total)

    if args.collapsed:
        threshold = grand_total * args.min_percent / 100.0
        with open(args.collapsed, "w") as f:
            for stack, ns in sorted(collapsed_out.items(), key=lambda kv: -kv[1]):
                if ns >= threshold:
                    f.write(f"{stack} {ns / 1e6:.3f}\n")
        print(f"wrote {args.collapsed}")


if __name__ == "__main__":
    sys.exit(main())
