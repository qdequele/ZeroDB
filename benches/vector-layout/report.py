#!/usr/bin/env python3
"""Markdown tables from a vector-layout run: report.py <results.jsonl>."""
import json
import sys
from collections import defaultdict


def variant(r):
    page = f"{r['page_kib']} KiB" if r["page_kib"] else "OS page size"
    return f"{r['engine']} ({page})"


def main(path):
    rows = [json.loads(line) for line in open(path)]
    by = defaultdict(dict)
    for r in rows:
        if r["phase"] == "interval":  # steady.sh progress lines
            continue
        label = f" [{r['label']}]" if r.get("label") else ""
        if r.get("zipf"):
            label += f" [zipf {r['zipf']}]"
        k = (r["dims"], variant(r) + label, r["layout"])
        phase = r["phase"] if r["phase"] != "update" else f"update{r['batch']}"
        by[k][phase] = r

    keys = sorted({(d, v) for d, v, _ in by})
    mb = lambda b: f"{b / 2**20:,.0f}"

    print("## Disk space after the load\n")
    print("| Dims | Engine | Data MiB | Item layout MiB (data share) | Chunk layout MiB (data share) |")
    print("|---:|---|---:|---:|---:|")
    for d, v in keys:
        i, c = by.get((d, v, "item"), {}), by.get((d, v, "chunk"), {})
        if "load" not in i or "load" not in c:
            continue
        li, lc = i["load"], c["load"]
        share = lambda r: f"{100 * r['data_bytes'] / r['disk_bytes']:.0f} %"
        print(f"| {d} | {v} | {mb(li['data_bytes'])} | {mb(li['disk_bytes'])} ({share(li)}) "
              f"| {mb(lc['disk_bytes'])} ({share(lc)}) |")

    print("\n## Reads (warm cache unless labelled)\n")
    print("| Dims | Engine | Get/s item | Get/s chunk | Chunk ÷ item | "
          "Search/s item | Search/s chunk | Chunk ÷ item |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|")
    for d, v in keys:
        i, c = by.get((d, v, "item"), {}), by.get((d, v, "chunk"), {})
        cells = []
        for phase in ("get", "search"):
            if phase in i and phase in c:
                x, y = i[phase]["ops_per_sec"], c[phase]["ops_per_sec"]
                cells.append(f"{x:,.0f} | {y:,.0f} | {y / x:.2f}×")
            else:
                cells.append("– | – | –")
        if cells == ["– | – | –"] * 2:
            continue
        print(f"| {d} | {v} | {cells[0]} | {cells[1]} |")

    print("\n## Updates\n")
    print("| Dims | Engine | 1 record/commit: commits/s item | chunk | Chunk ÷ item "
          "| 100 records/commit: records/s item | chunk | Chunk ÷ item "
          "| Value KiB written per record, item | chunk (batch 100) |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for d, v in keys:
        i, c = by.get((d, v, "item"), {}), by.get((d, v, "chunk"), {})
        if not all(p in x for p in ("update1", "update100") for x in (i, c)):
            continue
        u1 = (i["update1"]["records_written_per_sec"], c["update1"]["records_written_per_sec"])
        u100 = (i["update100"]["records_written_per_sec"], c["update100"]["records_written_per_sec"])
        per = lambda r: r["value_bytes_written"] / max(r["records_written"], 1) / 1024
        print(f"| {d} | {v} | {u1[0]:,.0f} | {u1[1]:,.0f} | {u1[1] / u1[0]:.2f}× "
              f"| {u100[0]:,.0f} | {u100[1]:,.0f} | {u100[1] / u100[0]:.2f}× "
              f"| {per(i['update100']):.1f} | {per(c['update100']):.1f} |")


if __name__ == "__main__":
    main(sys.argv[1])
