# -*- coding: utf-8 -*-
"""B 站视频数据采集器（v2：并发 + 时间预算 + 风控早停）。

用法：
    python collector.py --selftest
    python collector.py --discover 1,3 --limit 300 --budget 1200 --workers 4

改动：
    - 4 线程并发，单条超时 10 秒、重试 2 次
    - 单轮有时间预算（默认 1200 秒），到点干净退出，剩余留到下一轮
    - 连续遇到 -412 自动早停，避免把整轮时间耗在重试上
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
DATA = BASE / "data"
TRACKED = DATA / "tracked.json"
OBS = DATA / "observations.jsonl"

VIEW_API = "https://api.bilibili.com/x/web-interface/view?bvid={bvid}"
NEWLIST_API = "https://api.bilibili.com/x/web-interface/newlist?rid={rid}&ps=20&pn={pn}"
RANK_API = "https://api.bilibili.com/x/web-interface/ranking/v2?rid={rid}&type=all"

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

SCHEDULE = [
    (24 * 3600, 30 * 60),
    (48 * 3600, 60 * 60),
    (72 * 3600, 120 * 60),
]
MAX_AGE = 72 * 3600


def now_ts() -> int:
    return int(time.time())


def iso(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).astimezone().isoformat(timespec="seconds")


def http_json(url: str, timeout: int = 10) -> dict:
    headers = {
        "User-Agent": UA,
        "Referer": "https://www.bilibili.com/",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "zh-CN,zh;q=0.9",
    }
    cookie = os.environ.get("BILI_COOKIE", "").strip()
    if cookie:
        headers["Cookie"] = cookie
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", errors="replace"))


def fetch_video(bvid: str, retries: int = 2) -> tuple[dict | None, str]:
    """返回 (记录, 状态)。状态：ok / blocked / missing / error / timeout"""
    status = "error"
    for _ in range(retries):
        try:
            js = http_json(VIEW_API.format(bvid=bvid))
        except urllib.error.HTTPError as e:
            if e.code == 412:
                return (None, "blocked")
            status = "error"
            continue
        except TimeoutError:
            status = "timeout"
            continue
        except Exception:
            status = "error"
            continue

        code = js.get("code")
        if code == 0:
            d = js["data"]
            s = d.get("stat", {})
            return ({
                "bvid": bvid,
                "aid": d.get("aid"),
                "view": s.get("view"),
                "like": s.get("like"),
                "coin": s.get("coin"),
                "favorite": s.get("favorite"),
                "reply": s.get("reply"),
                "danmaku": s.get("danmaku"),
                "share": s.get("share"),
                "pubdate": d.get("pubdate"),
                "duration": d.get("duration"),
                "tname": d.get("tname"),
                "owner_mid": (d.get("owner") or {}).get("mid"),
                "owner_name": (d.get("owner") or {}).get("name"),
                "pic": d.get("pic"),
            }, "ok")
        if code == -412:
            return (None, "blocked")
        if code in (-404, 62002, 62004):
            return (None, "missing")
    return (None, status)


def _parse_items(js: dict) -> list[dict]:
    data = js.get("data") or {}
    if isinstance(data, dict):
        for key in ("archives", "list", "items"):
            val = data.get(key)
            if isinstance(val, list):
                return val
    return []


def discover(rids: list[int], tracked: dict, max_new: int = 200) -> int:
    """从分区「最新投稿」发现新视频，并受每日新增上限约束。"""
    added = 0
    today = datetime.now().date()
    already = sum(
        1 for m in tracked.values()
        if m.get("first_seen") and datetime.fromtimestamp(int(m["first_seen"])).date() == today
    )
    quota = max(0, max_new - already)
    if quota <= 0:
        print(f"  [discover] 今日已纳入 {already} 条，达到上限 {max_new}，本轮不再发现")
        return 0
    print(f"  [discover] 今日已纳入 {already} 条，本轮最多再收 {quota} 条")

    for rid in rids:
        if added >= quota:
            break
        items: list[dict] = []
        source = "newlist"
        for pn in (1, 2, 3):
            try:
                js = http_json(NEWLIST_API.format(rid=rid, pn=pn))
            except Exception as e:
                print(f"  [discover] rid={rid} newlist 失败: {e}", file=sys.stderr)
                break
            if js.get("code") != 0:
                print(f"  [discover] rid={rid} newlist code={js.get('code')}", file=sys.stderr)
                break
            items.extend(_parse_items(js))
            time.sleep(0.5 + random.random())
        if not items:
            source = "rank"
            print(f"  [discover] rid={rid} 最新投稿拿不到，退回排行榜（样本会偏向已火视频）", file=sys.stderr)
            try:
                js = http_json(RANK_API.format(rid=rid))
                if js.get("code") == 0:
                    items = _parse_items(js)
            except Exception as e:
                print(f"  [discover] rid={rid} 排行榜失败: {e}", file=sys.stderr)

        before = added
        for it in items:
            if added >= quota:
                break
            bvid = it.get("bvid")
            if not bvid or bvid in tracked:
                continue
            tracked[bvid] = {
                "first_seen": now_ts(),
                "pubdate": it.get("pubdate"),
                "title": (it.get("title") or "")[:120],
                "tname": it.get("tname"),
                "source": f"{source}:{rid}",
                "last_ts": 0,
                "done": False,
            }
            added += 1
        print(f"  [discover] rid={rid}（{source}）拿到 {len(items)} 条，新增 {added - before}")
        if added >= quota:
            print(f"  [discover] 达到每日上限 {max_new}，停止发现")
        time.sleep(0.5)
    return added


def due_interval(age: int) -> int | None:
    for limit, interval in SCHEDULE:
        if age < limit:
            return interval
    return None


def load_tracked() -> dict:
    if TRACKED.exists():
        return json.loads(TRACKED.read_text(encoding="utf-8"))
    return {}


def save_tracked(tracked: dict) -> None:
    DATA.mkdir(exist_ok=True)
    TRACKED.write_text(json.dumps(tracked, ensure_ascii=False, indent=1), encoding="utf-8")


def run(seeds: list[str], rids: list[int], limit: int, workers: int, budget: int, max_new: int) -> int:
    DATA.mkdir(exist_ok=True)
    tracked = load_tracked()

    for bvid in seeds:
        if bvid not in tracked:
            tracked[bvid] = {"first_seen": now_ts(), "source": "seed",
                             "title": "", "last_ts": 0, "done": False}
    if rids:
        discover(rids, tracked, max_new)
    print(f"追踪表：{len(tracked)} 条")

    t = now_ts()
    pending = []
    for bvid, meta in tracked.items():
        if meta.get("done"):
            continue
        age = t - int(meta.get("first_seen", t))
        if age > MAX_AGE:
            meta["done"] = True
            continue
        interval = due_interval(age)
        if interval is None:
            meta["done"] = True
            continue
        if t - int(meta.get("last_ts", 0)) < interval - 60:
            continue
        pending.append(bvid)

    if limit:
        pending = pending[:limit]
    print(f"本轮待抓 {len(pending)} 条，并发 {workers}，预算 {budget}s")

    start = time.time()
    ok = blocked = failed = 0
    blocked_streak = 0
    obs = OBS.open("a", encoding="utf-8")
    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {}
            for bvid in pending:
                if time.time() - start > budget:
                    print("  到达时间预算，提前收尾")
                    break
                futures[pool.submit(fetch_video, bvid)] = bvid
                time.sleep(0.12)

            for fut in as_completed(futures):
                bvid = futures[fut]
                rec, status = fut.result()
                if status == "ok":
                    rec["ts"] = iso(now_ts())
                    rec["epoch"] = int(time.time())
                    obs.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    obs.flush()
                    tracked[bvid]["last_ts"] = now_ts()
                    ok += 1
                    blocked_streak = 0
                elif status == "blocked":
                    blocked += 1
                    blocked_streak += 1
                    if blocked_streak >= 10:
                        print("  连续 10 条被风控（-412），提前收尾，避免空耗预算")
                        for f in futures:
                            f.cancel()
                        break
                elif status == "missing":
                    tracked[bvid]["done"] = True
                else:
                    failed += 1
    finally:
        obs.close()
        save_tracked(tracked)

    dur = int(time.time() - start)
    print(f"完成：成功 {ok}，风控 {blocked}，失败 {failed}，用时 {dur}s")
    return 0


def selftest() -> int:
    print("自检：请求一条公开视频…")
    rec, status = fetch_video("BV1GJ411x7h7", retries=1)
    if not rec:
        print(f"失败：status={status}")
        return 1
    print("成功：", json.dumps(rec, ensure_ascii=False))
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="B 站视频数据采集器")
    ap.add_argument("--seed", help="种子文件，每行一个 bvid")
    ap.add_argument("--discover", help="逗号分隔的分区 rid")
    ap.add_argument("--limit", type=int, default=300, help="本轮最多抓多少条（默认 300）")
    ap.add_argument("--budget", type=int, default=1200, help="本轮时间预算秒数（默认 1200）")
    ap.add_argument("--workers", type=int, default=4, help="并发线程数（默认 4）")
    ap.add_argument("--max-new", type=int, default=200, help="每天最多纳入的新视频数（默认 200）")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args()

    if args.selftest:
        return selftest()

    seeds = []
    if args.seed and Path(args.seed).exists():
        seeds = [ln.strip() for ln in Path(args.seed).read_text(encoding="utf-8").splitlines()
                 if ln.strip() and not ln.startswith("#")]
    rids = [int(x) for x in args.discover.split(",")] if args.discover else []
    if not seeds and not rids:
        print("没有数据源：用 --seed 或 --discover")
        return 2
    return run(seeds, rids, args.limit, args.workers, args.budget, args.max_new)


if __name__ == "__main__":
    raise SystemExit(main())

