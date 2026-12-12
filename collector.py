# -*- coding: utf-8 -*-
"""B 站视频数据采集器（无第三方依赖，可在本地 / GitHub Actions / 云函数运行）。

用法：
    python collector.py --selftest          # 自检：抓一条已知视频，验证能不能连通
    python collector.py --seed data/videos.txt
    python collector.py --discover 1,3,4    # 额外从这些分区的排行榜发现新视频

产物：
    data/tracked.json        追踪中的视频登记表
    data/observations.jsonl  每次采集追加一行（断电/中断最多丢最后一行）

说明：
    - 只用标准库（urllib），不需要 pip install，方便云端部署
    - 采样间隔按视频年龄衰减：<24h 每 30 分钟，24-48h 每 60 分钟，48-72h 每 120 分钟
    - 72 小时后的视频自动停止追踪，留在 tracked.json 里备查
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
DATA = BASE / "data"
TRACKED = DATA / "tracked.json"
OBS = DATA / "observations.jsonl"

VIEW_API = "https://api.bilibili.com/x/web-interface/view?bvid={bvid}"
# 分区最新投稿（优先用这个，样本无偏）
NEWLIST_API = "https://api.bilibili.com/x/web-interface/newlist?rid={rid}&ps=20&pn={pn}"
# 分区排行榜（备用：只能拿到已经火的视频，会让样本有偏，仅作兜底）
RANK_API = "https://api.bilibili.com/x/web-interface/ranking/v2?rid={rid}&type=all"

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

# (年龄上限秒, 采样间隔秒)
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


def http_json(url: str, timeout: int = 15) -> dict:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": UA,
            "Referer": "https://www.bilibili.com/",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "zh-CN,zh;q=0.9",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
    return json.loads(raw)


def fetch_video(bvid: str, retries: int = 3) -> dict | None:
    """抓单条视频的统计，失败返回 None。"""
    for attempt in range(retries):
        try:
            js = http_json(VIEW_API.format(bvid=bvid))
        except urllib.error.HTTPError as e:
            print(f"  [HTTP {e.code}] {bvid}", file=sys.stderr)
            time.sleep(5 + random.random() * 5)
            continue
        except Exception as e:  # 网络抖动
            print(f"  [ERR] {bvid}: {e}", file=sys.stderr)
            time.sleep(3 + random.random() * 4)
            continue

        code = js.get("code")
        if code != 0:
            # -412 是被风控，-404 是视频没了
            print(f"  [code={code}] {bvid} {js.get('message', '')}", file=sys.stderr)
            if code == -412:
                time.sleep(30)
            elif code in (-404, 62002, 62004):
                return None
            else:
                time.sleep(3)
            continue

        d = js["data"]
        s = d.get("stat", {})
        return {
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
        }
    return None


def _parse_items(js: dict) -> list[dict]:
    data = js.get("data") or {}
    if isinstance(data, dict):
        for key in ("archives", "list", "items"):
            val = data.get(key)
            if isinstance(val, list):
                return val
    return []


def discover(rids: list[int], tracked: dict) -> int:
    """从分区「最新投稿」发现新视频。拿不到时退回排行榜（会有样本偏差，日志里会提示）。"""
    added = 0
    for rid in rids:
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
            time.sleep(0.8 + random.random())

        if not items:
            source = "rank"
            print(f"  [discover] rid={rid} 最新投稿拿不到，退回排行榜（样本会偏向已火的视频）",
                  file=sys.stderr)
            try:
                js = http_json(RANK_API.format(rid=rid))
                if js.get("code") == 0:
                    items = _parse_items(js)
            except Exception as e:
                print(f"  [discover] rid={rid} 排行榜也失败: {e}", file=sys.stderr)

        local_added = 0
        for it in items:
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
            local_added += 1
        added += local_added
        print(f"  [discover] rid={rid}（{source}）拿到 {len(items)} 条，新增 {local_added}")
        time.sleep(1 + random.random())
    return added


def due_interval(age: int) -> int | None:
    for limit, interval in SCHEDULE:
        if age < limit:
            return interval
    return None


def run(seeds: list[str], rids: list[int], limit: int | None) -> int:
    DATA.mkdir(exist_ok=True)
    tracked: dict = {}
    if TRACKED.exists():
        tracked = json.loads(TRACKED.read_text(encoding="utf-8"))

    before = len(tracked)
    for bvid in seeds:
        if bvid not in tracked:
            tracked[bvid] = {"first_seen": now_ts(), "source": "seed",
                             "title": "", "last_ts": 0, "done": False}
    if rids:
        discover(rids, tracked)
    print(f"追踪表：{before} → {len(tracked)} 条")

    t = now_ts()
    pending, fetched, failed = [], 0, 0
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
        if t - int(meta.get("last_ts", 0)) < interval - 60:  # 留 1 分钟容差
            continue
        pending.append(bvid)

    if limit:
        pending = pending[:limit]
    print(f"本轮待抓 {len(pending)} 条")

    OBS.parent.mkdir(exist_ok=True)
    with OBS.open("a", encoding="utf-8") as fh:
        for i, bvid in enumerate(pending, 1):
            rec = fetch_video(bvid)
            if rec is None:
                failed += 1
                continue
            rec["ts"] = iso(t)
            rec["epoch"] = t
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
            fh.flush()  # 断电最多丢一行
            tracked[bvid]["last_ts"] = t
            fetched += 1
            if i % 20 == 0:
                print(f"  ... {i}/{len(pending)}")
            time.sleep(0.8 + random.random() * 1.7)  # 限速，避免被判爬虫

    TRACKED.write_text(json.dumps(tracked, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"完成：成功 {fetched}，失败 {failed}，累计追踪 {len(tracked)}")
    return 0 if failed == 0 else 0


def selftest() -> int:
    print("自检：请求一条公开视频…")
    rec = fetch_video("BV1GJ411x7h7", retries=1)
    if not rec:
        print("失败：接口没有返回正常数据（网络不通 / 被风控 / 视频不存在）")
        return 1
    print("成功：", json.dumps(rec, ensure_ascii=False))
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="B 站视频数据采集器")
    ap.add_argument("--seed", help="种子文件，每行一个 bvid")
    ap.add_argument("--discover", help="用逗号分隔的分区 rid，从排行榜发现新视频")
    ap.add_argument("--limit", type=int, help="本轮最多抓多少条（调试用）")
    ap.add_argument("--selftest", action="store_true", help="只测连通性")
    args = ap.parse_args()

    if args.selftest:
        return selftest()

    seeds = []
    if args.seed and Path(args.seed).exists():
        seeds = [ln.strip() for ln in Path(args.seed).read_text(encoding="utf-8").splitlines()
                 if ln.strip() and not ln.startswith("#")]
    rids = [int(x) for x in args.discover.split(",")] if args.discover else []
    if not seeds and not rids:
        print("没有数据源：用 --seed 提供 bvid 列表，或用 --discover 指定分区")
        return 2
    return run(seeds, rids, args.limit)


if __name__ == "__main__":
    raise SystemExit(main())
