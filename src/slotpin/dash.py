"""slotpin-dash - read-only live + historical dashboard for the slotpin proxy.

Live view: reads (never writes) metrics.jsonl tail, llama-server /slots, the
smart-plug energy feed, and /proc/meminfo. Trends view: a background collector
rolls every request + periodic energy/mem samples into 5-min buckets, persisted
to SQLite, so 1h / 24h / 72h / 7d windows are cheap to query. Separate process
from slotpin; safe to restart.
"""

import collections
import glob
import gzip
import hashlib
import json
import math
import os
import re
import socket
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from slotpin import sysmem

# ---- config (env-overridable) ----
LISTEN_HOST = os.environ.get("DASH_HOST", "127.0.0.1")
LISTEN_PORT = int(os.environ.get("DASH_PORT", "8091"))
METRICS_FILE = os.environ.get("DASH_METRICS", "/var/lib/slotpin/metrics.jsonl")
UPSTREAM = os.environ.get("DASH_UPSTREAM", "http://127.0.0.1:5802")
PROXY_ADDR = os.environ.get("DASH_PROXY", "127.0.0.1:8090")
# Empty/unset disables the energy poll (no request is made; energy stays None).
ENERGY_URL = os.environ.get("DASH_ENERGY", "").strip()
SLOTPIN_CFG = os.environ.get("DASH_SLOTPIN_CFG", "/etc/slotpin/config.toml")
CONFIG_ID = os.environ.get("DASH_CFG", "")
DB_PATH = os.environ.get("DASH_DB", "/var/lib/slotpin-dash/rollup.db")
WINDOW_MIN = float(os.environ.get("DASH_WINDOW_MIN", "15"))  # live default
POLL_SEC = float(os.environ.get("DASH_POLL_SEC", "3"))
# A busy slot whose (prompt tokens processed, tokens decoded) is unchanged for
# this long, with no turn completing in that time, makes the upstream "stalled".
STALL_S = float(os.environ.get("DASH_STALL_S", "300"))
# Label for the draft-accept card. Unset: "MTP" / "DFlash2" by substring of the
# config id, else "Draft".
DRAFTER = os.environ.get("DASH_DRAFTER", "").strip()
LIVE_WINDOW_SEC = 900  # the "Live" window; its cards are served in /api/state
BUCKET_SEC = 300  # 5-min rollup buckets (legacy table)
SAMPLE_SEC = 60  # 1-min sample rows (samples table)
RETENTION_DAYS = 8
RESERVOIR = 24  # per-bucket sample cap for percentiles
N_RECENT = 25
HWMON_ROOT = os.environ.get("DASH_HWMON", "/sys/class/hwmon")
# Rough APU throttle-proximity thresholds for the reference hardware (Ryzen AI
# Max+ 395), used for the dashboard's warn/crit colour coding. Not
# vendor-specced -- adjust to taste.
TEMP_WARN_C = float(os.environ.get("DASH_TEMP_WARN_C", "85"))
TEMP_CRIT_C = float(os.environ.get("DASH_TEMP_CRIT_C", "95"))
# Box switcher in the header: "name=url,name=url,...". This box's own name
# must match DASH_LABEL for the header to mark it as the active tab.
DASH_LABEL = os.environ.get("DASH_LABEL", socket.gethostname())
DASH_BOXES = os.environ.get("DASH_BOXES", "")
# Side services: other model servers on the box that clients call directly, not
# through the proxy (e.g. a Gufo reranker), as "name=url,name=url,...". Each is
# polled read-only (/health, /v1/models, /metrics); empty = no Services group.
DASH_SERVICES = os.environ.get("DASH_SERVICES", "")
SERVICE_POLL_SEC = 15
SERVICE_TIMEOUT_S = 3

_lock = threading.Lock()
_live = {
    "slots": None,
    "slots_ok": False,
    "energy": None,
    "mem": None,
    "temps": None,
    "proxy_up": False,
    "poll_ts": 0,
}
_energy_hist = collections.deque(maxlen=2000)
_temp_hist = collections.deque(maxlen=2000)  # (ts, cpu_c, gpu_c, nvme_c)
_buckets = {}  # bucket_start_epoch -> agg dict
_samples = {}  # minute_start_epoch -> sample row (see _new_sample)
_sample_dirty = set()  # _samples keys changed since the last flush
_events = []  # list of (epoch, kind, detail)  kind in {"down","up","stall","stall_cleared"}
_offset = 0  # byte offset read so far in metrics.jsonl
_last_build = None  # newest upstream_build seen in a metrics record
_last_completion_ts = None  # epoch of the newest ok turn record ingested
_req_pending = []  # request rows parsed but not yet written to SQLite
_kv_pending = []  # kv_events rows parsed but not yet written to SQLite


# ---------------- small helpers ----------------
def _get_json(url, timeout=6):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.load(r)


def _tcp_up(addr, timeout=2):
    host, _, port = addr.partition(":")
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except Exception:
        return False


def read_config_id():
    try:
        for line in open(SLOTPIN_CFG):
            if line.strip().startswith("upstream_config_id"):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    except Exception:
        pass
    return CONFIG_ID


def read_config_slots():
    """Configured slot count (`slots` in the proxy config, DASH_SLOTPIN_CFG), or None
    when the file is missing/unreadable or has no usable value."""
    try:
        with open(SLOTPIN_CFG, "rb") as fh:
            raw = fh.read()
    except Exception:
        return None
    n = None
    try:
        import tomllib

        n = tomllib.loads(raw.decode("utf-8", "replace")).get("slots")
    except Exception:
        for line in raw.decode("utf-8", "replace").splitlines():  # as read_config_id does
            k, _, v = line.partition("=")
            if k.strip() == "slots":
                n = v.split("#", 1)[0].strip()
                break
    try:
        n = int(n)
    except (TypeError, ValueError):
        return None
    return n if n > 0 else None


def read_meminfo():
    try:
        m = {}
        for line in open("/proc/meminfo"):
            k, _, v = line.partition(":")
            p = v.strip().split()
            if p:
                m[k.strip()] = int(p[0])
        return {
            "mem_total_mb": m.get("MemTotal", 0) // 1024,
            "mem_avail_mb": m.get("MemAvailable", 0) // 1024,
            "swap_total_mb": m.get("SwapTotal", 0) // 1024,
            "swap_free_mb": m.get("SwapFree", 0) // 1024,
            "mem_free_mb": m.get("MemFree", 0) // 1024,
            "page_cache_mb": m.get("Cached", 0) // 1024,
            "swap_used_mb": max(0, m.get("SwapTotal", 0) - m.get("SwapFree", 0)) // 1024,
        }
    except Exception:
        return None


def _read_hwmon_temp1(hwmon_dir):
    try:
        v = int(open(os.path.join(hwmon_dir, "temp1_input")).read().strip())
        return round(v / 1000.0, 1)
    except Exception:
        return None


def read_temps():
    """CPU (k10temp Tctl) + GPU (amdgpu edge) + NVMe composite, straight from
    hwmon sysfs -- milli-degC files, no daemon/driver dependency. On APU
    hardware there is no fan-control daemon guaranteed to be present or
    to expose these consistently, so this reads the kernel sensors directly
    rather than depending on one.
    """
    out = {"cpu_c": None, "gpu_c": None, "nvme_c": None}
    try:
        entries = os.listdir(HWMON_ROOT)
    except Exception:
        return out
    for d in entries:
        hdir = os.path.join(HWMON_ROOT, d)
        try:
            name = open(os.path.join(hdir, "name")).read().strip()
        except Exception:
            continue
        if name == "k10temp" and out["cpu_c"] is None:
            out["cpu_c"] = _read_hwmon_temp1(hdir)
        elif name == "amdgpu" and out["gpu_c"] is None:
            out["gpu_c"] = _read_hwmon_temp1(hdir)
        elif name == "nvme" and out["nvme_c"] is None:
            out["nvme_c"] = _read_hwmon_temp1(hdir)
    return out


def _parse_energy(txt):
    out = {}
    for line in txt.splitlines():
        if not line.startswith("esphome_sensor_value"):
            continue
        for key in ("power", "total_energy", "daily_energy", "voltage", "current"):
            if f'id="{key}"' in line:
                try:
                    out[key] = float(line.rsplit(" ", 1)[-1])
                except ValueError:
                    pass
    return out


def _iso_epoch(ts):
    if not ts:
        return None
    try:
        import datetime

        dt = datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.UTC)
        return dt.timestamp()
    except Exception:
        return None


def _pctile(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    i = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return s[i]


# ---------------- slots + stall state machine ----------------
def _slot_fields(s):
    """Whitelist one upstream /slots object, field by field. The upstream object
    includes the prompt text; it is never copied, stored, logged or served."""
    if not isinstance(s, dict):
        return None
    nd = s.get("n_decoded")
    nt = s.get("next_token")
    if isinstance(nt, list) and nt:
        nt = nt[0]
    if isinstance(nt, dict) and nt.get("n_decoded") is not None:
        nd = nt.get("n_decoded")
    return {
        "id": s.get("id"),
        "is_processing": bool(s.get("is_processing")),
        "id_task": s.get("id_task"),
        "n_prompt_tokens": s.get("n_prompt_tokens"),
        "n_prompt_tokens_cache": s.get("n_prompt_tokens_cache"),
        "n_ctx": s.get("n_ctx"),
        "n_prompt_tokens_processed": s.get("n_prompt_tokens_processed"),
        "n_decoded": nd,
    }


class StallTracker:
    """Pure stall state machine: no threads, no HTTP.

    update(now, slots, last_completion_ts) -> {"state", "stalled_s", "slot"}.
    `slots` is a list of _slot_fields dicts, or None when /slots is unreachable
    (state "down", never "stalled"; tracking restarts afterwards). A busy slot
    is "frozen" when its (n_prompt_tokens_processed, n_decoded) tuple has not
    changed for stall_s; the upstream is "stalled" when a slot is frozen and no
    turn completed within stall_s. Idle slots are not tracked.
    """

    def __init__(self, stall_s=None):
        self.stall_s = stall_s
        self._slots = {}  # id -> {"tuple", "since", "busy_since"}

    def update(self, now, slots, last_completion_ts):
        limit = STALL_S if self.stall_s is None else self.stall_s
        if slots is None:
            self._slots = {}
            return {"state": "down", "stalled_s": None, "slot": None}
        seen = {}
        for i, s in enumerate(slots):
            if not s.get("is_processing"):
                continue
            sid = s.get("id", i)
            tup = (s.get("n_prompt_tokens_processed"), s.get("n_decoded"))
            old = self._slots.get(sid)
            if old is None:
                seen[sid] = {"tuple": tup, "since": now, "busy_since": now}
            elif old["tuple"] != tup:
                seen[sid] = {"tuple": tup, "since": now, "busy_since": old["busy_since"]}
            else:
                seen[sid] = old
        self._slots = seen
        completed_recently = last_completion_ts is not None and now - last_completion_ts < limit
        worst = None
        if not completed_recently:
            for sid, t in seen.items():
                age = now - t["since"]
                if age >= limit and (worst is None or age > worst[1]):
                    worst = (sid, age)
        if worst is None:
            return {"state": "up", "stalled_s": None, "slot": None}
        return {"state": "stalled", "stalled_s": round(worst[1], 1), "slot": worst[0]}

    def snapshot(self, now):
        """{slot id: (busy_for_s, stall_s)} for slots currently busy."""
        return {
            sid: (round(now - t["busy_since"], 1), round(now - t["since"], 1))
            for sid, t in self._slots.items()
        }


_stall = StallTracker()
_stall_info = None  # last StallTracker.update() result


def _stall_step(now, slots_ok, slots, last_completion_ts):
    """Advance the stall machine and record stall/stall_cleared events.
    Call with _lock held (memory only). Returns the update() result."""
    global _stall_info
    prev = _stall_info["state"] if _stall_info else "up"
    info = _stall.update(now, slots if slots_ok else None, last_completion_ts)
    if info["state"] == "stalled" and prev != "stalled":
        _events.append(
            (now, "stall", json.dumps({"slot": info["slot"], "stalled_s": info["stalled_s"]}))
        )
    elif prev == "stalled" and info["state"] != "stalled":
        was = _stall_info or {}
        det = {"slot": was.get("slot"), "stalled_s": was.get("stalled_s")}
        if info["state"] == "down":
            det["reason"] = "down"
        _events.append((now, "stall_cleared", json.dumps(det)))
    _stall_info = info
    return info


# ---------------- upstream restart detection ----------------
def _parse_counters(txt):
    """Cumulative token counters from the upstream's Prometheus /metrics text."""
    out = {}
    for line in txt.splitlines():
        for name in ("prompt_tokens_total", "tokens_predicted_total"):
            if line.startswith("llamacpp:" + name + " "):
                try:
                    out[name] = float(line.rsplit(" ", 1)[-1])
                except ValueError:
                    pass
    return out


def _read_upstream_counters():
    """Best effort: {} when /metrics is disabled or unreachable."""
    try:
        with urllib.request.urlopen(UPSTREAM + "/metrics", timeout=3) as r:
            return _parse_counters(r.read(1 << 20).decode("utf-8", "replace"))
    except Exception:
        return {}


class RestartDetector:
    """Decides when to record `down` / `up` events. Pure: no threads, no HTTP.

    observe(slots_ok, config_id, build, counters) -> [(kind, detail_dict or None)].

    * `down` / `up` are recorded on /slots reachable -> unreachable -> reachable.
    * The state survives a dashboard restart (dump/load via the meta table), so
      the first poll of a new dashboard process is compared with what the old one
      last saw. Persisted "down" and now reachable: `up` (the down was recorded).
      Persisted "up" and now unreachable: `down`.
    * Restart with no down period observed (too short for the poll, or while the
      dashboard was off) is recorded as `up` with a reason only on positive
      evidence: a cumulative upstream counter (/metrics prompt or predicted token
      total) going backwards, or -- on the first poll after the dashboard starts
      -- a different config id or upstream build than the persisted ones.
    * No persisted state (fresh DB) or an unchanged signature records nothing: the
      restart time stays unknown rather than invented. A dashboard restart alone
      never creates an `up`.
    """

    def __init__(self):
        self.state = None  # "up" / "down" / None (unknown)
        self.config_id = None
        self.build = None
        self.counters = {}
        self.fresh = True  # no observation yet by this process

    def dump(self):
        return json.dumps(
            {
                "state": self.state,
                "config_id": self.config_id,
                "build": self.build,
                "counters": self.counters,
            }
        )

    def load(self, blob):
        try:
            d = json.loads(blob)
            if d.get("state") in ("up", "down"):
                self.state = d["state"]
            self.config_id = d.get("config_id") or None
            self.build = d.get("build") or None
            c = d.get("counters")
            self.counters = (
                {k: v for k, v in c.items() if isinstance(v, int | float)}
                if isinstance(c, dict)
                else {}
            )
        except Exception:
            pass

    def observe(self, slots_ok, config_id=None, build=None, counters=None):
        counters = counters or {}
        out = []
        fresh, self.fresh = self.fresh, False
        if not slots_ok:
            if self.state == "up":
                out.append(("down", None))
            self.state = "down"
            self.counters = {}  # the next reading is a new baseline
            return out
        why = []
        if self.state == "up":
            for k, v in counters.items():
                if k in self.counters and v < self.counters[k]:
                    why.append("counter_reset")
                    break
            if fresh:  # compare signatures only against a previous process's record
                if config_id and self.config_id and config_id != self.config_id:
                    why.append("config_changed")
                if build and self.build and build != self.build:
                    why.append("build_changed")
        elif self.state == "down":
            out.append(("up", None))
        if why:
            out.append(("up", {"reason": "+".join(why)}))
        self.state = "up"
        if config_id:
            self.config_id = config_id
        if build:
            self.build = build
        self.counters.update(counters)
        return out


_restart = RestartDetector()


def _restart_step(now, slots_ok, counters=None, config_id=None):
    """Feed one poll to the detector and record its events. Caller holds _lock.
    Returns True when events were added."""
    n = len(_events)
    for kind, det in _restart.observe(slots_ok, config_id, _last_build, counters):
        _events.append((now, kind, json.dumps(det) if det else None))
    return len(_events) > n


# ---------------- rollup buckets ----------------
def _new_bucket():
    return {
        "reqs": 0,
        "warm": 0,
        "cold": 0,
        "restores": 0,
        "errors": 0,
        "prompt": 0,
        "completion": 0,
        "cache": 0,
        "restored": 0,
        "draft": 0,
        "draft_acc": 0,
        "dec_sum": 0.0,
        "dec_n": 0,
        "dec_res": [],
        "ttft_res": [],
        "min_mem": None,
        "e_first": None,
        "e_last": None,
        "pow_sum": 0.0,
        "pow_n": 0,
        "cpu_t_sum": 0.0,
        "cpu_t_n": 0,
        "cpu_t_max": None,
        "gpu_t_sum": 0.0,
        "gpu_t_n": 0,
        "gpu_t_max": None,
        "nvme_t_max": None,
    }


def _res_add(lst, v):
    if v is None:
        return
    if len(lst) < RESERVOIR:
        lst.append(v)
    else:  # simple reservoir: overwrite deterministically
        lst[int(v * 1000) % RESERVOIR] = v


def _fold_request(d):
    ep = _iso_epoch(d.get("ts"))
    if ep is None:
        return
    key = int(ep // BUCKET_SEC) * BUCKET_SEC
    b = _buckets.get(key)
    if b is None:
        b = _buckets[key] = _new_bucket()
    b["reqs"] += 1
    srv = d.get("served")
    if srv == "warm":
        b["warm"] += 1
    elif srv == "cold":
        b["cold"] += 1
    if d.get("cacheram_restore"):
        b["restores"] += 1
        b["restored"] += d.get("restored_tokens") or 0
    if d.get("ok") is False:
        b["errors"] += 1
    b["prompt"] += d.get("prompt_n") or 0
    b["completion"] += d.get("completion_n") or 0
    b["cache"] += d.get("cache_n") or 0
    b["draft"] += d.get("draft_n") or 0
    b["draft_acc"] += d.get("draft_n_accepted") or 0
    if d.get("decode_tps"):
        b["dec_sum"] += d["decode_tps"]
        b["dec_n"] += 1
        _res_add(b["dec_res"], round(d["decode_tps"], 2))
    if d.get("ttft_s") is not None:
        _res_add(b["ttft_res"], round(d["ttft_s"], 2))
    mm = d.get("mem_available_mb")
    if mm is not None and (b["min_mem"] is None or mm < b["min_mem"]):
        b["min_mem"] = mm


def _fold_sample(energy, mem, temps, now):
    key = int(now // BUCKET_SEC) * BUCKET_SEC
    b = _buckets.get(key)
    if b is None:
        b = _buckets[key] = _new_bucket()
    if energy and energy.get("total_energy") is not None:
        kwh = energy["total_energy"]
        if b["e_first"] is None:
            b["e_first"] = kwh
        b["e_last"] = kwh
    if energy and energy.get("power") is not None:
        b["pow_sum"] += energy["power"]
        b["pow_n"] += 1
    if mem and mem.get("mem_avail_mb") is not None:
        mm = mem["mem_avail_mb"]
        if b["min_mem"] is None or mm < b["min_mem"]:
            b["min_mem"] = mm
    if temps:
        c = temps.get("cpu_c")
        if c is not None:
            b["cpu_t_sum"] += c
            b["cpu_t_n"] += 1
            b["cpu_t_max"] = c if b["cpu_t_max"] is None else max(b["cpu_t_max"], c)
        g = temps.get("gpu_c")
        if g is not None:
            b["gpu_t_sum"] += g
            b["gpu_t_n"] += 1
            b["gpu_t_max"] = g if b["gpu_t_max"] is None else max(b["gpu_t_max"], g)
        n = temps.get("nvme_c")
        if n is not None:
            b["nvme_t_max"] = n if b["nvme_t_max"] is None else max(b["nvme_t_max"], n)


# ---------------- sample rows v2 (1-minute) ----------------
def _new_sample():
    return {
        "pow_sum": 0.0,
        "pow_n": 0,
        "e_first": None,
        "e_last": None,
        "cpu_t_sum": 0.0,
        "cpu_t_n": 0,
        "cpu_t_max": None,
        "gpu_t_sum": 0.0,
        "gpu_t_n": 0,
        "gpu_t_max": None,
        "nvme_t_max": None,
        "min_free": None,
        "min_avail": None,
        "max_cache": None,
        "max_swap": None,
        "max_gtt": None,
    }


def _lo(cur, v):
    return v if cur is None else min(cur, v)


def _hi(cur, v):
    return v if cur is None else max(cur, v)


def _fold_sample_v2(energy, mem, temps, now):
    """Fold one poll into the 1-minute sample row. Caller holds _lock."""
    key = int(now // SAMPLE_SEC) * SAMPLE_SEC
    b = _samples.get(key)
    if b is None:
        b = _samples[key] = _new_sample()
    _sample_dirty.add(key)
    if energy and energy.get("total_energy") is not None:
        if b["e_first"] is None:
            b["e_first"] = energy["total_energy"]
        b["e_last"] = energy["total_energy"]
    if energy and energy.get("power") is not None:
        b["pow_sum"] += energy["power"]
        b["pow_n"] += 1
    if mem:
        if mem.get("mem_free_mb") is not None:
            b["min_free"] = _lo(b["min_free"], mem["mem_free_mb"])
        if mem.get("mem_avail_mb") is not None:
            b["min_avail"] = _lo(b["min_avail"], mem["mem_avail_mb"])
        if mem.get("page_cache_mb") is not None:
            b["max_cache"] = _hi(b["max_cache"], mem["page_cache_mb"])
        if mem.get("swap_used_mb") is not None:
            b["max_swap"] = _hi(b["max_swap"], mem["swap_used_mb"])
        if mem.get("gtt_used_mb") is not None:
            b["max_gtt"] = _hi(b["max_gtt"], mem["gtt_used_mb"])
    if temps:
        c = temps.get("cpu_c")
        if c is not None:
            b["cpu_t_sum"] += c
            b["cpu_t_n"] += 1
            b["cpu_t_max"] = _hi(b["cpu_t_max"], c)
        g = temps.get("gpu_c")
        if g is not None:
            b["gpu_t_sum"] += g
            b["gpu_t_n"] += 1
            b["gpu_t_max"] = _hi(b["gpu_t_max"], g)
        n = temps.get("nvme_c")
        if n is not None:
            b["nvme_t_max"] = _hi(b["nvme_t_max"], n)


def bucket_width(window_sec):
    """Chart bucket width for a window: shared by sample_series and request_series."""
    if window_sec <= 3600:
        return 60
    if window_sec <= 259200:
        return 300
    return 1800


def sample_bucket_width(window_sec):
    return bucket_width(window_sec)


def _legacy_unit(b):
    """A legacy 300 s bucket as a sample-row-shaped dict (v2-only fields None)."""
    u = _new_sample()
    for k in (
        "pow_sum",
        "pow_n",
        "e_first",
        "e_last",
        "cpu_t_sum",
        "cpu_t_n",
        "cpu_t_max",
        "gpu_t_sum",
        "gpu_t_n",
        "gpu_t_max",
        "nvme_t_max",
    ):
        u[k] = b.get(k, u[k])
    u["min_avail"] = b.get("min_mem")
    return u


def sample_series(window_sec, now=None):
    """Sampled-series points for the window at sample_bucket_width(window_sec).

    Built from the 1-minute samples rows; the part of the window before the
    first samples row is filled from whole legacy 300 s buckets that end at or
    before that row (a legacy bucket straddling it overlaps the samples rows,
    so it is skipped rather than double counted).
    """
    now = time.time() if now is None else now
    width = sample_bucket_width(window_sec)
    cutoff = now - window_sec
    with _lock:
        first = min(_samples) if _samples else None
        rows = [(k, dict(b)) for k, b in _samples.items() if k + SAMPLE_SEC > cutoff]
        legacy = [
            (k, _legacy_unit(b))
            for k, b in _buckets.items()
            if k + BUCKET_SEC > cutoff and (first is None or k + BUCKET_SEC <= first)
        ]
    groups = {}
    for k, u in sorted(legacy + sorted(rows, key=lambda r: r[0]), key=lambda r: r[0]):
        groups.setdefault(int(k // width) * width, []).append(u)

    def mx(us, f):
        v = [u[f] for u in us if u[f] is not None]
        return max(v) if v else None

    def mn(us, f):
        v = [u[f] for u in us if u[f] is not None]
        return min(v) if v else None

    def mean(us, s, n):
        c = sum(u[n] or 0 for u in us)
        return sum(u[s] or 0.0 for u in us) / c if c else None

    def gb(v):
        return None if v is None else round(v / 1024.0, 2)

    def r1(v):
        return None if v is None else round(v, 1)

    pts = []
    for t in sorted(groups):
        us = groups[t]
        ef = next((u["e_first"] for u in us if u["e_first"] is not None), None)
        el = next((u["e_last"] for u in reversed(us) if u["e_last"] is not None), None)
        pts.append(
            {
                "t": t,
                "power_w": r1(mean(us, "pow_sum", "pow_n")),
                "cpu_temp_c": r1(mean(us, "cpu_t_sum", "cpu_t_n")),
                "gpu_temp_c": r1(mean(us, "gpu_t_sum", "gpu_t_n")),
                "cpu_temp_max_c": mx(us, "cpu_t_max"),
                "gpu_temp_max_c": mx(us, "gpu_t_max"),
                "nvme_temp_max_c": mx(us, "nvme_t_max"),
                "mem_free_gb": gb(mn(us, "min_free")),
                "mem_avail_gb": gb(mn(us, "min_avail")),
                "page_cache_gb": gb(mx(us, "max_cache")),
                "swap_used_gb": gb(mx(us, "max_swap")),
                "gtt_gb": gb(mx(us, "max_gtt")),
                "energy_kwh": round(el - ef, 4)
                if ef is not None and el is not None and el >= ef
                else None,
            }
        )
    return pts


# ---------------- SQLite persistence ----------------
def _db():
    con = sqlite3.connect(DB_PATH, timeout=10)
    con.execute("""CREATE TABLE IF NOT EXISTS buckets(
        bucket INTEGER PRIMARY KEY, data TEXT)""")
    # 1-minute sample rows; JSON data column like buckets so new fields need no
    # ALTER (missing keys default via _new_sample on load).
    con.execute("""CREATE TABLE IF NOT EXISTS samples(
        bucket INTEGER PRIMARY KEY, data TEXT)""")
    con.execute("""CREATE TABLE IF NOT EXISTS events(
        ts REAL, kind TEXT, detail TEXT)""")
    if "detail" not in [r[1] for r in con.execute("PRAGMA table_info(events)")]:
        con.execute("ALTER TABLE events ADD COLUMN detail TEXT")
    con.execute("""CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT)""")
    con.execute(REQUESTS_DDL)
    have = {r[1] for r in con.execute("PRAGMA table_info(requests)")}
    for c in REQUEST_COLS:  # columns added after a DB was created
        if c not in have:
            typ = "TEXT" if c in _REQ_TEXT else "INTEGER" if c in _REQ_INT else "REAL"
            con.execute(f"ALTER TABLE requests ADD COLUMN {c} {typ}")
    con.execute("CREATE INDEX IF NOT EXISTS requests_ts ON requests(ts)")
    con.execute(KV_DDL)
    if "bytes" not in {r[1] for r in con.execute("PRAGMA table_info(kv_events)")}:
        con.execute("ALTER TABLE kv_events ADD COLUMN bytes INTEGER")
    con.execute("CREATE INDEX IF NOT EXISTS kv_events_ts ON kv_events(ts)")
    con.execute("CREATE TABLE IF NOT EXISTS prom_base(key TEXT PRIMARY KEY, v REAL)")
    con.execute(SERVICE_SAMPLES_DDL)
    if "start_time" not in {r[1] for r in con.execute("PRAGMA table_info(service_samples)")}:
        con.execute("ALTER TABLE service_samples ADD COLUMN start_time REAL")
    con.execute("CREATE INDEX IF NOT EXISTS service_samples_ts ON service_samples(name, ts)")
    con.execute("CREATE TABLE IF NOT EXISTS service_events(ts REAL, name TEXT, kind TEXT)")
    return con


def _load_from_db():
    global _offset
    try:
        con = _db()
        for bk, data in con.execute("SELECT bucket, data FROM buckets"):
            try:
                # Merge onto a fresh template so buckets persisted by an older
                # dash version (missing newer fields, e.g. temp tracking) get
                # those fields defaulted instead of KeyError-ing later when
                # folded into -- schema-forward, not just today's fields.
                b = _new_bucket()
                b.update(json.loads(data))
                _buckets[bk] = b
            except Exception:
                pass
        for bk, data in con.execute("SELECT bucket, data FROM samples"):
            try:
                b = _new_sample()
                b.update(json.loads(data))
                _samples[bk] = b
            except Exception:
                pass
        for ts, kind, detail in con.execute("SELECT ts, kind, detail FROM events ORDER BY ts"):
            _events.append((ts, kind, detail))
        row = con.execute("SELECT v FROM meta WHERE k='offset'").fetchone()
        if row:
            _offset = int(row[0])
        row = con.execute("SELECT v FROM meta WHERE k='restart_state'").fetchone()
        if row:
            _restart.load(row[0])
        else:
            # First start of this code on a DB: any up/down events were written
            # by the previous dashboard's different detector. Drop them (memory
            # now, the events table at the next flush) so restart time and
            # uptime start unknown and only the new detector establishes them.
            _events[:] = [e for e in _events if e[1] not in ("up", "down")]
        con.close()
    except Exception as e:
        print("db load skipped:", e)


def _flush_db():
    dirty = ()
    try:
        con = _db()
        with _lock:
            items = list(_buckets.items())
            dirty = sorted(_sample_dirty)
            srows = [(k, json.dumps(_samples[k])) for k in dirty if k in _samples]
            _sample_dirty.difference_update(dirty)
            evs = list(_events)
            off = _offset
            rst = _restart.dump()
        con.executemany(
            "INSERT OR REPLACE INTO buckets(bucket,data) VALUES(?,?)",
            [(bk, json.dumps(b)) for bk, b in items],
        )
        con.executemany("INSERT OR REPLACE INTO samples(bucket,data) VALUES(?,?)", srows)
        con.execute("DELETE FROM events")
        con.executemany("INSERT INTO events(ts,kind,detail) VALUES(?,?,?)", evs)
        con.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('offset',?)", (str(off),))
        con.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('restart_state',?)", (rst,))
        # prune old buckets
        cutoff = time.time() - RETENTION_DAYS * 86400
        con.execute("DELETE FROM buckets WHERE bucket < ?", (cutoff,))
        con.execute("DELETE FROM samples WHERE bucket < ?", (cutoff,))
        _prom_fold_safe(con, cutoff)
        con.execute("DELETE FROM requests WHERE ts < ?", (cutoff,))
        con.execute("DELETE FROM kv_events WHERE ts < ?", (cutoff,))
        con.execute("DELETE FROM service_samples WHERE ts < ?", (cutoff,))
        con.execute("DELETE FROM service_events WHERE ts < ?", (cutoff,))
        con.commit()
        con.close()
    except Exception as e:
        with _lock:
            _sample_dirty.update(dirty)  # retry these rows next flush
        print("db flush error:", e)


def _flush_events():
    """Write the events table and the restart detector state now (small), so a
    transition seen just before the dashboard itself restarts is not lost."""
    try:
        con = _db()
        with _lock:
            evs = list(_events)
            rst = _restart.dump()
        with con:
            con.execute("DELETE FROM events")
            con.executemany("INSERT INTO events(ts,kind,detail) VALUES(?,?,?)", evs)
            con.execute("INSERT OR REPLACE INTO meta(k,v) VALUES('restart_state',?)", (rst,))
        con.close()
    except Exception as e:
        print("events flush error:", e)


def _prune_mem():
    cutoff = time.time() - RETENTION_DAYS * 86400
    for k in [k for k in _buckets if k < cutoff]:
        del _buckets[k]
    for k in [k for k in _samples if k < cutoff]:
        del _samples[k]
        _sample_dirty.discard(k)
    while _events and _events[0][0] < cutoff:
        _events.pop(0)


# ---------------- incremental metrics reader ----------------
def _read_new_metrics():
    """Read appended lines since _offset; fold into buckets. Handles truncation."""
    global _offset, _last_completion_ts, _last_build
    try:
        sz = os.path.getsize(METRICS_FILE)
        if sz < _offset:  # rotated/truncated
            _offset = 0
        if sz == _offset:
            return 0
        n = 0
        with open(METRICS_FILE, "rb") as f:
            f.seek(_offset)
            data = f.read()
            _offset = f.tell()
        buf = data.decode("utf-8", "replace")
        # if we didn't end on a newline, back off to last newline
        if not buf.endswith("\n"):
            cut = buf.rfind("\n")
            if cut >= 0:
                _offset -= len(buf.encode("utf-8")) - len(buf[: cut + 1].encode("utf-8"))
                buf = buf[: cut + 1]
        for line in buf.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
                _fold_request(rec)
                n += 1
                if isinstance(rec, dict) and isinstance(rec.get("upstream_build"), str):
                    _last_build = rec["upstream_build"] or _last_build
            except Exception:
                continue
            kv = _kv_row(rec, line)
            if kv is not None:
                _kv_pending.append(kv)
                continue
            row = _request_row(rec, line)
            if row is not None:
                _req_pending.append(row)
                if row[2] == "ok" and (_last_completion_ts is None or row[1] > _last_completion_ts):
                    _last_completion_ts = row[1]
        return n
    except Exception:
        return 0


# ---------------- requests table ----------------
# One row per chat turn record (status 'ok') and per turn_failed record
# (status 'failed') in metrics.jsonl. Only numbers and short ids are stored --
# never prompt or reply text (the metrics stream has none).
REQUEST_COLS = (
    "ts",
    "status",
    "fail_reason",
    "upstream_status",
    "route",
    "slot",
    "prefix",
    "dur_s",
    "queue_wait_ms",
    "ttft_s",
    "decode_tps",
    "prefill_tps",
    "prompt_n",
    "cache_n",
    "completion_n",
    "draft_n",
    "draft_n_accepted",
    "served",
    "stop_reason",
    "upstream_cache",
    "upstream_cache_miss_reason",
    "upstream_restore_ms",
    "upstream_restore_bytes",
    "upstream_snapshot_ms",
    "upstream_snapshot_bytes",
    "mem_available_start_mb",
    "mem_available_min_mb",
    "energy_turn_wh",
    "energy_fair_wh",
    "concurrency",
    "cacheram_restore",
    "restored_tokens",
)
_REQ_TEXT = {
    "status",
    "fail_reason",
    "route",
    "prefix",
    "served",
    "stop_reason",
    "upstream_cache",
    "upstream_cache_miss_reason",
}
_REQ_INT = {
    "upstream_status",
    "slot",
    "prompt_n",
    "cache_n",
    "completion_n",
    "draft_n",
    "draft_n_accepted",
    "upstream_restore_bytes",
    "upstream_snapshot_bytes",
    "cacheram_restore",
    "restored_tokens",
}
REQUESTS_DDL = (
    "CREATE TABLE IF NOT EXISTS requests(id INTEGER PRIMARY KEY, key TEXT UNIQUE, "
    + ", ".join(
        f"{c} {'TEXT' if c in _REQ_TEXT else 'INTEGER' if c in _REQ_INT else 'REAL'}"
        for c in REQUEST_COLS
    )
    + ")"
)
_REQ_INSERT = (
    f"INSERT OR IGNORE INTO requests(key, {', '.join(REQUEST_COLS)}) "
    f"VALUES(?{', ?' * len(REQUEST_COLS)})"
)
FAIL_FIELDS = (
    "upstream_status",
    "route",
    "slot",
    "prefix",
    "dur_s",
    "prompt_n",
)  # present on turn_failed
FILTERS = ("all", "miss", "slow", "failed")
_REQ_LATE_COLS = ("concurrency", "cacheram_restore", "restored_tokens")  # added after the first release; backfilled in place
# "prefill t/s" counts a turn only when it processed at least this many new
# tokens (prompt_n - cache_n): shorter prefills are fixed-cost dominated and a
# cache hit would otherwise look like free depth. One threshold for the card,
# the time series and the depth curve.
PREFILL_MIN_NEW = 2000
# depth curve: bins of prompt_n (context depth at request time), doubling edges
DEPTH_EDGES = (4096, 8192, 16384, 32768, 65536, 131072)
DEPTH_LABELS = ("<4K", "4-8K", "8-16K", "16-32K", "32-64K", "64-128K", ">=128K")
DEPTH_DECODE_MIN_COMPLETION = 64  # decode t/s of a shorter completion is noise
DEPTH_FEW = 3  # a bin with fewer turns is reported but flagged "few"
CONC_BUCKETS = ("1", "2", "3", "4+")


def _req_val(col, v):
    """Coerce one metrics value for the requests table; None if unusable."""
    if v is None or isinstance(v, bool):
        return None
    if col in _REQ_TEXT:
        return v[:64] if isinstance(v, str) else None
    if isinstance(v, int | float):
        if v != v or v in (float("inf"), float("-inf")):
            return None
        return int(v) if col in _REQ_INT else float(v)
    return None


def _request_row(d, line):
    """Metrics record -> (key, *REQUEST_COLS) tuple, or None for non-turn records.

    A turn record is any record without an "event" key and without a kv_* key
    (kv_adaptive save/restore events) that carries `route` or `served`; a
    `turn_failed` event is a failed row. Everything else is skipped.
    """
    if not isinstance(d, dict):
        return None
    ev = d.get("event")
    if ev == "turn_failed":
        status = "failed"
        if not d.get("reason"):
            return None
    elif ev is not None or any(str(k).startswith("kv_") for k in d):
        return None
    elif "route" in d or "served" in d:
        status = "ok"
    else:
        return None
    ep = _iso_epoch(d.get("ts")) if isinstance(d.get("ts"), str) else None
    if ep is None:
        return None
    rid = d.get("request_id")
    if isinstance(rid, str) and rid:
        key = f"{status}:{rid}:{int(ep)}"  # a client may reuse request ids
    else:
        key = "h:" + hashlib.sha1(line.encode("utf-8", "replace")).hexdigest()
    vals = []
    for c in REQUEST_COLS:
        if c == "ts":
            vals.append(ep)
        elif c == "status":
            vals.append(status)
        elif c == "fail_reason":
            vals.append(_req_val(c, d.get("reason")) if status == "failed" else None)
        elif status == "failed" and c not in FAIL_FIELDS:
            vals.append(None)
        elif c == "cacheram_restore":
            v = d.get(c)
            vals.append(int(v) if isinstance(v, bool) else None)
        else:
            vals.append(_req_val(c, d.get(c)))
    return (key, *vals)


# ---------------- kv_events table ----------------
# The proxy's own KV save/restore admin calls (kv_adaptive records), one row each.
# Numbers and a short prefix hash only; the snapshot file name is not stored.
KV_COLS = ("ts", "kind", "ok", "dur_s", "slot", "prefix", "bytes")
KV_DDL = (
    "CREATE TABLE IF NOT EXISTS kv_events(id INTEGER PRIMARY KEY, key TEXT UNIQUE, "
    "ts REAL, kind TEXT, ok INTEGER, dur_s REAL, slot INTEGER, prefix TEXT, bytes INTEGER)"
)
_KV_INSERT = (
    f"INSERT OR IGNORE INTO kv_events(key, {', '.join(KV_COLS)}) "
    f"VALUES(?{', ?' * len(KV_COLS)})"
)


def _kv_row(d, line):
    """kv_adaptive save/restore record -> (key, *KV_COLS) tuple, or None."""
    if not isinstance(d, dict) or d.get("kv_adaptive") not in ("save", "restore"):
        return None
    ep = _iso_epoch(d.get("ts")) if isinstance(d.get("ts"), str) else None
    if ep is None:
        return None
    key = "kv:" + hashlib.sha1(line.encode("utf-8", "replace")).hexdigest()
    pre = d.get("prefix")
    return (
        key,
        ep,
        d["kv_adaptive"],
        1 if d.get("ok") is True else 0,
        _req_val("dur_s", d.get("dur_s")),
        _req_val("slot", d.get("slot")),  # "slot" and "bytes" are integer columns
        pre[:64] if isinstance(pre, str) else None,
        _req_val("slot", d.get("bytes")),
    )


def _flush_requests():
    """Write queued request rows to SQLite. Call without holding _lock."""
    with _lock:
        rows = _req_pending[:]
        del _req_pending[:]
        kvs = _kv_pending[:]
        del _kv_pending[:]
    if not rows and not kvs:
        return
    try:
        con = _db()
        with con:
            con.executemany(_REQ_INSERT, rows)
            con.executemany(_KV_INSERT, kvs)
        con.close()
    except Exception as e:
        print("requests flush error:", e)
        with _lock:  # keep for the next attempt (bounded)
            _req_pending[:0] = rows
            del _req_pending[50000:]
            _kv_pending[:0] = kvs
            del _kv_pending[50000:]


def _rotated_metrics_files():
    """METRICS_FILE plus rotated siblings: .N and .N.gz (any order)."""
    out = [METRICS_FILE]
    for p in sorted(glob.glob(glob.escape(METRICS_FILE) + ".*")):
        suffix = p[len(METRICS_FILE) + 1 :]
        if suffix.endswith(".gz"):
            suffix = suffix[:-3]
        if suffix.isdigit():
            out.append(p)
    return out


def backfill_requests():
    """Idempotent: load the last RETENTION_DAYS of turn records from metrics.jsonl
    and its rotated siblings into the requests table. Safe on every start."""
    cutoff = time.time() - RETENTION_DAYS * 86400
    rows = []
    kvs = []
    for path in _rotated_metrics_files():
        try:
            opener = gzip.open if path.endswith(".gz") else open
            with opener(path, "rt", encoding="utf-8", errors="replace") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                        kv = _kv_row(rec, line)
                        row = None if kv is not None else _request_row(rec, line)
                    except Exception:
                        continue
                    if kv is not None and kv[1] >= cutoff:
                        kvs.append(kv)
                    if row is not None and row[1] >= cutoff:
                        rows.append(row)
        except Exception as e:  # missing/truncated file: keep what was read
            if os.path.exists(path):
                print("requests backfill: partial read of", path, e)
    try:
        con = _db()
        with con:
            con.executemany(_REQ_INSERT, rows)
            con.executemany(_KV_INSERT, kvs)
            # INSERT OR IGNORE skips rows stored before a column existed, so
            # fill those columns on existing rows (only where still NULL).
            for col in _REQ_LATE_COLS:
                i = 1 + REQUEST_COLS.index(col)
                con.executemany(
                    f"UPDATE requests SET {col}=? WHERE key=? AND {col} IS NULL",
                    [(r[i], r[0]) for r in rows if r[i] is not None],
                )
            _prom_fold_safe(con, cutoff)
            con.execute("DELETE FROM requests WHERE ts < ?", (cutoff,))
            con.execute("DELETE FROM kv_events WHERE ts < ?", (cutoff,))
        con.close()
        print(f"requests backfill: {len(rows)} rows, {len(kvs)} kv events seen")
    except Exception as e:
        print("requests backfill skipped:", e)


def request_series(window_sec, now=None):
    """Per-bucket request series for the charts, from the requests table.

    Buckets are bucket_width(window_sec) wide (the rule sample_series uses);
    buckets with no rows are omitted. `n` counts ok rows, `failed` failed rows.
    Percentiles follow window_stats (_median, _pctile); prefill only counts ok
    rows with prompt_n - cache_n >= PREFILL_MIN_NEW. cache_hit_pct is cached/prompt tokens,
    miss_pct is misses/classified rows (Gufo: upstream_cache == 'miss'; else
    served == 'cold'), miss_reasons maps reason -> count over the misses.
    """
    now = time.time() if now is None else now
    width = bucket_width(window_sec)
    cols = ", ".join(REQUEST_COLS)
    try:
        con = _db()
        try:
            cur = con.execute(
                f"SELECT {cols} FROM requests WHERE ts >= ? AND ts <= ?",
                (now - window_sec, now),
            )
            rows = [dict(zip(REQUEST_COLS, r, strict=True)) for r in cur]
        finally:
            con.close()
    except Exception as e:
        print("request_series error:", e)
        return []
    groups = {}
    for r in rows:
        groups.setdefault(int(r["ts"] // width) * width, []).append(r)

    def pair(vals, d):
        return _r(_median(vals), d), _r(_pctile(vals, 95), d)

    # llama.cpp: restore time comes from the proxy's own kv_adaptive events
    kvg = None
    if _restore_source([r for r in rows if r["status"] == "ok"]) == "proxy":
        kvg = {}
        for k in _kv_rows(now - window_sec, now):
            if k["kind"] == "restore" and k["ok"] and k["dur_s"] is not None:
                kvg.setdefault(int(k["ts"] // width) * width, []).append(k["dur_s"] * 1000.0)

    pts = []
    for t in sorted(groups):
        g = groups[t]
        ok = [r for r in g if r["status"] == "ok"]
        dec = [r["decode_tps"] for r in ok if r["decode_tps"]]
        pre = [
            r["prefill_tps"]
            for r in ok
            if r["prefill_tps"]
            and r["prompt_n"] is not None
            and r["cache_n"] is not None
            and r["prompt_n"] - r["cache_n"] >= PREFILL_MIN_NEW
        ]
        ttft = [r["ttft_s"] for r in ok if r["ttft_s"] is not None]
        rst = [r["upstream_restore_ms"] for r in ok if r["upstream_restore_ms"] is not None]
        pr = [r for r in ok if r["prompt_n"] is not None and r["cache_n"] is not None]
        pt = sum(r["prompt_n"] for r in pr)
        ct = sum(r["cache_n"] for r in pr)
        cls = []  # (is_miss, reason)
        for r in ok:
            if r["upstream_cache"] is not None:
                cls.append((r["upstream_cache"] == "miss", r["upstream_cache_miss_reason"]))
            elif r["served"] in ("warm", "cold"):
                cls.append((r["served"] == "cold", r["upstream_cache_miss_reason"]))
        reasons = collections.Counter((why or "unknown") for miss, why in cls if miss)
        dn = sum(r["draft_n"] for r in ok if r["draft_n"] and r["draft_n"] > 0)
        da = sum(r["draft_n_accepted"] or 0 for r in ok if r["draft_n"] and r["draft_n"] > 0)
        d50, d95 = pair(dec, 2)
        p50, p95 = pair(pre, 2)
        t50, t95 = pair(ttft, 3)
        r50, r95 = pair(kvg.get(t, []) if kvg is not None else rst, 1)
        pts.append(
            {
                "t": t,
                "n": len(ok),
                "failed": len(g) - len(ok),
                "decode_p50": d50,
                "decode_p95": d95,
                "prefill_p50": p50,
                "prefill_p95": p95,
                "ttft_p50": t50,
                "ttft_p95": t95,
                "restore_ms_p50": r50,
                "restore_ms_p95": r95,
                "cache_hit_pct": _r(100.0 * ct / pt, 1) if pt else None,
                "miss_pct": _r(100.0 * sum(1 for m, _ in cls if m) / len(cls), 1) if cls else None,
                "draft_accept_pct": _r(100.0 * da / dn, 1) if dn else None,
                "miss_reasons": dict(reasons),
            }
        )
    return pts


def depth_bin(prompt_n):
    """Index into DEPTH_LABELS for a context depth, or None when unknown."""
    if prompt_n is None:
        return None
    i = 0
    while i < len(DEPTH_EDGES) and prompt_n >= DEPTH_EDGES[i]:
        i += 1
    return i


def conc_bucket(c):
    """A turn's mean concurrency -> "1", "2", "3", "4+" (nearest whole slot), "?" if unknown."""
    if c is None:
        return "?"
    return CONC_BUCKETS[max(0, min(len(CONC_BUCKETS) - 1, int(c + 0.5) - 1))]


def _depth_bins(groups):
    """{bin index: [values]} -> one dict per DEPTH_LABELS bin (n and p25/p50/p75)."""
    out = []
    for i in range(len(DEPTH_LABELS)):
        vals = groups.get(i, [])
        out.append(
            {
                "n": len(vals),
                "p25": _r(_pctile(vals, 25), 2),
                "p50": _r(_median(vals), 2),
                "p75": _r(_pctile(vals, 75), 2),
            }
        )
    return out


def depth_series(window_sec, now=None):
    """Decode and prefill speed against context depth, from the requests table.

    Ok rows of the window are binned by prompt_n (DEPTH_EDGES, labels
    DEPTH_LABELS). decode: rows with decode_tps > 0 and completion_n >=
    DEPTH_DECODE_MIN_COMPLETION; on a box with more than one slot the decode
    series is split by conc_bucket(concurrency) so regimes do not mix (one
    series "all" otherwise). prefill: rows with prefill_tps > 0 and prompt_n -
    cache_n >= PREFILL_MIN_NEW (the Prefill card's rule). Every series carries
    one entry per bin ({n, p25, p50, p75}; percentiles null when n is 0); a bin
    with n below DEPTH_FEW is for the page to flag. Series with no rows are
    omitted, so an empty window gives empty series lists.
    """
    now = time.time() if now is None else now
    try:
        con = _db()
        try:
            cur = con.execute(
                "SELECT prompt_n, cache_n, completion_n, decode_tps, prefill_tps, concurrency "
                "FROM requests WHERE ts >= ? AND ts <= ? AND status = 'ok' "
                "AND prompt_n IS NOT NULL",
                (now - window_sec, now),
            )
            rows = cur.fetchall()
        finally:
            con.close()
    except Exception as e:
        print("depth_series error:", e)
        rows = []
    split = _slot_count() > 1
    dec = {}
    pre = {}
    n_dec = n_pre = 0
    for prompt_n, cache_n, completion_n, decode_tps, prefill_tps, conc in rows:
        b = depth_bin(prompt_n)
        if decode_tps and decode_tps > 0 and (completion_n or 0) >= DEPTH_DECODE_MIN_COMPLETION:
            key = conc_bucket(conc) if split else "all"
            dec.setdefault(key, {}).setdefault(b, []).append(decode_tps)
            n_dec += 1
        if (
            prefill_tps
            and prefill_tps > 0
            and cache_n is not None
            and prompt_n - cache_n >= PREFILL_MIN_NEW
        ):
            pre.setdefault(b, []).append(prefill_tps)
            n_pre += 1
    order = ("all", *CONC_BUCKETS, "?")
    return {
        "window_sec": window_sec,
        "edges": list(DEPTH_EDGES),
        "bins": list(DEPTH_LABELS),
        "few_below": DEPTH_FEW,
        "decode": {
            "n": n_dec,
            "min_completion_n": DEPTH_DECODE_MIN_COMPLETION,
            "split": "concurrency" if split else None,
            "series": [{"key": k, "bins": _depth_bins(dec[k])} for k in order if k in dec],
        },
        "prefill": {
            "n": n_pre,
            "min_new_tokens": PREFILL_MIN_NEW,
            "series": [{"key": "all", "bins": _depth_bins(pre)}] if pre else [],
        },
    }


def _parse_req_params(q, now=None):
    """Query dict (parse_qs shape) -> (params, None) or (None, error message)."""

    def one(name, default):
        v = q.get(name)
        return default if not v else v[0]

    try:
        window = int(one("window", "3600"))
        offset = int(one("offset", "0"))
        limit = int(one("limit", "50"))
    except ValueError:
        return None, "window, offset and limit must be integers"
    now = time.time() if now is None else now
    rng = {}
    for name in ("from", "to"):
        raw = one(name, None)
        if raw is None:
            continue
        try:
            v = float(raw)
        except ValueError:
            return None, "from and to must be epoch seconds"
        if not math.isfinite(v):
            return None, "from and to must be epoch seconds"
        rng[name] = v
    lo = now - RETENTION_DAYS * 86400
    if rng:
        # clamp to retention: [now - 8 d, now]; a missing end is the window edge / now
        t_from = max(
            lo, min(rng.get("from", now - max(300, min(window, RETENTION_DAYS * 86400))), now)
        )
        t_to = max(lo, min(rng.get("to", now), now))
        if t_from > t_to:
            return None, "from must not be after to"
    else:
        t_from = t_to = None
    flt = one("filter", "all")
    if flt not in FILTERS:
        return None, "filter must be one of " + ", ".join(FILTERS)
    route = one("route", None)
    if route is not None and len(route) > 200:
        return None, "route too long"
    return {
        "window": max(300, min(window, RETENTION_DAYS * 86400)),
        "offset": max(0, min(offset, 10_000_000)),
        "limit": max(1, min(limit, 200)),
        "filter": flt,
        "route": route,
        "from": t_from,
        "to": t_to,
    }, None


def query_requests(q, now=None):
    """GET /api/requests logic -> (http_code, json-able dict)."""
    now = time.time() if now is None else now
    p, err = _parse_req_params(q, now)
    if err:
        return 400, {"error": err}
    where = ["ts >= ?"]
    args = [now - p["window"]]
    if p["from"] is not None:
        # an explicit time range replaces the window for row selection (the
        # window still defines the "slow" threshold below)
        where = ["ts >= ? AND ts <= ?"]
        args = [p["from"], p["to"]]
    if p["route"] is not None:
        where.append("route = ?")
        args.append(p["route"])
    if p["filter"] == "miss":
        where.append("status = 'ok' AND served IS NOT NULL AND served != 'warm'")
    elif p["filter"] == "failed":
        where.append("status = 'failed'")
    cols = ", ".join(REQUEST_COLS)
    try:
        con = _db()
        try:
            # p95 of ttft_s over the whole window (all routes), same method
            # as the rest of the dashboard (_pctile). Also returned as
            # slow_ttft_s so the page can flag slow rows.
            tt = [
                r[0]
                for r in con.execute(
                    "SELECT ttft_s FROM requests WHERE ts >= ? AND status='ok' "
                    "AND ttft_s IS NOT NULL",
                    (now - p["window"],),
                )
            ]
            p95 = _pctile(tt, 95)
            if p["filter"] == "slow":
                if p95 is None:
                    where.append("0")
                else:
                    where.append("status = 'ok' AND ttft_s > ?")
                    args.append(p95)
            w = " AND ".join(f"({x})" for x in where)
            total = con.execute(f"SELECT COUNT(*) FROM requests WHERE {w}", args).fetchone()[0]
            cur = con.execute(
                f"SELECT {cols} FROM requests WHERE {w} ORDER BY ts DESC, id DESC LIMIT ? OFFSET ?",
                [*args, p["limit"], p["offset"]],
            )
            rows = []
            for r in cur:
                d = dict(zip(REQUEST_COLS, r, strict=True))
                pn, cn = d["prompt_n"], d["cache_n"]
                d["new_tokens"] = max(0, pn - cn) if pn is not None and cn is not None else None
                d["cached_pct"] = round(100 * cn / pn, 1) if pn and cn is not None else None
                rows.append(d)
        finally:
            con.close()
    except Exception as e:
        return 500, {"error": str(e)}
    out = {"total": total, "window_sec": p["window"], "slow_ttft_s": p95, "rows": rows}
    if p["from"] is not None:
        out["from"], out["to"] = p["from"], p["to"]
    return 200, out


# ---------------- window cards ----------------
def drafter_label(config_id=None):
    """Draft-accept card label: DASH_DRAFTER, else MTP / DFlash2 / Draft by config id."""
    if DRAFTER:
        return DRAFTER
    cid = (read_config_id() if config_id is None else config_id or "").lower()
    if "mtp" in cid:
        return "MTP"
    if "dflash2" in cid:
        return "DFlash2"
    return "Draft"


def _slot_count():
    """Slots on this box: `slots` from the proxy config (DASH_SLOTPIN_CFG), so the
    answer does not depend on upstream state; only when the config gives none, the
    length of the last /slots list the collector saw."""
    n = read_config_slots()
    if n is not None:
        return n
    with _lock:
        return len(_live.get("slots") or [])


def _median(vals):
    if not vals:
        return None
    s = sorted(vals)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def _top(vals):
    """Most common non-empty value (ties: alphabetical), or None."""
    c = collections.Counter(v for v in vals if v)
    return min(c.items(), key=lambda kv: (-kv[1], kv[0]))[0] if c else None


def _r(v, d=2):
    return None if v is None else round(v, d)


def _restore_source(ok):
    """"upstream" (Gufo restore fields on the turn) or "proxy" (the proxy's own
    kv_adaptive events): the kind of the most recent ok turn that shows either."""
    last = None
    for r in ok:
        if r["upstream_cache"] is not None:
            k = "upstream"
        elif r["served"] in ("warm", "cold"):
            k = "proxy"
        else:
            continue
        if last is None or r["ts"] >= last[0]:
            last = (r["ts"], k)
    return last[1] if last else "upstream"


def _kv_rows(t0, t1=None):
    """kv_events rows with t0 <= ts (<= t1) as dicts; [] on any error."""
    try:
        con = _db()
        try:
            q, a = "SELECT " + ", ".join(KV_COLS) + " FROM kv_events WHERE ts >= ?", [t0]
            if t1 is not None:
                q, a = q + " AND ts <= ?", [t0, t1]
            return [dict(zip(KV_COLS, r, strict=True)) for r in con.execute(q, a)]
        finally:
            con.close()
    except Exception as e:
        print("kv_events read error:", e)
        return []


def window_stats(window_sec, now=None):
    """Every card value for one window, from the requests table.

    Exact medians (mean of the two middle values for even n) and p95 (the
    dashboard's _pctile, the same one the turn list's "slow" filter uses) are
    computed here from the selected rows. Same keys for every window; a measure
    with no data is None. Live (900 s) and longer windows share this function.
    """
    now = time.time() if now is None else now
    cols = ", ".join(REQUEST_COLS)
    try:
        con = _db()
        try:
            cur = con.execute(f"SELECT {cols} FROM requests WHERE ts >= ?", (now - window_sec,))
            rows = [dict(zip(REQUEST_COLS, r, strict=True)) for r in cur]
        finally:
            con.close()
    except Exception as e:
        print("window_stats error:", e)
        rows = []
    ok = [r for r in rows if r["status"] == "ok"]
    bad = [r for r in rows if r["status"] == "failed"]

    def col(rs, c):
        return [r[c] for r in rs if r[c] is not None]

    def pq(vals, d=2):
        return {"p50": _r(_median(vals), d), "p95": _r(_pctile(vals, 95), d), "n": len(vals)}

    dec = [r["decode_tps"] for r in ok if r["decode_tps"]]
    pre = [
        r["prefill_tps"]
        for r in ok
        if r["prefill_tps"]
        and r["prompt_n"] is not None
        and r["cache_n"] is not None
        and r["prompt_n"] - r["cache_n"] >= PREFILL_MIN_NEW
    ]
    ttft = col(ok, "ttft_s")
    total = len(rows)
    out = {
        "window_sec": window_sec,
        "decode": pq(dec),
        "prefill": pq(pre),
        "ttft": {
            "p50": _r(_median(ttft), 3),
            "p95": _r(_pctile(ttft, 95), 3),
            "n": len(ttft),
            "queue_wait_ms_p50": _r(_median(col(ok, "queue_wait_ms")), 1),
        },
        "requests": {
            "count": total if total else None,
            "per_hour": _r(total * 3600.0 / window_sec, 2) if total and window_sec else None,
        },
    }

    prop = sum(r["draft_n"] for r in ok if r["draft_n"] is not None and r["draft_n"] > 0)
    acc = sum(r["draft_n_accepted"] or 0 for r in ok if r["draft_n"])
    out["draft"] = {
        "drafter": drafter_label(),
        "accepted": acc if prop else None,
        "proposed": prop if prop else None,
        "pct": _r(100.0 * acc / prop, 1) if prop else None,
    }

    conc = None
    if _slot_count() > 1:
        cv = col(ok, "concurrency")
        agg = [
            r["decode_tps"] * r["concurrency"] for r in ok if r["decode_tps"] and r["concurrency"]
        ]
        conc = {
            "mean": _r(sum(cv) / len(cv), 2) if cv else None,
            "peak": _r(max(cv), 2) if cv else None,
            "agg_decode_tps": _r(sum(agg) / len(agg), 1) if agg else None,
            "n": len(cv),
        }
    out["concurrency"] = conc

    pr = [r for r in ok if r["prompt_n"] is not None and r["cache_n"] is not None]
    pt, ct = sum(r["prompt_n"] for r in pr), sum(r["cache_n"] for r in pr)
    out["cache_hit"] = {
        "pct": _r(100.0 * ct / pt, 1) if pt else None,
        "cached_tokens": ct if pt else None,
        "prompt_tokens": pt if pt else None,
    }

    gufo = [r for r in ok if r["upstream_cache"] is not None]
    cs = {
        "kind": None,
        "memory": None,
        "disk": None,
        "warm": None,
        "cold": None,
        "miss": None,
        "miss_pct": None,
        "top_miss_reason": None,
        "n": 0,
    }
    if gufo:
        mem = sum(1 for r in gufo if r["upstream_cache"] == "memory")
        dsk = sum(1 for r in gufo if r["upstream_cache"] == "disk")
        mis = sum(1 for r in gufo if r["upstream_cache"] == "miss")
        n = mem + dsk + mis
        cs.update(
            kind="gufo",
            memory=mem,
            disk=dsk,
            warm=mem + dsk,
            cold=mis,
            miss=mis,
            n=n,
            miss_pct=_r(100.0 * mis / n, 1) if n else None,
            top_miss_reason=_top(
                r["upstream_cache_miss_reason"] for r in gufo if r["upstream_cache"] == "miss"
            ),
        )
    else:
        sv = [r for r in ok if r["served"] in ("warm", "cold")]
        if sv:
            w = sum(1 for r in sv if r["served"] == "warm")
            c = len(sv) - w
            cs.update(
                kind="llamacpp",
                warm=w,
                cold=c,
                miss=c,
                n=len(sv),
                miss_pct=_r(100.0 * c / len(sv), 1),
                top_miss_reason=_top(
                    r["upstream_cache_miss_reason"] for r in sv if r["served"] == "cold"
                ),
            )
    out["cache_source"] = cs

    if _restore_source(ok) == "proxy":
        kv = _kv_rows(now - window_sec)
        rest = [k for k in kv if k["kind"] == "restore"]
        saves = [k for k in kv if k["kind"] == "save"]
        rms = [k["dur_s"] * 1000.0 for k in rest if k["ok"] and k["dur_s"] is not None]
        sms = [k["dur_s"] * 1000.0 for k in saves if k["ok"] and k["dur_s"] is not None]
        sbytes = [k["bytes"] for k in saves if k["ok"] and k["bytes"] is not None]
        ram = [r for r in ok if r["cacheram_restore"]]
        out["restore"] = {
            "source": "proxy",
            "p50": _r(_median(rms), 1),
            "p95": _r(_pctile(rms, 95), 1),
            "n": len(rms),
            "misses": sum(1 for k in rest if not k["ok"]),
            "save_ms_p50": _r(_median(sms), 1),
            "saves": sum(1 for k in saves if k["ok"]),
            "save_failures": sum(1 for k in saves if not k["ok"]),
            "snapshot_ms_p50": _r(_median(sms), 1),
            "snapshot_bytes_p50": _r(_median(sbytes), 0),
            "cacheram_restores": len(ram),
            "cacheram_tokens": sum(r["restored_tokens"] or 0 for r in ram),
        }
    else:
        rs = col(ok, "upstream_restore_ms")
        out["restore"] = {
            "source": "upstream",
            "p50": _r(_median(rs), 1),
            "p95": _r(_pctile(rs, 95), 1),
            "n": len(rs),
            "snapshot_ms_p50": _r(_median(col(ok, "upstream_snapshot_ms")), 1),
            "snapshot_bytes_p50": _r(_median(col(ok, "upstream_snapshot_bytes")), 0),
        }

    out["failures"] = {
        "count": len(bad) if total else None,
        "pct": _r(100.0 * len(bad) / total, 1) if total else None,
        "top_reason": _top(r["fail_reason"] for r in bad),
    }

    er = [
        (r["energy_fair_wh"] if r["energy_fair_wh"] is not None else r["energy_turn_wh"], r)
        for r in ok
        if r["energy_fair_wh"] is not None or r["energy_turn_wh"] is not None
    ]
    wh = sum(e for e, _ in er)
    gen = sum(r["completion_n"] or 0 for _, r in er)
    out["energy"] = {
        "wh_per_request": _r(wh / len(er), 3) if er else None,
        "wh_per_1k_tokens": _r(wh * 1000.0 / gen, 3) if er and gen else None,
        "n": len(er),
    }
    return out


# ---------------- collector thread ----------------
def collector():
    global _last_build
    last_flush = 0
    if _last_build is None:  # the build the proxy last recorded, from before we started
        for rec in reversed(tail_metrics()):
            if isinstance(rec.get("upstream_build"), str) and rec["upstream_build"]:
                _last_build = rec["upstream_build"]
                break
    while True:
        now = time.time()
        slots_ok = False
        slots_new = None
        try:
            slots_new = _get_json(UPSTREAM + "/slots", timeout=8)
            if isinstance(slots_new, dict):
                slots_new = slots_new.get("slots", [])
            # whitelist fields now so prompt text never lives past this line
            slots_new = [f for f in map(_slot_fields, slots_new) if f is not None]
            slots_ok = True
        except Exception:
            slots_ok = False
        energy_ok = False
        energy = None
        if ENERGY_URL:
            try:
                txt = urllib.request.urlopen(ENERGY_URL, timeout=6).read().decode()
                energy = _parse_energy(txt)
                energy_ok = True
                if "total_energy" in energy:
                    _energy_hist.append((now, energy["total_energy"]))
            except Exception:
                energy = None  # no sample this cycle: never re-fold the last reading as fresh
        mem = read_meminfo() or _live.get("mem")
        # same /sys amdgpu GTT counter the proxy puts in its turn records
        gtt_now = sysmem.sample_mem().get("gtt_used_mb")
        if mem is not None or gtt_now is not None:
            mem = dict(mem or {}, gtt_used_mb=gtt_now)
        temps = read_temps()
        proxy_up = _tcp_up(PROXY_ADDR)
        counters = _read_upstream_counters() if slots_ok else {}
        cfg_id = read_config_id()

        with _lock:
            _read_new_metrics()
            _fold_sample(energy, mem, temps, now)
            _fold_sample_v2(energy, mem, temps, now)
            if energy_ok:
                _live["energy_ts"] = now
            _temp_hist.append((now, temps.get("cpu_c"), temps.get("gpu_c"), temps.get("nvme_c")))
            # upstream down / up (restart) events
            n_ev = len(_events)
            _restart_step(now, slots_ok, counters, cfg_id)
            _stall_step(now, slots_ok, slots_new, _last_completion_ts)
            new_events = len(_events) > n_ev
            _prune_mem()
            if energy_ok:
                _live["energy"] = energy  # on failure keep the last reading, flagged stale
            upd = {
                "slots_ok": bool(slots_ok),
                "energy_ok": energy_ok,
                "mem": mem,
                "temps": temps,
                "proxy_up": proxy_up,
                "poll_ts": now,
            }
            if slots_ok:
                upd["slots"] = slots_new
            _live.update(upd)

        _flush_requests()
        if new_events:
            _flush_events()
        if now - last_flush > 60:
            _flush_db()
            last_flush = now
        time.sleep(POLL_SEC)


# ---------------- side services (DASH_SERVICES) ----------------
# Other model servers on the box that clients call directly, not through the
# proxy. Each configured service gets its own poller thread (so a slow or dead
# one never holds up the main collector or the others) that reads /health,
# /v1/models and /metrics with short timeouts and keeps one sample row per
# service per minute (the newest poll of that minute) with the cumulative
# counters. Window figures are deltas between those rows.
SERVICE_SAMPLES_DDL = """CREATE TABLE IF NOT EXISTS service_samples(
    name TEXT, minute INTEGER, ts REAL, up INTEGER, model TEXT, kind TEXT,
    requests TEXT, documents REAL, tokens REAL, seconds_sum REAL, seconds_count REAL,
    buckets TEXT, in_flight REAL, device_lost REAL, last_request_ts REAL, start_time REAL,
    PRIMARY KEY(name, minute))"""
_SVC_COLS = (
    "ts",
    "up",
    "model",
    "kind",
    "requests",
    "documents",
    "tokens",
    "seconds_sum",
    "seconds_count",
    "buckets",
    "in_flight",
    "device_lost",
    "last_request_ts",
    "start_time",
)
# gufo_<kind>_<family>{labels} value; <kind> is whatever the server calls its task
_SVC_LINE = re.compile(
    r"^gufo_([a-z0-9_]+?)_(requests_total|request_seconds_bucket|request_seconds_sum"
    r"|request_seconds_count|documents_total|input_tokens_total|requests_in_flight)"
    r"(?:\{([^}]*)\})?\s+(\S+)"
)
_SVC_LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')
_SVC_DEVICE_LOST = re.compile(r"^gufo_device_lost_total(?:\{[^}]*\})?\s+(\S+)")
_SVC_START = re.compile(r"^process_start_time_seconds(?:\{[^}]*\})?\s+(\S+)")
SERVICE_MODELS_MAX = 64 << 10  # bytes read from /v1/models
SERVICE_DETAIL_MAX = 60  # characters kept of /health's `detail`
SERVICE_METRICS_MAX = 1 << 20  # bytes read from /metrics; a longer page is ignored, not truncated
_svc_live = {}  # name -> {"up", "model", "kind", "in_flight", "has_metrics", "poll_ts"}
_svc_track = {}  # name -> {"prev": last metrics seen, "up": last state, "last_req": epoch}


def _le_key(le):
    """Canonical text for a histogram bound ('+Inf', or the float's repr)."""
    try:
        v = float(le)
    except ValueError:
        return None
    return "+Inf" if v == math.inf else repr(v)


def _parse_service_metrics(txt):
    """A side service's Prometheus text -> its request counters, or {} if none.

    Reads the families `gufo_<kind>_requests_total{status}`,
    `gufo_<kind>_request_seconds_{bucket,sum,count}`, `gufo_<kind>_documents_total`,
    `gufo_<kind>_input_tokens_total`, `gufo_<kind>_requests_in_flight` and
    `gufo_device_lost_total`, for any <kind>; several kinds on one server are
    summed; their latency histograms only when every kind has the same bucket
    bounds (otherwise `buckets` is empty and the quantiles are unknown). A
    requests_total without a status label counts as `ok`. A generic
    `process_start_time_seconds`, when present, is kept as `start_time` (a change
    in it marks a restart).
    """
    out = {"requests": {}, "buckets": {}, "documents": None, "tokens": None, "seconds_sum": None,
           "seconds_count": None, "in_flight": None, "device_lost": None, "start_time": None}
    kinds = []
    kb = {}  # kind -> {le: count}
    found = False

    def add(key, v):
        out[key] = v if out[key] is None else out[key] + v

    for line in (txt or "").splitlines():
        line = line.strip()
        m = _SVC_START.match(line)
        if m:
            try:
                v = float(m.group(1))
            except ValueError:
                continue
            if math.isfinite(v):
                out["start_time"] = v
            continue
        m = _SVC_DEVICE_LOST.match(line)
        if m:
            try:
                v = float(m.group(1))
            except ValueError:
                continue
            if math.isfinite(v):
                add("device_lost", v)
            continue
        m = _SVC_LINE.match(line)
        if not m:
            continue
        kind, fam, labels, val = m.groups()
        try:
            v = float(val)
        except ValueError:
            continue
        if not math.isfinite(v):
            continue
        lab = dict(_SVC_LABEL.findall(labels or ""))
        found = True
        if kind not in kinds:
            kinds.append(kind)
        if fam == "requests_total":
            st = lab.get("status") or "ok"
            out["requests"][st] = out["requests"].get(st, 0.0) + v
        elif fam == "request_seconds_bucket":
            le = _le_key(lab.get("le", ""))
            if le is not None:
                d = kb.setdefault(kind, {})
                d[le] = d.get(le, 0.0) + v
        elif fam == "request_seconds_sum":
            add("seconds_sum", v)
        elif fam == "request_seconds_count":
            add("seconds_count", v)
        elif fam == "documents_total":
            add("documents", v)
        elif fam == "input_tokens_total":
            add("tokens", v)
        else:
            add("in_flight", v)
    if not found:
        return {}
    if len({frozenset(d) for d in kb.values()}) == 1:  # identical bounds (or a single kind)
        for d in kb.values():
            for le, v in d.items():
                out["buckets"][le] = out["buckets"].get(le, 0.0) + v
    out["kind"] = "+".join(kinds)
    return out


def _svc_get(url, limit, timeout):
    """GET -> body bytes, None when longer than `limit`. Raises on HTTP errors."""
    with urllib.request.urlopen(url, timeout=timeout) as r:
        body = r.read(limit + 1)
    return None if len(body) > limit else body


def _svc_detail(url, timeout):
    """The optional short `detail` text of a JSON /health answer, else None.

    Reads what has arrived piece by piece and gives up past `timeout` or
    SERVICE_MODELS_MAX, so a body that trickles or never ends can't hold the poller."""
    try:
        deadline = time.monotonic() + timeout
        body = b""
        with urllib.request.urlopen(url, timeout=timeout) as r:
            while chunk := r.read1(8192):
                body += chunk
                if len(body) > SERVICE_MODELS_MAX or time.monotonic() > deadline:
                    return None
        d = json.loads(body).get("detail")
    except Exception:
        return None
    return d.strip()[:SERVICE_DETAIL_MAX] or None if isinstance(d, str) else None


def _svc_poll(url, timeout=SERVICE_TIMEOUT_S):
    """One read-only poll of a side service -> {"up", "model", "m"[, "detail"]}.

    up: /health decides (2xx = up, any other answer or no answer = down); only
    when the service has no /health route (404, 405, 501) does an answer from
    /v1/models count as up. m: parsed /metrics ({} when the service has none, it
    is not recognised or it is longer than SERVICE_METRICS_MAX). The whole poll
    stops trying further endpoints after 2 x timeout."""
    base = url.rstrip("/")
    deadline = time.monotonic() + 2 * timeout

    def left():
        return min(timeout, deadline - time.monotonic())

    up = False
    no_health = False
    try:
        with urllib.request.urlopen(base + "/health", timeout=timeout) as r:
            up = 200 <= r.status < 300
    except urllib.error.HTTPError as e:
        no_health = e.code in (404, 405, 501)
    except Exception:
        pass
    model = None
    if (up or no_health) and left() > 0:
        try:
            body = _svc_get(base + "/v1/models", SERVICE_MODELS_MAX, left())
            j = json.loads(body) if body is not None else None
            data = j.get("data") if isinstance(j, dict) else None
            if isinstance(data, list) and data and isinstance(data[0], dict):
                mid = data[0].get("id")
                model = str(mid)[:200] if mid is not None else None
            if no_health:
                up = True
        except Exception:
            pass
    m = {}
    if up and left() > 0:
        try:
            body = _svc_get(base + "/metrics", SERVICE_METRICS_MAX, left())
            if body is not None:
                m = _parse_service_metrics(body.decode("utf-8", "replace"))
        except Exception:
            m = {}
    out = {"up": up, "model": model, "m": m}
    # asked for again, last and on its own, so a slow body can't cost the reads above
    if up and not no_health and left() > 0:
        detail = _svc_detail(base + "/health", min(1, left()))
        if detail:
            out["detail"] = detail
    return out


def _svc_total(m):
    return sum(m["requests"].values()) if m and m.get("requests") else None


def _svc_init(name):
    """Restore a service's tracking (last counters, state, last request) from its newest row."""
    tr = {"prev": None, "up": None, "last_req": None}
    try:
        con = _db()
        try:
            r = con.execute(
                f"SELECT {', '.join(_SVC_COLS)} FROM service_samples WHERE name=? "
                "ORDER BY ts DESC LIMIT 1",
                (name,),
            ).fetchone()
            if r is not None:
                row = _svc_row(r)
                tr["up"] = bool(row["up"])
                tr["last_req"] = row["last_request_ts"]
                prev = con.execute(
                    f"SELECT {', '.join(_SVC_COLS)} FROM service_samples WHERE name=? "
                    "AND requests IS NOT NULL ORDER BY ts DESC LIMIT 1",
                    (name,),
                ).fetchone()
                if prev is not None:
                    p = _svc_row(prev)
                    tr["prev"] = {k: p[k] for k in _SVC_FLAT_SRC}
        finally:
            con.close()
    except Exception as e:
        print("service init skipped:", e)
    with _lock:
        _svc_track[name] = tr
    return tr


_SVC_FLAT_SRC = ("requests", "buckets", "documents", "tokens", "seconds_sum", "seconds_count",
                 "device_lost", "start_time")


def _svc_record(name, res, now):
    """Fold one poll: live state, last-request tracking, up/down events, the minute row."""
    with _lock:
        tr = _svc_track.setdefault(name, {"prev": None, "up": None, "last_req": None})
        up = bool(res.get("up"))
        m = res.get("m") or {}
        event = None
        if tr["up"] is not None and tr["up"] != up:
            event = "up" if up else "down"
        tr["up"] = up
        if m:
            cur, prev = _svc_total(m), _svc_total(tr["prev"])
            restarted = cur is not None and prev is not None and cur < prev
            st0, st1 = (tr["prev"] or {}).get("start_time"), m.get("start_time")
            if st0 is not None and st1 is not None and st0 != st1:
                restarted = True
            if cur is not None and prev is not None and (
                (cur > prev and not restarted) or (restarted and cur > 0)
            ):
                tr["last_req"] = now
            tr["prev"] = {k: m.get(k) for k in _SVC_FLAT_SRC}
        _svc_live[name] = {
            "up": up,
            "model": res.get("model"),
            "kind": m.get("kind"),
            "in_flight": m.get("in_flight"),
            "detail": res.get("detail"),
            "has_metrics": bool(m),
            "poll_ts": now,
        }
        row = (
            name,
            int(now // SAMPLE_SEC) * SAMPLE_SEC,
            now,
            1 if up else 0,
            res.get("model"),
            m.get("kind"),
            json.dumps(m["requests"]) if m else None,
            m.get("documents"),
            m.get("tokens"),
            m.get("seconds_sum"),
            m.get("seconds_count"),
            json.dumps(m["buckets"]) if m else None,
            m.get("in_flight"),
            m.get("device_lost"),
            tr["last_req"],
            m.get("start_time"),
        )
    try:
        con = _db()
        with con:
            con.execute(
                "INSERT OR REPLACE INTO service_samples(name, minute, "
                + ", ".join(_SVC_COLS)
                + ") VALUES(" + ", ".join("?" * (len(_SVC_COLS) + 2)) + ")",
                row,
            )
            if event:
                con.execute(
                    "INSERT INTO service_events(ts, name, kind) VALUES(?, ?, ?)", (now, name, event)
                )
        con.close()
    except Exception as e:
        print("service sample error:", e)


def service_collector(name, url):
    """Poller thread for one side service (started only when DASH_SERVICES is set)."""
    _svc_init(name)
    while True:
        try:
            now = time.time()
            try:
                res = _svc_poll(url)
            except Exception:
                res = {"up": False, "model": None, "m": {}}
            _svc_record(name, res, now)
        except Exception as e:  # never let one bad poll end the thread
            print(f"service {name} poll error:", e)
        time.sleep(SERVICE_POLL_SEC)


def start_service_collectors():
    """One daemon thread per configured service; none (and no polling) when unset."""
    for name, url in SERVICES:
        threading.Thread(target=service_collector, args=(name, url), daemon=True).start()


def _svc_row(r):
    d = dict(zip(_SVC_COLS, r, strict=True))
    for k in ("requests", "buckets"):
        try:
            v = json.loads(d[k]) if d[k] else None
        except Exception:
            v = None
        d[k] = v if isinstance(v, dict) else None
    return d


def _svc_flat(row):
    """A sample row's counters as one flat {key: value} dict (missing ones skipped)."""
    out = {}
    for st, v in (row.get("requests") or {}).items():
        out["req:" + st] = v
    for le, v in (row.get("buckets") or {}).items():
        out["le:" + le] = v
    for k in ("documents", "tokens", "seconds_sum", "seconds_count", "device_lost"):
        if row.get(k) is not None:
            out[k] = row[k]
    return out  # start_time is not a counter: _svc_delta compares it separately


def _svc_delta(prev, cur):
    """Counter increase from one sample to the next, never negative.

    When any count went backwards the service restarted: every counter of the
    new sample is then the increase since the restart (counted from zero). The
    float seconds_sum is not used to detect that (formatting can wobble it). A
    changed process_start_time_seconds (start_time) is a restart as well."""
    a, b = _svc_flat(prev), _svc_flat(cur)
    reset = any(k in a and v < a[k] for k, v in b.items() if k != "seconds_sum")
    s0, s1 = prev.get("start_time"), cur.get("start_time")
    if s0 is not None and s1 is not None and s0 != s1:
        reset = True
    return {k: (v if reset else max(0.0, v - a.get(k, 0.0))) for k, v in b.items()}


def _svc_steps(rows):
    """[(ts, delta)] between consecutive rows that carry counters (chronological rows)."""
    out = []
    prev = None
    for r in rows:
        if r.get("requests") is None:
            continue
        if prev is not None:
            out.append((r["ts"], _svc_delta(prev, r)))
        prev = r
    return out


def _svc_sum(steps):
    tot = collections.Counter()
    for _ts, d in steps:
        tot.update(d)
    return tot


def _hist_quantile(q, buckets):
    """Quantile from cumulative histogram bucket counts {le text: count}, like
    Prometheus histogram_quantile: linear interpolation inside the bucket (from 0
    for the first one); a rank in the +Inf bucket returns the highest finite
    bound. None when there are no observations or no +Inf bucket."""
    items = []
    for le, c in (buckets or {}).items():
        try:
            items.append((float(le), float(c)))
        except (TypeError, ValueError):
            continue
    items.sort()
    if not items or items[-1][0] != math.inf:
        return None
    total = items[-1][1]
    if not total > 0:
        return None
    rank = q * total
    prev_le, prev_c = 0.0, 0.0
    run = 0.0
    for i, (le, c) in enumerate(items):
        run = max(run, c)  # keep cumulative counts monotonic
        if run >= rank:
            if le == math.inf:
                return items[i - 1][0] if i else None
            if (i == 0 and le <= 0) or run == prev_c:
                return le
            return prev_le + (le - prev_le) * (rank - prev_c) / (run - prev_c)
        prev_le, prev_c = le, run
    return None


def _svc_figures(tot):
    """Summed deltas -> the card figures for one window."""
    by = {k[4:]: int(round(v)) for k, v in tot.items() if k.startswith("req:")}
    bk = {k[3:]: v for k, v in tot.items() if k.startswith("le:")}
    count = sum(by.values())
    return {
        "count": count,
        "by_status": by,
        "errors": by.get("error", 0),
        "not_ok": sum(v for k, v in by.items() if k != "ok"),
        "p50": _r(_hist_quantile(0.5, bk), 3) if count else None,
        "p95": _r(_hist_quantile(0.95, bk), 3) if count else None,
        "documents": int(round(tot.get("documents", 0))),
        "tokens": int(round(tot.get("tokens", 0))),
        "device_lost": int(round(tot.get("device_lost", 0))),
    }


def _svc_live_view(name, now):
    """A service's live state from memory only (no database): the /api/state view."""
    with _lock:
        live = dict(_svc_live.get(name) or {})
        last_req = (_svc_track.get(name) or {}).get("last_req")
    age = round(now - live["poll_ts"], 1) if live.get("poll_ts") else None
    stale = age is not None and age > 3 * SERVICE_POLL_SEC
    return {
        "name": name,
        "up": None if stale else live.get("up"),
        "stale": stale,
        "model": live.get("model"),
        "kind": live.get("kind"),
        "in_flight": None if stale else live.get("in_flight"),
        "detail": None if stale else live.get("detail"),
        "poll_age_s": age,
        "last_request_ts": last_req,
        "last_request_age_s": round(now - last_req, 1) if last_req is not None else None,
    }


def service_live(now=None):
    """Cheap per-service live view for /api/state and /metrics; [] when none configured."""
    now = time.time() if now is None else now
    return [_svc_live_view(name, now) for name, _url in SERVICES]


def service_stats(window_sec, now=None, series=False):
    """Per configured service: live state plus window figures (and chart series).

    [] when DASH_SERVICES is empty. Window figures come from deltas between the
    service_samples rows (counter resets handled by _svc_delta), counting each
    step at the time of its newer row; the row just before the window is the
    baseline."""
    if not SERVICES:
        return []
    now = time.time() if now is None else now
    cutoff = now - window_sec
    since = min(cutoff, now - 86400)
    width = bucket_width(window_sec)
    cols = ", ".join(_SVC_COLS)
    out = []
    try:
        con = _db()
    except Exception as e:
        print("service stats error:", e)
        con = None
    for name, _url in SERVICES:
        rows, evs = [], []
        if con is not None:
            try:
                base = con.execute(
                    f"SELECT {cols} FROM service_samples WHERE name=? AND ts < ? "
                    "AND requests IS NOT NULL ORDER BY ts DESC LIMIT 1",
                    (name, since),
                ).fetchall()
                cur = con.execute(
                    f"SELECT {cols} FROM service_samples WHERE name=? AND ts >= ? AND ts <= ? "
                    "ORDER BY ts",
                    (name, since, now),
                ).fetchall()
                rows = [_svc_row(r) for r in base + cur]
                evs = con.execute(
                    "SELECT ts, kind FROM service_events WHERE name=? AND ts >= ? AND ts <= ? "
                    "ORDER BY ts",
                    (name, cutoff, now),
                ).fetchall()
            except Exception as e:
                print("service stats error:", e)
        steps = _svc_steps(rows)
        win = _svc_figures(_svc_sum(s for s in steps if s[0] >= cutoff))
        lv = _svc_live_view(name, now)
        with _lock:
            has_live = bool((_svc_live.get(name) or {}).get("has_metrics"))
        last_req = lv["last_request_ts"]
        newest = rows[-1] if rows else None
        if last_req is None and newest is not None:
            last_req = newest.get("last_request_ts")
        # request counters seen in any row of the span (or the baseline before it): a
        # down poll or one failed /metrics read must not turn the card health-only
        has_m = has_live or any(r.get("requests") is not None for r in rows)
        known = next((r for r in reversed(rows) if r.get("model") or r.get("kind")), {})
        s = {
            "name": name,
            "up": lv["up"],
            "stale": lv["stale"],
            "model": lv["model"] or known.get("model"),
            "kind": lv["kind"] or known.get("kind"),
            "metrics": has_m,
            "in_flight": lv["in_flight"],
            "detail": lv["detail"],
            "poll_age_s": lv["poll_age_s"],
            "requests": {k: win[k] for k in ("count", "by_status", "errors", "not_ok")},
            "requests_1h": sum(
                int(round(v)) for k, v in _svc_sum(x for x in steps if x[0] >= now - 3600).items()
                if k.startswith("req:")
            ),
            "requests_24h": sum(
                int(round(v)) for k, v in _svc_sum(x for x in steps if x[0] >= now - 86400).items()
                if k.startswith("req:")
            ),
            # null for a service that never counted them (an image server, say)
            "documents": win["documents"] if any(r.get("documents") is not None for r in rows) else None,
            "tokens": win["tokens"] if any(r.get("tokens") is not None for r in rows) else None,
            "latency": {"p50": win["p50"], "p95": win["p95"]},
            "device_lost": win["device_lost"],
            "last_request_ts": last_req,
            "last_request_age_s": round(now - last_req, 1) if last_req is not None else None,
            "events": [{"t": t, "kind": k} for t, k in evs],
            "downs": sum(1 for _t, k in evs if k == "down"),
        }
        if series:
            groups = {}
            for ts, d in steps:
                if ts >= cutoff:
                    groups.setdefault(int(ts // width) * width, []).append((ts, d))
            pts = []
            for t in sorted(groups):
                f = _svc_figures(_svc_sum(groups[t]))
                if not f["count"]:
                    continue  # buckets without requests are omitted, as in request_series
                pts.append({"t": t, "n": f["count"], "errors": f["errors"], "p50": f["p50"],
                            "p95": f["p95"], "documents": f["documents"]})
            s["series"] = pts
        out.append(s)
    if con is not None:
        con.close()
    return out


def backfill():
    """One-time: fold the whole metrics file into buckets, then set offset."""
    global _offset
    try:
        if _offset > 0:
            _read_new_metrics()  # already loaded from db; just catch up
            return
        with open(METRICS_FILE, "rb") as f:
            for raw in f:
                try:
                    _fold_request(json.loads(raw.decode("utf-8", "replace")))
                except Exception:
                    pass
            _offset = f.tell()
        print(f"backfilled {len(_buckets)} buckets from {METRICS_FILE}")
    except Exception as e:
        print("backfill skipped:", e)


# ---------------- live state (for the now-cards, slots, recent) ----------------
def _db_last_completion():
    """Epoch of the newest ok row in the requests table, or None."""
    try:
        con = _db()
        try:
            return con.execute("SELECT MAX(ts) FROM requests WHERE status='ok'").fetchone()[0]
        finally:
            con.close()
    except Exception:
        return None


def tail_metrics(max_bytes=131072):
    recs = []
    try:
        sz = os.path.getsize(METRICS_FILE)
        with open(METRICS_FILE, "rb") as f:
            if sz > max_bytes:
                f.seek(sz - max_bytes)
                f.readline()
            data = f.read().decode("utf-8", "replace")
        for line in data.splitlines():
            line = line.strip()
            if line:
                try:
                    recs.append(json.loads(line))
                except Exception:
                    pass
    except Exception:
        pass
    return recs


def build_state():
    with _lock:
        live = dict(_live)
        ehist = list(_energy_hist)
        thist = list(_temp_hist)
        stall_info = dict(_stall_info) if _stall_info else None
        evs = list(_events)
        mem_completion = _last_completion_ts
    recs = tail_metrics()
    now = time.time()
    with _lock:
        tracked = _stall.snapshot(now)
    win0 = now - WINDOW_MIN * 60

    w = {
        "reqs": 0,
        "warm": 0,
        "cold": 0,
        "restore": 0,
        "restored_tok": 0,
        "completion": 0,
        "prompt": 0,
        "cache": 0,
        "draft": 0,
        "draft_acc": 0,
    }
    ttft = []
    dtps = []
    ptps = []
    conc = []
    for d in recs:
        ep = _iso_epoch(d.get("ts"))
        if ep is None or ep < win0:
            continue
        w["reqs"] += 1
        srv = d.get("served")
        if srv == "warm":
            w["warm"] += 1
        elif srv == "cold":
            w["cold"] += 1
        if d.get("cacheram_restore"):
            w["restore"] += 1
            w["restored_tok"] += d.get("restored_tokens") or 0
        w["completion"] += d.get("completion_n") or 0
        w["prompt"] += d.get("prompt_n") or 0
        w["cache"] += d.get("cache_n") or 0
        w["draft"] += d.get("draft_n") or 0
        w["draft_acc"] += d.get("draft_n_accepted") or 0
        if d.get("ttft_s") is not None:
            ttft.append(d["ttft_s"])
        if d.get("decode_tps"):
            dtps.append(d["decode_tps"])
            conc.append(d.get("concurrency") or 1.0)
        if d.get("prefill_tps"):
            ptps.append(d["prefill_tps"])

    def avg(xs):
        return round(sum(xs) / len(xs), 2) if xs else None

    agg = [dt * c for dt, c in zip(dtps, conc, strict=False)]
    peak_conc = round(max(conc)) if conc else 1
    avg_conc = round(sum(conc) / len(conc), 1) if conc else None

    wh_per_req = wh_per_1k = None
    if ehist:
        cur = ehist[-1][1]
        base = None
        for ep, kwh in ehist:
            if ep >= win0:
                base = kwh
                break
        if base is None:
            base = ehist[0][1]
        dk = cur - base
        if dk > 0 and w["reqs"] > 0:
            wh_per_req = round(dk * 1000 / w["reqs"], 2)
        if dk > 0 and w["completion"] > 0:
            wh_per_1k = round(dk * 1000 / (w["completion"] / 1000.0), 3)

    recent = []

    def _real(d):
        return not (
            d.get("completion_n") is None and d.get("prompt_n") is None and d.get("ttft_s") is None
        )

    for d in sorted([x for x in recs if _real(x)], key=lambda x: _iso_epoch(x.get("ts")) or 0)[
        -N_RECENT:
    ][::-1]:
        recent.append(
            {
                "ts": d.get("ts"),
                "slot": d.get("slot"),
                "prefix": d.get("prefix"),
                "ttft_s": d.get("ttft_s"),
                "decode_tps": d.get("decode_tps"),
                "prefill_tps": d.get("prefill_tps"),
                "prompt_n": d.get("prompt_n"),
                "completion_n": d.get("completion_n"),
                "cache_n": d.get("cache_n"),
                "served": d.get("served"),
                "restored_tokens": d.get("restored_tokens"),
                "stop_reason": d.get("stop_reason"),
                "ok": d.get("ok"),
            }
        )

    slots = []
    for i, raw in enumerate(live.get("slots") or []):
        s = _slot_fields(raw)
        if s is None:
            continue
        busy = bool(s["is_processing"])
        nd = s["n_decoded"]
        bf, st_s = tracked.get(s.get("id", i), (None, None)) if busy else (None, None)
        slots.append(
            {
                "id": s["id"],
                "busy": busy,
                "id_task": s["id_task"],
                "n_prompt": s["n_prompt_tokens"],
                "n_cache": s["n_prompt_tokens_cache"],
                "n_ctx": s["n_ctx"],
                "phase": ("generating" if nd else "prefill") if busy else "idle",
                "busy_for_s": bf,
                "n_processed": s["n_prompt_tokens_processed"],
                "n_decoded": nd,
                "stall_s": st_s,
            }
        )
    en = live.get("energy") or {}
    mem = live.get("mem") or {}
    tv = live.get("temps") or {}
    cpu_ts = [c for ts, c, _g, _n in thist if ts >= win0 and c is not None]
    gpu_ts = [g for ts, _c, g, _n in thist if ts >= win0 and g is not None]
    nvme_ts = [n for ts, _c, _g, n in thist if ts >= win0 and n is not None]
    build = next((d["upstream_build"] for d in reversed(recs) if d.get("upstream_build")), None)
    # "now" is the live sample (the collector's amdgpu GTT reading); the last request
    # record is only a fallback, it can be hours old when the upstream is down
    gtt = mem.get("gtt_used_mb")
    if gtt is None:
        gtt = next(
            (d.get("gtt_used_mb") for d in reversed(recs) if d.get("gtt_used_mb") is not None),
            None,
        )
    recent_ok = any((_iso_epoch(d.get("ts")) or 0) > now - 180 and d.get("ok") for d in recs)
    model_up = bool(live.get("slots_ok") or recent_ok)

    busy_for = [s["busy_for_s"] for s in slots if s["busy_for_s"] is not None]
    last_comp = _db_last_completion()
    if mem_completion is not None and (last_comp is None or mem_completion > last_comp):
        last_comp = mem_completion
    if stall_info:
        upstream = stall_info["state"]
    else:
        upstream = "up" if live.get("slots_ok") else "down"
    last_up = next((t for t, k, _d in reversed(evs) if k == "up"), None)
    health_v2 = {
        "upstream": upstream,
        "stalled_s": stall_info["stalled_s"] if stall_info and upstream == "stalled" else None,
        "last_completion_ts": last_comp,
        "last_completion_age_s": round(now - last_comp, 1) if last_comp is not None else None,
        "busy_slots": sum(1 for s in slots if s["busy"]),
        "busy_for_s": max(busy_for) if busy_for else None,
        "uptime_s": round(now - last_up, 1) if last_up is not None and upstream != "down" else None,
        "last_restart_ts": last_up,
        "config_id": read_config_id(),
        "stall_threshold_s": STALL_S,
    }

    st = {
        "now": now,
        "window_min": WINDOW_MIN,
        "poll_age": round(now - live["poll_ts"], 1) if live["poll_ts"] else None,
        "health": {
            "proxy_up": live["proxy_up"],
            "model_up": model_up,
            "slots_ok": bool(live.get("slots_ok")),
            "config_id": read_config_id(),
            "upstream_build": build,
            "slots_total": len(slots),
            "slots_busy": sum(1 for s in slots if s["busy"]),
        },
        "system": {
            "mem_avail_mb": mem.get("mem_avail_mb"),
            "mem_total_mb": mem.get("mem_total_mb"),
            "swap_free_mb": mem.get("swap_free_mb"),
            "swap_total_mb": mem.get("swap_total_mb"),
            "gtt_used_mb": gtt,
            "mem_free_mb": mem.get("mem_free_mb"),
            "page_cache_mb": mem.get("page_cache_mb"),
            "swap_used_mb": mem.get("swap_used_mb"),
        },
        "energy": {
            "power_w": en.get("power"),
            "daily_kwh": en.get("daily_energy"),
            "total_kwh": en.get("total_energy"),
            "voltage": en.get("voltage"),
            "stale": bool(live.get("energy_ts") is None or live.get("energy_ok") is False),
            "age_s": (
                round(now - live["energy_ts"], 1) if live.get("energy_ts") is not None else None
            ),
        },
        "temps": {
            "cpu_c": tv.get("cpu_c"),
            "gpu_c": tv.get("gpu_c"),
            "nvme_c": tv.get("nvme_c"),
            "cpu_avg_c": round(sum(cpu_ts) / len(cpu_ts), 1) if cpu_ts else None,
            "cpu_max_c": round(max(cpu_ts), 1) if cpu_ts else None,
            "gpu_avg_c": round(sum(gpu_ts) / len(gpu_ts), 1) if gpu_ts else None,
            "gpu_max_c": round(max(gpu_ts), 1) if gpu_ts else None,
            "nvme_avg_c": round(sum(nvme_ts) / len(nvme_ts), 1) if nvme_ts else None,
            "nvme_max_c": round(max(nvme_ts), 1) if nvme_ts else None,
            "warn_c": TEMP_WARN_C,
            "crit_c": TEMP_CRIT_C,
        },
        "window": {
            "reqs": w["reqs"],
            "warm": w["warm"],
            "cold": w["cold"],
            "warm_pct": round(100 * w["warm"] / w["reqs"]) if w["reqs"] else None,
            "restore_events": w["restore"],
            "restored_tokens": w["restored_tok"],
            "completion_tokens": w["completion"],
            "prompt_tokens": w["prompt"],
            "cache_tokens": w["cache"],
            "cache_hit_pct": round(100 * w["cache"] / w["prompt"]) if w["prompt"] else None,
            "reqs_per_min": round(w["reqs"] / WINDOW_MIN, 2),
            "avg_ttft_s": avg(ttft),
            "avg_decode_tps": avg(dtps),
            "avg_prefill_tps": avg(ptps),
            "avg_decode_agg_tps": avg(agg),
            "avg_concurrency": avg_conc,
            "peak_concurrency": peak_conc,
            "multi_slot": peak_conc >= 2,
            "mtp_active": w["draft"] > 0,
            "draft_proposed": w["draft"],
            "draft_accepted": w["draft_acc"],
            "mtp_accept_pct": round(100 * w["draft_acc"] / w["draft"]) if w["draft"] else None,
            "wh_per_req": wh_per_req,
            "wh_per_1k_tok": wh_per_1k,
        },
        "health_v2": health_v2,
        "cards": window_stats(LIVE_WINDOW_SEC, now),
        "slots": slots,
        "recent": recent,
    }
    if SERVICES:
        st["services"] = service_live(now)  # live state only; window figures are in /api/history
    return st


# ---------------- history (selectable window) ----------------
def build_history(window_sec):
    now = time.time()
    cutoff = now - window_sec
    with _lock:
        keys = sorted(k for k in _buckets if k + BUCKET_SEC > cutoff)
        buckets = [(k, dict(_buckets[k])) for k in keys]
        raw_events = [(ts, kind, detail) for ts, kind, detail in _events if ts >= cutoff]
    events = []
    for ts, kind, detail in raw_events:
        e = {"t": ts, "kind": kind}
        if detail is not None:
            e["detail"] = detail
        events.append(e)
    failed = failed_pct = top_fail = None
    try:
        con = _db()
        try:
            total_rows = con.execute(
                "SELECT COUNT(*) FROM requests WHERE ts >= ?", (cutoff,)
            ).fetchone()[0]
            failed = con.execute(
                "SELECT COUNT(*) FROM requests WHERE ts >= ? AND status='failed'", (cutoff,)
            ).fetchone()[0]
            failed_pct = round(100 * failed / total_rows, 1) if total_rows else None
            r = con.execute(
                "SELECT fail_reason, COUNT(*) c FROM requests WHERE ts >= ? AND status='failed' "
                "AND fail_reason IS NOT NULL GROUP BY fail_reason ORDER BY c DESC, fail_reason "
                "LIMIT 1",
                (cutoff,),
            ).fetchone()
            top_fail = r[0] if r else None
        finally:
            con.close()
    except Exception:
        pass

    # window summary
    tot = _new_bucket()
    dec_res = []
    ttft_res = []
    min_mem = None
    e_kwh = 0.0
    pow_sum = 0.0
    pow_n = 0
    cpu_t_max = None
    gpu_t_max = None
    nvme_t_max = None
    for _, b in buckets:
        for k in (
            "reqs",
            "warm",
            "cold",
            "restores",
            "restored",
            "prompt",
            "completion",
            "cache",
            "draft",
            "draft_acc",
            "dec_sum",
            "dec_n",
            "cpu_t_sum",
            "cpu_t_n",
            "gpu_t_sum",
            "gpu_t_n",
        ):
            tot[k] += b.get(k) or 0
        dec_res += b.get("dec_res") or []
        ttft_res += b.get("ttft_res") or []
        if b.get("min_mem") is not None:
            min_mem = b["min_mem"] if min_mem is None else min(min_mem, b["min_mem"])
        if (
            b.get("e_first") is not None
            and b.get("e_last") is not None
            and b["e_last"] >= b["e_first"]
        ):
            e_kwh += b["e_last"] - b["e_first"]
        pow_sum += b.get("pow_sum") or 0.0
        pow_n += b.get("pow_n") or 0
        if b.get("cpu_t_max") is not None:
            cpu_t_max = b["cpu_t_max"] if cpu_t_max is None else max(cpu_t_max, b["cpu_t_max"])
        if b.get("gpu_t_max") is not None:
            gpu_t_max = b["gpu_t_max"] if gpu_t_max is None else max(gpu_t_max, b["gpu_t_max"])
        if b.get("nvme_t_max") is not None:
            nvme_t_max = b["nvme_t_max"] if nvme_t_max is None else max(nvme_t_max, b["nvme_t_max"])

    with _lock:
        v2 = [b for k, b in _samples.items() if k + SAMPLE_SEC > cutoff]

    def v2agg(field, fn):
        v = [b[field] for b in v2 if b.get(field) is not None]
        return fn(v) if v else None

    reqs = tot["reqs"]
    days = window_sec / 86400.0
    summ = {
        "reqs": reqs,
        "reqs_per_hr": round(reqs / (window_sec / 3600.0), 1) if window_sec else None,
        "warm": tot["warm"],
        "cold": tot["cold"],
        "warm_pct": round(100 * tot["warm"] / (tot["warm"] + tot["cold"]))
        if (tot["warm"] + tot["cold"])
        else None,
        "restores": tot["restores"],
        "restored_tokens": tot["restored"],
        "prompt_tokens": tot["prompt"],
        "completion_tokens": tot["completion"],
        "cache_tokens": tot["cache"],
        "cache_hit_pct": round(100 * tot["cache"] / tot["prompt"]) if tot["prompt"] else None,
        "avg_decode_tps": round(tot["dec_sum"] / tot["dec_n"], 2) if tot["dec_n"] else None,
        "decode_p95": _pctile(dec_res, 95),
        "decode_p50": _pctile(dec_res, 50),
        "ttft_p50": _pctile(ttft_res, 50),
        "ttft_p95": _pctile(ttft_res, 95),
        "mtp_active": tot["draft"] > 0,
        "draft_proposed": tot["draft"],
        "draft_accepted": tot["draft_acc"],
        "mtp_accept_pct": round(100 * tot["draft_acc"] / tot["draft"]) if tot["draft"] else None,
        "min_mem_avail_mb": min_mem,
        "avg_power_w": round(pow_sum / pow_n) if pow_n else None,
        "energy_kwh": round(e_kwh, 3),
        "kwh_per_day": round(e_kwh / days, 3) if days else None,
        "wh_per_req": round(e_kwh * 1000 / reqs, 2) if reqs and e_kwh > 0 else None,
        "avg_cpu_temp_c": round(tot["cpu_t_sum"] / tot["cpu_t_n"], 1) if tot["cpu_t_n"] else None,
        "max_cpu_temp_c": cpu_t_max,
        "avg_gpu_temp_c": round(tot["gpu_t_sum"] / tot["gpu_t_n"], 1) if tot["gpu_t_n"] else None,
        "max_gpu_temp_c": gpu_t_max,
        "max_nvme_temp_c": nvme_t_max,
        "min_mem_free_mb": v2agg("min_free", min),
        "max_page_cache_mb": v2agg("max_cache", max),
        "max_swap_used_mb": v2agg("max_swap", max),
        "max_gtt_used_mb": v2agg("max_gtt", max),
        "failed": failed,
        "failed_pct": failed_pct,
        "top_fail_reason": top_fail,
        "restarts": sum(1 for e in events if e["kind"] == "up"),
        "stalls": sum(1 for e in events if e["kind"] == "stall"),
    }

    # downsample buckets into <=90 points for sparklines
    def series():
        if not buckets:
            return []
        target = 90
        step = max(1, len(buckets) // target)
        pts = []
        for i in range(0, len(buckets), step):
            grp = buckets[i : i + step]
            r = sum(b["reqs"] for _, b in grp)
            dn = sum(b["dec_n"] for _, b in grp)
            ds = sum(b["dec_sum"] for _, b in grp)
            tr = []
            for _, b in grp:
                tr += b.get("ttft_res") or []
            mm = [b["min_mem"] for _, b in grp if b.get("min_mem") is not None]
            pn = sum(b["prompt"] for _, b in grp)
            cn = sum(b["cache"] for _, b in grp)
            dr = sum(b["draft"] for _, b in grp)
            da = sum(b["draft_acc"] for _, b in grp)
            wl = sum(b["warm"] for _, b in grp)
            cl = sum(b["cold"] for _, b in grp)
            ps = sum(b["pow_sum"] for _, b in grp)
            pnn = sum(b["pow_n"] for _, b in grp)
            cts = sum(b["cpu_t_sum"] for _, b in grp)
            ctn = sum(b["cpu_t_n"] for _, b in grp)
            gts = sum(b["gpu_t_sum"] for _, b in grp)
            gtn = sum(b["gpu_t_n"] for _, b in grp)
            pts.append(
                {
                    "t": grp[0][0],
                    "reqs": r,
                    "decode": round(ds / dn, 1) if dn else None,
                    "ttft_p95": _pctile(tr, 95),
                    "cache_hit": round(100 * cn / pn) if pn else None,
                    "warm_pct": round(100 * wl / (wl + cl)) if (wl + cl) else None,
                    "mtp": round(100 * da / dr) if dr else None,
                    "mem_gb": round(min(mm) / 1024.0, 1) if mm else None,
                    "power": round(ps / pnn) if pnn else None,
                    "cpu_temp": round(cts / ctn, 1) if ctn else None,
                    "gpu_temp": round(gts / gtn, 1) if gtn else None,
                }
            )
        return pts

    out = {
        "now": now,
        "window_sec": window_sec,
        "config_id": read_config_id(),
        "bucket_sec": BUCKET_SEC,
        "sample_bucket_sec": sample_bucket_width(window_sec),
        "request_bucket_sec": bucket_width(window_sec),
        "summary": summ,
        "cards": window_stats(window_sec, now),
        "series": series(),
        "samples": sample_series(window_sec, now),
        "request_series": request_series(window_sec, now),
        "depth": depth_series(window_sec, now),
        "events": events,
    }
    if SERVICES:
        out["services"] = service_stats(window_sec, now, series=True)
    return out


# ---------------- Prometheus exposition (/metrics) ----------------
# Counter-type families (counters and histograms) are computed from request
# rows by _prom_row_counts. Rows live in the requests table for RETENTION_DAYS;
# just before a row is pruned its contribution is folded into prom_base (same
# function, same keys), so every exposed counter is base + live rows and never
# falls: not on a dashboard restart, not when rows age out. Only deleting the
# database resets them. Gauges are read from build_state(), the /api/state body.
# Labels are bounded: route (the operator's lane names), status, reason (the
# proxy's failure reasons), depth (DEPTH_LABELS), concurrency (1/2/3/4+/?).
PROM_TTFT_BUCKETS = (0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60)
PROM_DURATION_BUCKETS = (1, 2, 5, 10, 30, 60, 120, 300, 600)
PROM_QUEUE_BUCKETS = (0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60)
PROM_DECODE_BUCKETS = (2, 5, 10, 15, 20, 30, 40, 60, 80, 120)
PROM_PREFILL_BUCKETS = (50, 100, 200, 400, 800, 1600, 3200, 6400)
# (name, type, help); exposition order. Histogram names are the family name.
PROM_FAMILIES = (
    ("slotpin_requests_total", "counter", "Turns recorded by the proxy, by lane and outcome."),
    ("slotpin_failures_total", "counter", "Failed turns by the proxy's failure reason."),
    ("slotpin_prompt_tokens_total", "counter", "Prompt tokens of ok turns (prompt_n), by lane."),
    ("slotpin_cached_tokens_total", "counter", "Prompt tokens served from cache (cache_n), by lane."),
    (
        "slotpin_generated_tokens_total",
        "counter",
        "Generated tokens of ok turns (completion_n), by lane.",
    ),
    ("slotpin_draft_proposed_tokens_total", "counter", "Draft tokens proposed (draft_n)."),
    ("slotpin_draft_accepted_tokens_total", "counter", "Draft tokens accepted (draft_n_accepted)."),
    (
        "slotpin_turn_energy_wh_total",
        "counter",
        "Energy attributed to ok turns (energy_fair_wh, else energy_turn_wh), by lane.",
    ),
    ("slotpin_ttft_seconds", "histogram", "Time to first token of ok turns, by lane."),
    ("slotpin_request_duration_seconds", "histogram", "Duration of ok turns, by lane."),
    ("slotpin_queue_wait_seconds", "histogram", "Scheduler queue wait of ok turns, by lane."),
    (
        "slotpin_decode_tokens_per_second",
        "histogram",
        "Decode speed of ok turns with at least 64 generated tokens, by context depth bin"
        " (prompt_n) and concurrency bucket.",
    ),
    (
        "slotpin_prefill_tokens_per_second",
        "histogram",
        "Prefill speed of ok turns with at least 2000 new tokens (prompt_n - cache_n),"
        " by context depth bin.",
    ),
    ("slotpin_proxy_up", "gauge", "1 when the proxy port accepts connections."),
    ("slotpin_upstream_up", "gauge", "1 when the upstream answers /slots or completed a turn recently."),
    ("slotpin_upstream_stalled", "gauge", "1 while the stall detector reports the upstream stalled."),
    ("slotpin_slots_total", "gauge", "Slots reported by the upstream."),
    ("slotpin_slots_busy", "gauge", "Slots currently processing."),
    ("slotpin_last_completion_age_seconds", "gauge", "Seconds since the newest ok turn."),
    ("slotpin_host_memory_total_bytes", "gauge", "Host MemTotal."),
    ("slotpin_host_memory_free_bytes", "gauge", "Host MemFree."),
    ("slotpin_host_memory_available_bytes", "gauge", "Host MemAvailable."),
    ("slotpin_host_swap_used_bytes", "gauge", "Host swap in use."),
    ("slotpin_gpu_gtt_used_bytes", "gauge", "GPU GTT memory in use (amdgpu)."),
    ("slotpin_power_watts", "gauge", "Whole-box power from the energy feed."),
    (
        "slotpin_energy_kwh_total",
        "counter",
        "Whole-box cumulative energy from the energy feed's counter (kWh).",
    ),
    ("slotpin_temperature_celsius", "gauge", "Sensor temperature, by sensor (cpu, gpu, nvme)."),
    ("slotpin_service_up", "gauge", "1 when a side service (DASH_SERVICES) answers, by service."),
    ("slotpin_service_requests_in_flight", "gauge", "A side service's requests in flight."),
    (
        "slotpin_service_last_request_age_seconds",
        "gauge",
        "Seconds since a side service's request counter last increased.",
    ),
)


def _prom_key(name, labels):
    """Stable text key for one sample: name + labels as an ordered list of pairs."""
    return json.dumps([name, list(labels)], separators=(",", ":"))


def _prom_hist(counts, family, labels, buckets, v):
    """Add one observation to a histogram's cumulative bucket, sum and count samples.

    Every bucket of the label set is touched (+= 0 creates the key), so the
    exposition always carries the full bucket list, zero counts included."""
    for le in buckets:
        counts[_prom_key(family + "_bucket", (*labels, ("le", repr(float(le)))))] += 1 if v <= le else 0
    counts[_prom_key(family + "_bucket", (*labels, ("le", "+Inf")))] += 1
    counts[_prom_key(family + "_sum", labels)] += v
    counts[_prom_key(family + "_count", labels)] += 1


def _prom_row_counts(rows):
    """Request rows (dicts) -> Counter {sample key: value} for every counter-type family."""
    c = collections.Counter()
    for r in rows:
        route = (("route", r["route"] or "unknown"),)
        c[_prom_key("slotpin_requests_total", (*route, ("status", r["status"] or "unknown")))] += 1
        if r["status"] != "ok":
            c[_prom_key("slotpin_failures_total", (("reason", r["fail_reason"] or "unknown"),))] += 1
            continue
        if r["prompt_n"] is not None:
            c[_prom_key("slotpin_prompt_tokens_total", route)] += r["prompt_n"]
        if r["cache_n"] is not None:
            c[_prom_key("slotpin_cached_tokens_total", route)] += r["cache_n"]
        if r["completion_n"] is not None:
            c[_prom_key("slotpin_generated_tokens_total", route)] += r["completion_n"]
        if r["draft_n"]:
            c[_prom_key("slotpin_draft_proposed_tokens_total", ())] += r["draft_n"]
            c[_prom_key("slotpin_draft_accepted_tokens_total", ())] += r["draft_n_accepted"] or 0
        wh = r["energy_fair_wh"] if r["energy_fair_wh"] is not None else r["energy_turn_wh"]
        if wh is not None:
            c[_prom_key("slotpin_turn_energy_wh_total", route)] += wh
        if r["ttft_s"] is not None:
            _prom_hist(c, "slotpin_ttft_seconds", route, PROM_TTFT_BUCKETS, r["ttft_s"])
        if r["dur_s"] is not None:
            _prom_hist(c, "slotpin_request_duration_seconds", route, PROM_DURATION_BUCKETS, r["dur_s"])
        if r["queue_wait_ms"] is not None:
            _prom_hist(
                c, "slotpin_queue_wait_seconds", route, PROM_QUEUE_BUCKETS, r["queue_wait_ms"] / 1000.0
            )
        b = depth_bin(r["prompt_n"])
        if b is None:
            continue
        depth = ("depth", DEPTH_LABELS[b])
        if (
            r["decode_tps"]
            and r["decode_tps"] > 0
            and (r["completion_n"] or 0) >= DEPTH_DECODE_MIN_COMPLETION
        ):
            labels = (depth, ("concurrency", conc_bucket(r["concurrency"])))
            _prom_hist(c, "slotpin_decode_tokens_per_second", labels, PROM_DECODE_BUCKETS, r["decode_tps"])
        if (
            r["prefill_tps"]
            and r["prefill_tps"] > 0
            and r["cache_n"] is not None
            and r["prompt_n"] - r["cache_n"] >= PREFILL_MIN_NEW
        ):
            _prom_hist(
                c, "slotpin_prefill_tokens_per_second", (depth,), PROM_PREFILL_BUCKETS, r["prefill_tps"]
            )
    return c


def _prom_fold_expiring(con, cutoff):
    """Fold the request rows about to be pruned (ts < cutoff) into prom_base.

    Called on the pruning connection right before the DELETE, inside its
    transaction, so a row is counted exactly once: live until pruned, in the
    base after. Any error leaves prom_base as it was (the caller's except).
    """
    cols = ", ".join(REQUEST_COLS)
    cur = con.execute(f"SELECT {cols} FROM requests WHERE ts < ?", (cutoff,))
    rows = [dict(zip(REQUEST_COLS, r, strict=True)) for r in cur]
    if not rows:
        return
    con.executemany(
        "INSERT INTO prom_base(key, v) VALUES(?, ?) "
        "ON CONFLICT(key) DO UPDATE SET v = v + excluded.v",
        list(_prom_row_counts(rows).items()),
    )


def _prom_fold_safe(con, cutoff):
    """_prom_fold_expiring without taking the caller down with it.

    The fold runs inside the flush/backfill transaction; if it failed there,
    the whole flush (buckets, samples, offset) would roll back and retry
    forever. On error the fold is undone to a savepoint and pruning goes
    ahead: the pruned rows then drop out of the counters, which a scraper
    sees as an ordinary counter reset.
    """
    con.execute("SAVEPOINT prom_fold")
    try:
        _prom_fold_expiring(con, cutoff)
    except Exception as e:
        con.execute("ROLLBACK TO prom_fold")
        print("prom fold skipped:", e)
    con.execute("RELEASE prom_fold")


def _prom_counts():
    """base + live rows -> Counter {sample key: value}; {} on a database error."""
    cols = ", ".join(REQUEST_COLS)
    try:
        con = _db()
        try:
            base = {k: v for k, v in con.execute("SELECT key, v FROM prom_base")}
            cur = con.execute(f"SELECT {cols} FROM requests")
            rows = [dict(zip(REQUEST_COLS, r, strict=True)) for r in cur]
        finally:
            con.close()
    except Exception as e:
        print("prom counts error:", e)
        return collections.Counter()
    c = _prom_row_counts(rows)
    for k, v in base.items():
        c[k] += v
    return c


def _prom_gauges(st):
    """/api/state body -> [(name, labels, value)] for the gauge and energy families."""
    h, hv, sy = st.get("health") or {}, st.get("health_v2") or {}, st.get("system") or {}
    en, tv = st.get("energy") or {}, st.get("temps") or {}

    def mb(v):
        return None if v is None else v * 1048576

    out = [
        ("slotpin_proxy_up", (), 1 if h.get("proxy_up") else 0),
        ("slotpin_upstream_up", (), 1 if h.get("model_up") else 0),
        ("slotpin_upstream_stalled", (), 1 if hv.get("upstream") == "stalled" else 0),
        ("slotpin_slots_total", (), h.get("slots_total")),
        ("slotpin_slots_busy", (), h.get("slots_busy")),
        ("slotpin_last_completion_age_seconds", (), hv.get("last_completion_age_s")),
        ("slotpin_host_memory_total_bytes", (), mb(sy.get("mem_total_mb"))),
        ("slotpin_host_memory_free_bytes", (), mb(sy.get("mem_free_mb"))),
        ("slotpin_host_memory_available_bytes", (), mb(sy.get("mem_avail_mb"))),
        ("slotpin_host_swap_used_bytes", (), mb(sy.get("swap_used_mb"))),
        ("slotpin_gpu_gtt_used_bytes", (), mb(sy.get("gtt_used_mb"))),
        ("slotpin_power_watts", (), None if en.get("stale") else en.get("power_w")),
        ("slotpin_energy_kwh_total", (), en.get("total_kwh")),
    ]
    for s in ("cpu", "gpu", "nvme"):
        out.append(("slotpin_temperature_celsius", (("sensor", s),), tv.get(s + "_c")))
    for sv in st.get("services") or []:
        lab = (("service", sv["name"]),)
        if sv.get("up") is not None:
            out.append(("slotpin_service_up", lab, 1 if sv["up"] else 0))
        out.append(("slotpin_service_requests_in_flight", lab, sv.get("in_flight")))
        out.append(("slotpin_service_last_request_age_seconds", lab, sv.get("last_request_age_s")))
    return [(n, labels, v) for n, labels, v in out if isinstance(v, int | float) and v == v]


def _prom_escape(v):
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _prom_num(v):
    if isinstance(v, int) or (isinstance(v, float) and v.is_integer() and abs(v) < 1e15):
        return str(int(v))
    return repr(float(v))


def _prom_line(name, labels, v):
    lab = ",".join(f'{k}="{_prom_escape(val)}"' for k, val in labels)
    return f"{name}{{{lab}}} {_prom_num(v)}" if lab else f"{name} {_prom_num(v)}"


def _prom_order(labels):
    """Sort key for label sets: depth and concurrency in bin order, the rest by text."""
    out = []
    for k, v in labels:
        if k == "depth" and v in DEPTH_LABELS:
            out.append((k, f"{DEPTH_LABELS.index(v):02d}"))
        elif k == "concurrency":
            o = (*CONC_BUCKETS, "?")
            out.append((k, f"{o.index(v) if v in o else len(o):02d}"))
        elif k != "le":
            out.append((k, str(v)))
    return out


def render_metrics():
    """GET /metrics body: Prometheus text exposition format 0.0.4."""
    counts = _prom_counts()
    samples = collections.defaultdict(list)  # family -> [(name, labels, value)]
    for key, v in counts.items():
        name, labels = json.loads(key)
        fam = name
        for suf in ("_bucket", "_sum", "_count"):
            if name.endswith(suf) and name[: -len(suf)] in _PROM_HIST:
                fam = name[: -len(suf)]
        samples[fam].append((name, [tuple(x) for x in labels], v))
    for name, labels, v in _prom_gauges(build_state()):
        samples[name].append((name, list(labels), v))
    out = []
    for fam, typ, help_ in PROM_FAMILIES:
        rows = samples.get(fam)
        if not rows:
            continue
        out.append(f"# HELP {fam} {_prom_escape(help_)}")
        out.append(f"# TYPE {fam} {typ}")
        if typ == "histogram":
            # per label set: cumulative buckets by le, then _sum, then _count
            groups = {}
            for name, labels, v in rows:
                plain = tuple((k, val) for k, val in labels if k != "le")
                groups.setdefault(plain, []).append((name, labels, v))
            for plain in sorted(groups, key=_prom_order):
                g = groups[plain]
                bk = sorted(
                    (s for s in g if s[0].endswith("_bucket")),
                    key=lambda s: float("inf") if s[1][-1][1] == "+Inf" else float(s[1][-1][1]),
                )
                out.extend(_prom_line(*s) for s in bk)
                out.extend(_prom_line(*s) for s in g if s[0].endswith("_sum"))
                out.extend(_prom_line(*s) for s in g if s[0].endswith("_count"))
        else:
            out.extend(_prom_line(*s) for s in sorted(rows, key=lambda s: _prom_order(s[1])))
    return "\n".join(out) + "\n"


_PROM_HIST = {f for f, t, _h in PROM_FAMILIES if t == "histogram"}


# ---------------- HTTP ----------------
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        try:
            if u.path == "/api/state":
                self._send(200, json.dumps(build_state()).encode(), "application/json")
            elif u.path in ("/api/history", "/api/depth"):
                q = parse_qs(u.query)
                try:
                    win = int(q.get("window", ["3600"])[0])
                except ValueError:
                    body = json.dumps({"error": "window must be an integer"})
                    self._send(400, body.encode(), "application/json")
                    return
                win = max(300, min(win, RETENTION_DAYS * 86400))
                obj = build_history(win) if u.path == "/api/history" else depth_series(win)
                self._send(200, json.dumps(obj).encode(), "application/json")
            elif u.path == "/api/requests":
                code, obj = query_requests(parse_qs(u.query))
                self._send(code, json.dumps(obj).encode(), "application/json")
            elif u.path == "/metrics":
                body = render_metrics().encode("utf-8")
                self._send(200, body, "text/plain; version=0.0.4; charset=utf-8")
            elif u.path == "/" or u.path == "":
                self._send(200, render_page().encode(), "text/html; charset=utf-8")
            else:
                self._send(404, b"not found", "text/plain")
        except Exception as e:
            self._send(500, json.dumps({"error": str(e)}).encode(), "application/json")


def _parse_boxes(spec):
    """'name=url,name=url' -> [(name,url), ...], skipping malformed entries."""
    out = []
    for part in (spec or "").split(","):
        part = part.strip()
        if not part or "=" not in part:
            continue
        name, _, url = part.partition("=")
        name, url = name.strip(), url.strip()
        if name and url:
            out.append((name, url))
    return out


BOXES = _parse_boxes(DASH_BOXES)
def _unique_services(pairs):
    """Keep the first entry per name; later duplicates are ignored with a warning."""
    out, seen = [], set()
    for name, url in pairs:
        if name in seen:
            print(f"DASH_SERVICES: duplicate name {name!r} ignored ({url})")
            continue
        seen.add(name)
        out.append((name, url))
    return out


SERVICES = _unique_services(_parse_boxes(DASH_SERVICES))


def render_page():
    nav = "".join(
        f'<a class="boxtab{" on" if n == DASH_LABEL else ""}" href="{u}">{n}</a>' for n, u in BOXES
    )
    return PAGE_TEMPLATE.replace("__LABEL__", DASH_LABEL).replace("__BOXNAV__", nav)


PAGE_TEMPLATE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>slotpin · __LABEL__</title>
<style>
:root{--bg:#0b0f14;--panel:#131a22;--panel2:#0f151c;--line:#1e2a36;--fg:#e6edf3;--dim:#7d8da0;--accent:#39d3bb;--warm:#ffb454;--cold:#4a7bd8;--busy:#39d3bb;--bad:#ff5f6d;--good:#39d353}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.4 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
header{display:flex;align-items:center;gap:14px;flex-wrap:wrap;padding:14px 20px;border-bottom:1px solid var(--line);background:var(--panel2);position:sticky;top:0;z-index:5}
header h1{font-size:16px;margin:0;letter-spacing:.5px}
header .cfg{color:var(--dim);font-size:12px}
.boxnav{display:flex;gap:6px}
.boxtab{padding:4px 11px;border-radius:7px;border:1px solid var(--line);color:var(--dim);text-decoration:none;font-size:12px;background:var(--panel)}
.boxtab:hover{color:var(--fg);border-color:var(--accent)}
.boxtab.on{background:var(--accent);color:#04121a;border-color:var(--accent);font-weight:600;pointer-events:none}
.dot{width:9px;height:9px;border-radius:50%;display:inline-block;margin-right:5px;vertical-align:middle}
.dot.g{background:var(--good);box-shadow:0 0 8px var(--good)}.dot.b{background:var(--bad);box-shadow:0 0 8px var(--bad)}.dot.u{background:var(--dim)}
.spacer{flex:1}.clock{color:var(--dim);font-size:12px}
main{padding:18px 20px;max-width:1200px;margin:0 auto}
.wsel{display:flex;gap:6px;margin:2px 0 16px}
.wsel button{background:var(--panel);color:var(--dim);border:1px solid var(--line);border-radius:7px;padding:5px 12px;font:inherit;font-size:12px;cursor:pointer}
.wsel button.on{background:var(--accent);color:#04121a;border-color:var(--accent);font-weight:600}
.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:14px;margin-bottom:18px}
@media(max-width:900px){.grid{grid-template-columns:repeat(2,minmax(0,1fr))}}
.card{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:14px 16px}
.card .lbl{color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.7px;margin-bottom:6px}
.card .big{font-size:28px;font-weight:600}
.card .big.warn{color:var(--warm)}.card .big.crit{color:var(--bad)}
.card .sub{color:var(--dim);font-size:12px;margin-top:4px}
.grp{margin-bottom:18px}
.ghead{display:flex;align-items:baseline;gap:12px;width:100%;background:none;border:0;padding:0;margin:0 0 8px;font:inherit;color:var(--dim);text-align:left;cursor:pointer}
.ghead .gname{font-size:12px;text-transform:uppercase;letter-spacing:1px}
.ghead .gsum{display:none}
.ghead .gcar{font-size:11px}
.sum-warn{color:var(--warm)}.sum-crit{color:var(--bad)}
.ghead .ghint{font-size:11px;color:var(--dim);opacity:.7}
.ghead:hover .gname,.ghead:hover .ghint{color:var(--fg)}
.grp:not(.open) .chs{display:none}
.grp .chs{margin-top:12px}
.grp .grid{margin-bottom:0}
@media(max-width:640px){
 .ghead{padding:9px 12px;margin:0 0 8px;background:var(--panel);border:1px solid var(--line);border-radius:10px}
 .grp.tog .ghead{cursor:pointer}
 .ghead{gap:8px}.ghead .gname{letter-spacing:.5px}
 .ghead .gsum{display:inline;color:var(--fg);font-size:12px;flex:1;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
 .ghead .ghint{display:none}
 .grp.tog:not(.open) .grid,.grp.tog:not(.open) .chs{display:none}
 .grp.open .ghead .gsum{display:none}
}
.card .unit{font-size:14px;color:var(--dim);font-weight:400}
h2{font-size:12px;text-transform:uppercase;letter-spacing:1px;color:var(--dim);margin:20px 0 10px}
.h2top{margin:4px 0 10px}
.slots{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:14px;margin-bottom:22px}
.slot{min-width:0;background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:14px 16px;position:relative;overflow:hidden}
@media(max-width:900px){.slots{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:640px){.slots.multi .slot .st{font-size:16px}.slots.multi .slot .ph{font-size:12px}.slots.multi .slot .meta{font-size:11px}.slots{gap:10px}.slots:not(.multi){grid-template-columns:minmax(0,1fr)}.slots.multi .slot{padding:10px 12px}}
.slot .id{font-size:12px;color:var(--dim)}.slot .st{font-size:20px;font-weight:600;margin:6px 0}
.slot.busy{border-color:var(--busy)}.slot.busy .st{color:var(--busy)}.slot.idle .st{color:var(--dim)}
.slot .meta{font-size:12px;color:var(--dim)}
.slot .ph{font-size:13px;margin:2px 0}.slot .st,.nw{white-space:nowrap}
.slot.busy.warn{border-color:var(--warm)}.slot.busy.warn .st{color:var(--warm)}.slot.busy.warn .bar{background:var(--warm)}
.slot.busy.crit{border-color:var(--bad)}.slot.busy.crit .st{color:var(--bad)}.slot.busy.crit .bar{background:var(--bad)}
.slot .bar{position:absolute;left:0;bottom:0;height:3px;background:var(--busy)}
.slot.busy .bar{animation:pulse 1.4s ease-in-out infinite}@keyframes pulse{0%,100%{opacity:.5}50%{opacity:1}}
.chgrid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px 14px;margin-top:10px}
@media(max-width:900px){.chgrid{grid-template-columns:minmax(0,1fr)}}
.chart{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:10px 14px 8px;overflow:hidden;min-width:0}
.chart .t{color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.6px;display:flex;justify-content:space-between;gap:8px}
.chart .cur{color:var(--fg);font-weight:600}
.chart .rd{height:34px;overflow:hidden;font-size:11.5px;line-height:17px;color:var(--fg)}
.cplot{display:flex;gap:6px;min-width:0}
.yax{flex:0 0 40px;display:flex;flex-direction:column;justify-content:space-between;height:60px;font-size:10px;line-height:1;color:var(--dim);text-align:right}
.cpm{flex:1;min-width:0}
svg.cp,svg.dp{display:block;width:100%;height:60px;touch-action:pan-y;cursor:crosshair}
.dh{display:none;fill:var(--fg);fill-opacity:.08;pointer-events:none}.dh.on{display:block}
.chart .rd .dl{color:var(--dim)}.chart .rd .dl i{display:inline-block;width:10px;height:2px;vertical-align:middle;margin-right:4px}
.gl{stroke:var(--line);stroke-width:1;fill:none}
.nod{fill:var(--dim);font-size:11px}
.xt{position:relative;height:14px;font-size:10px;color:var(--dim);margin-top:2px}
.xt span{position:absolute;transform:translateX(-50%);white-space:nowrap}
.xh{display:none;stroke:var(--fg);stroke-opacity:.6;stroke-width:1;pointer-events:none}.xh.on{display:block}
.mk{fill:none;stroke-width:1.5;vector-effect:non-scaling-stroke}
.mk-down{stroke:var(--bad)}.mk-up{stroke:var(--good)}
.mk-stall{stroke:var(--warm);stroke-dasharray:5 3}.mk-stall_cleared{stroke:var(--warm);stroke-dasharray:1.5 3}
.mk-fail{stroke:var(--bad);stroke-dasharray:1.5 3;opacity:.85}
.leg{display:flex;flex-wrap:wrap;gap:4px 14px;font-size:11px;color:var(--dim);margin-top:8px}
.lm{display:inline-block;width:0;height:11px;border-left:2px solid;vertical-align:middle;margin-right:5px}
.m-down{border-color:var(--bad)}.m-up{border-color:var(--good)}
.m-stall{border-color:var(--warm);border-left-style:dashed}.m-stall_cleared{border-color:var(--warm);border-left-style:dotted}
.m-fail{border-color:var(--bad);border-left-style:dotted}
.chip{background:var(--panel);color:var(--fg);border:1px solid var(--accent);border-radius:20px;padding:3px 12px;font:inherit;font-size:12px;cursor:pointer;margin:0 0 10px}
.chip[hidden]{display:none}
table{width:100%;border-collapse:collapse;font-size:12.5px}
th,td{text-align:right;padding:6px 8px;border-bottom:1px solid var(--line);white-space:nowrap}
th{color:var(--dim);font-weight:500;text-transform:uppercase;font-size:10.5px;letter-spacing:.5px;background:var(--panel2);border-bottom:1px solid var(--line)}
th:first-child,td:first-child{text-align:left}
.pill{padding:1px 7px;border-radius:20px;font-size:11px}
.pill.warm{background:rgba(255,180,84,.16);color:var(--warm)}.pill.cold{background:rgba(74,123,216,.16);color:var(--cold)}
.mono{color:var(--dim)}.tblwrap{background:var(--panel);border:1px solid var(--line);border-radius:10px;overflow-x:auto}
.tlctl{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 10px}
.tlctl .seg{display:flex;flex-wrap:wrap;gap:6px}
.tlctl button,.tlctl select{background:var(--panel);color:var(--dim);border:1px solid var(--line);border-radius:7px;padding:5px 11px;font:inherit;font-size:12px;cursor:pointer}
.tlctl button.on{background:var(--accent);color:#04121a;border-color:var(--accent);font-weight:600}
.tlctl button:disabled{opacity:.4;cursor:default}
.tlctl .pg{display:flex;flex-wrap:wrap;gap:6px;align-items:center;color:var(--dim);font-size:12px;margin-left:auto}
th.srt{cursor:pointer;user-select:none}th.srt:hover{color:var(--fg)}
tr.trow{cursor:pointer}
tr.x-fail td{background:rgba(255,95,109,.16)}
tr.x-miss td{background:rgba(74,123,216,.14)}
tr.x-slow td{background:rgba(255,180,84,.12)}
tr.trow:hover td{filter:brightness(1.25)}
tr.det td{text-align:left;white-space:normal;background:var(--panel2)}
@media(max-width:640px){
 main{padding:14px 12px}header{padding:12px}
 th,td{padding:5px 4px;font-size:11.5px}
 th{font-size:9px;letter-spacing:.2px;white-space:normal;line-height:1.1;vertical-align:bottom}
 th:first-child,td:first-child{padding-left:8px}
 .ctag{margin-left:3px;padding:0 3px;font-size:9.5px}
 table{table-layout:fixed;width:720px}
 td{overflow:hidden;text-overflow:ellipsis}
 th:nth-child(1){width:120px}th:nth-child(2){width:44px}th:nth-child(3){width:44px}th:nth-child(4){width:44px}th:nth-child(5){width:54px}th:nth-child(6){width:42px}
 th:nth-child(n+7){width:60px}
 tr.det td{padding:8px}
}
.dgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(210px,1fr));gap:6px 18px;font-size:12px}
.dgrid span{color:var(--dim)}
.ctag{display:inline-block;margin-left:6px;padding:0 5px;border:1px solid currentColor;border-radius:5px;font-size:10.5px;line-height:15px;vertical-align:middle}
.err{color:var(--bad)}.foot{color:var(--dim);font-size:11px;margin:22px 0 8px;text-align:center}
</style></head><body>
<header>
  <h1>slotpin<span style="color:var(--accent)">.</span>__LABEL__</h1>
  <span class="cfg" id="cfg">…</span>
  <nav class="boxnav">__BOXNAV__</nav>
  <span class="spacer"></span>
  <span id="health"></span><span class="clock" id="clock"></span>
</header>
<main>
  <div class="wsel" id="wsel"></div>
  <h2 class="h2top">Slots (live)</h2>
  <div class="slots" id="slots"></div>
  <div id="cards"></div>
  <h2>Recent requests · <span id="winlbl" class="mono"></span></h2>
  <button type="button" class="chip" id="rngchip" hidden></button>
  <div class="tlctl" id="tlctl">
    <div class="seg" id="tlfilt">
      <button data-f="all" class="on">all</button><button data-f="miss">missed cache</button><button data-f="slow">slow</button><button data-f="failed">failed</button>
    </div>
    <select id="tlroute" aria-label="route"><option value="">all routes</option></select>
    <div class="pg"><span id="tlpos"></span><button id="tlprev">previous</button><button id="tlnext">next</button></div>
  </div>
  <div class="tblwrap"><table><thead><tr id="tlhead">
    <th class="srt" data-s="ts">time</th><th>route</th><th>status</th><th class="srt" data-s="dur_s">duration</th><th>queue wait</th><th class="srt" data-s="ttft_s">TTFT</th>
    <th>new tokens</th><th>cached %</th><th>generated</th><th>decode t/s</th><th>draft accept %</th><th>stop reason</th>
  </tr></thead><tbody id="rows"></tbody></table></div>
  <div class="foot" id="foot"></div>
</main>
<script>
const $=id=>document.getElementById(id);
const WINS=[["Live 15m",900],["1h",3600],["24h",86400],["72h",259200],["7d",604800]];
let curWin=900;
function fmt(x,d=1){return x==null?'—':(typeof x==='number'?x.toFixed(d):x);}
function hhmmss(ep){return new Date(ep*1000).toLocaleTimeString('en-GB');}
function tclock(iso){return iso?new Date(iso).toLocaleTimeString('en-GB'):'—';}
function gb(mb){return mb==null?null:mb/1024;}

$('wsel').innerHTML=WINS.map(([l,s])=>`<button data-w="${s}" class="${s===curWin?'on':''}">${l}</button>`).join('');
$('wsel').addEventListener('click',e=>{const b=e.target.closest('button');if(!b)return;
  curWin=+b.dataset.w;[...$('wsel').children].forEach(x=>x.classList.toggle('on',+x.dataset.w===curWin));
  tlWindow();refresh();});

// ---- escaping: every API string goes through esc() before it reaches innerHTML ----
function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
function fnum(x,d=1){return (typeof x==='number'&&isFinite(x))?x.toFixed(d):'—';}
function fint(x){return (typeof x==='number'&&isFinite(x))?x.toLocaleString():'—';}
function fdur(s){if(s==null)return '—';s=Math.round(s);return s<60?s+'s':(s<3600?((s/60|0)+'m '+(s%60)+'s'):((s/3600|0)+'h '+((s%3600)/60|0)+'m'));}
function fstamp(ep){if(typeof ep!=='number')return '—';const d=new Date(ep*1000),t=d.toLocaleTimeString('en-GB');
  return d.toDateString()===new Date().toDateString()?t:(d.toLocaleDateString('en-GB',{day:'2-digit',month:'short'})+' '+t);}

// ---- turn list ----
const TAGS=['#39d3bb','#5aa2ff','#b18cff','#ff8fc7','#a6e22e','#ff9f43','#4dd0e1','#d8c9a3'];
function tagColor(p){let h=2166136261;for(let i=0;i<p.length;i++){h^=p.charCodeAt(i);h=Math.imul(h,16777619)>>>0;}return TAGS[h%TAGS.length];}
const PAGE=50;
const tl={range:null,off:0,filter:'all',route:'',sort:'ts',dir:-1,exp:null,rows:[],total:0,slow:null,routes:new Set(),sig:'',last:0,timer:null,busy:false,seq:0,err:false};
function rowKey(r){return [r.ts,r.route,r.prefix,r.dur_s,r.slot].join('|');}
function tlMinGap(){return curWin>3600?15000:3000;}
function tlSchedule(force){
  if(tl.timer){clearTimeout(tl.timer);tl.timer=null;}
  const gap=force?3000:tlMinGap();
  const wait=Math.max(0,tl.last+gap-Date.now());
  tl.timer=setTimeout(tlLoad,wait);
}
async function tlLoad(){
  tl.timer=null;
  if(tl.busy){tlSchedule(true);return;}
  tl.busy=true;tl.last=Date.now();const my=++tl.seq;
  const q='/api/requests?window='+curWin+'&offset='+tl.off+'&limit='+PAGE+'&filter='+tl.filter+(tl.route?('&route='+encodeURIComponent(tl.route)):'')+(tl.range?('&from='+tl.range.from+'&to='+tl.range.to):'');
  let j=null;
  try{ const r=await fetch(q,{cache:'no-store'}); if(r.ok) j=await r.json(); }catch(e){}
  tl.busy=false;
  if(my===tl.seq){
    if(j&&Array.isArray(j.rows)){
      tl.err=false;tl.rows=j.rows;tl.total=j.total||0;tl.slow=j.slow_ttft_s;
      j.rows.forEach(r=>{if(r.route)tl.routes.add(r.route);});
      if(tl.route)tl.routes.add(tl.route);
      if(!j.rows.length&&tl.total>0&&tl.off>0){ tl.off=Math.max(0,Math.floor((tl.total-1)/PAGE)*PAGE); tlRender(); tlSchedule(true); return; }
    } else tl.err=true;
    tlRender();
  }
  tlSchedule(false);
}
function setRange(from,to){tl.range={from:from,to:to};tl.off=0;tl.exp=null;tl.sig='';tlRender();tlSchedule(true);
  const el=$('tlctl');if(el&&el.scrollIntoView)el.scrollIntoView({behavior:'smooth',block:'nearest'});}
$('rngchip').addEventListener('click',()=>{tl.range=null;tl.off=0;tl.exp=null;tlRender();tlSchedule(true);});
function tlWindow(){tl.range=null;tl.off=0;tl.exp=null;tl.routes=new Set();tl.sig='';tl.rows=[];tl.total=0;tlRender();tlSchedule(true);}
function tlDetail(r){
  const it=(k,v)=>`<div><span>${esc(k)}</span> ${v}</div>`;
  const pf=(typeof r.new_tokens==='number'&&r.new_tokens>=2000)?(fnum(r.prefill_tps,0)+' t/s'):'n/a (under 2,000 tokens processed)';
  const gbv=mb=>(typeof mb==='number')?(mb/1024).toFixed(1)+' GB':'—';
  const en=(typeof r.energy_fair_wh==='number')?r.energy_fair_wh:r.energy_turn_wh;
  return '<div class="dgrid">'+
    it('prefill',esc(pf))+
    (r.cacheram_restore?it('RAM-cache restore',esc(fint(r.restored_tokens))+' tokens'):'')+
    it('restore',esc(fnum(r.upstream_restore_ms,0))+' ms · '+esc(fint(r.upstream_restore_bytes))+' B')+
    it('cache source',esc(r.upstream_cache||'—'))+
    it('miss reason',esc(r.upstream_cache_miss_reason||'—'))+
    it('snapshot',esc(fnum(r.upstream_snapshot_ms,0))+' ms · '+esc(fint(r.upstream_snapshot_bytes))+' B')+
    it('memory at start',esc(gbv(r.mem_available_start_mb)))+
    it('memory minimum',esc(gbv(r.mem_available_min_mb)))+
    it('energy',esc(fnum(en,2))+' Wh')+
    it('slot',esc(r.slot==null?'—':r.slot))+
    it('served',esc(r.served||'—'))+'</div>';
}
function tlRow(r){
  const failed=r.status==='failed';
  const miss=!failed&&r.served!=null&&r.served!=='warm';
  const slow=!failed&&tl.slow!=null&&typeof r.ttft_s==='number'&&r.ttft_s>tl.slow;
  const cls=failed?'x-fail':(miss?'x-miss':(slow?'x-slow':''));
  const k=rowKey(r);
  const tag=r.prefix?`<span class="ctag" style="color:${tagColor(String(r.prefix))}" title="conversation">${esc(String(r.prefix).slice(0,4))}</span>`:'';
  let status;
  if(failed) status='<span class="err">failed · '+esc(r.fail_reason||'unknown')+(r.upstream_status!=null?(' · '+esc(r.upstream_status)):'')+'</span>';
  else status=esc(r.served||'ok');
  const acc=(r.draft_n>0&&r.draft_n_accepted!=null)?(100*r.draft_n_accepted/r.draft_n).toFixed(0)+'%':'—';
  let h=`<tr class="trow ${cls}" data-k="${esc(k)}"><td>${esc(fstamp(r.ts))}${tag}</td><td class="rt" title="${esc(r.route||'')}">${esc(r.route||'—')}</td><td title="${esc(failed?('failed · '+(r.fail_reason||'unknown')):(r.served||'ok'))}">${status}</td><td>${esc(fnum(r.dur_s,1))}</td><td>${esc(r.queue_wait_ms==null?'—':fnum(r.queue_wait_ms,0)+' ms')}</td><td>${esc(fnum(r.ttft_s,2))}</td><td>${esc(fint(r.new_tokens))}</td><td>${esc(fnum(r.cached_pct,0))}</td><td>${esc(fint(r.completion_n))}</td><td>${esc(fnum(r.decode_tps,1))}</td><td>${esc(acc)}</td><td class="mono">${esc(r.stop_reason||'—')}</td></tr>`;
  if(tl.exp===k) h+=`<tr class="det"><td colspan="12">${tlDetail(r)}</td></tr>`;
  return h;
}
function tlRender(){
  const w=WINS.find(x=>x[1]===curWin);
  $('winlbl').textContent=(tl.range?'time range':(w?w[0]:''))+' · newest first';
  $('rngchip').hidden=!tl.range;
  if(tl.range)$('rngchip').textContent='time range: '+fstamp(tl.range.from)+' – '+fstamp(tl.range.to)+' ✕';
  const rows=tl.rows.slice();
  const key=tl.sort, dir=tl.dir;
  rows.sort((a,b)=>{const x=a[key],y=b[key];
    if(x==null&&y==null)return 0; if(x==null)return 1; if(y==null)return -1;
    return (x-y)*dir;});
  $('rows').innerHTML=rows.map(tlRow).join('')||`<tr><td colspan="12" class="mono" style="text-align:center;padding:20px">${tl.err?'could not load requests':'no requests'}</td></tr>`;
  const a=tl.rows.length?tl.off+1:0, b=tl.off+tl.rows.length;
  $('tlpos').textContent=tl.rows.length?('showing '+a.toLocaleString()+'–'+b.toLocaleString()+' of '+tl.total.toLocaleString()):'showing 0 of '+tl.total.toLocaleString();
  $('tlprev').disabled=tl.off<=0; $('tlnext').disabled=tl.off+PAGE>=tl.total;
  [...$('tlfilt').children].forEach(x=>x.classList.toggle('on',x.dataset.f===tl.filter));
  [...$('tlhead').querySelectorAll('th.srt')].forEach(th=>{const on=th.dataset.s===tl.sort;
    th.textContent=th.textContent.replace(/\s*[▾▴]$/,'')+(on?(tl.dir<0?' ▾':' ▴'):'');});
  const sel=$('tlroute'), list=['',...[...tl.routes].sort()], sig=list.join('\u0001')+'|'+tl.route;
  if(sig!==tl.sig){ tl.sig=sig;
    sel.innerHTML=list.map(v=>`<option value="${esc(v)}"${v===tl.route?' selected':''}>${v===''?'all routes':esc(v)}</option>`).join(''); }
}
$('tlfilt').addEventListener('click',e=>{const b=e.target.closest('button');if(!b)return;tl.filter=b.dataset.f;tl.off=0;tl.exp=null;tlRender();tlSchedule(true);});
$('tlroute').addEventListener('change',e=>{tl.route=e.target.value;tl.off=0;tl.exp=null;tl.sig='';tlRender();tlSchedule(true);});
$('tlprev').addEventListener('click',()=>{tl.off=Math.max(0,tl.off-PAGE);tl.exp=null;tlSchedule(true);});
$('tlnext').addEventListener('click',()=>{tl.off+=PAGE;tl.exp=null;tlSchedule(true);});
$('tlhead').addEventListener('click',e=>{const th=e.target.closest('th.srt');if(!th)return;
  if(tl.sort===th.dataset.s)tl.dir=-tl.dir;else{tl.sort=th.dataset.s;tl.dir=-1;}tlRender();});
$('rows').addEventListener('click',e=>{const tr=e.target.closest('tr.trow');if(!tr)return;
  tl.exp=(tl.exp===tr.dataset.k)?null:tr.dataset.k;tlRender();});

// ---- charts: inline SVG, one shared time axis and one crosshair across all charts ----
const CH_H=60, PADX=5, PADT=5, PADB=5, MAXEV=40, CH_GAP=14;
const CHW={};   // chart id -> {W,tmin,tmax,rd(t),hit(vx)}
const cs={html:null,at:0,win:0,w:0,force:false,hover:0,last:null};
function hovering(){return Date.now()-cs.hover<2500;}
function finite(x){return typeof x==='number'&&isFinite(x);}
function runsOf(pts,w){const out=[];let cur=[];
  pts.forEach(p=>{if(cur.length&&p.t-cur[cur.length-1].t>w*1.5){out.push(cur);cur=[];}cur.push(p);});
  if(cur.length)out.push(cur);return out;}
function dotsSvg(list,col){
  if(!list.length)return '';
  if(list.length<=40)return list.map(d=>`<circle cx="${d[0].toFixed(1)}" cy="${d[1].toFixed(1)}" r="3" fill="${col}"/>`).join('');
  return `<path d="${list.map(d=>'M'+d[0].toFixed(1)+' '+d[1].toFixed(1)+'h0').join('')}" stroke="${col}" stroke-width="6" stroke-linecap="round" fill="none"/>`;
}
function xticks(tmin,tmax){
  const span=tmax-tmin, steps=[60,300,600,900,1800,3600,7200,10800,21600,43200,86400];
  const step=steps.find(s=>span/s<=7)||86400, tz=-new Date(tmin*1000).getTimezoneOffset()*60, out=[];
  for(let t=Math.ceil((tmin+tz)/step)*step-tz;t<=tmax;t+=step)out.push(t);
  return out.map(t=>{const d=new Date(t*1000);let lab;
    if(step>=86400)lab=d.toLocaleDateString('en-GB',{day:'2-digit',month:'short'});
    else{lab=d.toLocaleTimeString('en-GB',{hour:'2-digit',minute:'2-digit'});if(span>86400)lab=d.toLocaleDateString('en-GB',{weekday:'short'})+' '+lab;}
    return [t,lab];});
}
// o: {id,title,val,ymin,ymax,ymaxMin,yfmt,int,col,rows,lines,bars,stack,nofail,nohit}
//  nohit: its markers do not filter the turn list (side-service charts)
//  lines: [{col,w,pts:[{t,v,v2}],band,light}]; bars: {col,w,pts}; stack: {w,pts:[{t,a,b,c}],cols}
//  rows (readout): [{lab,col,w,pts,fmt}] ; pts may carry x (already escaped html, e.g. miss reasons)
function mkChart(o,ctx){
  const {tmin,tmax,W}=ctx, pw=W-2*PADX, ph=CH_H-PADT-PADB;
  const X=t=>PADX+Math.max(0,Math.min(1,(t-tmin)/(tmax-tmin)))*pw;
  let ymin=o.ymin==null?0:o.ymin, ymax=o.ymax;
  if(ymax==null){
    let m=o.ymaxMin||0;
    (o.lines||[]).forEach(s=>s.pts.forEach(p=>{m=Math.max(m,p.v,p.v2==null?p.v:p.v2);}));
    if(o.bars)o.bars.pts.forEach(p=>{m=Math.max(m,p.v);});
    if(o.stack)o.stack.pts.forEach(p=>{m=Math.max(m,p.a+p.b+p.c);});
    ymax=o.int?Math.max(1,Math.ceil(m)):m;
  }
  if(!(ymax>ymin))ymax=ymin+1;
  const Y=v=>PADT+(1-(Math.max(ymin,Math.min(ymax,v))-ymin)/(ymax-ymin))*ph;
  const cx=(p,w)=>X(Math.min(tmax,p.t+w/2));
  let g='';
  // grid: baseline, top and the shared time ticks
  const ticks=xticks(tmin,tmax);
  g+=`<path class="gl" d="M0 ${Y(ymin).toFixed(1)}H${W}M0 ${Y(ymax).toFixed(1)}H${W}${ticks.map(([t])=>'M'+X(t).toFixed(1)+' '+PADT+'V'+(CH_H-PADB)).join('')}"/>`;
  let any=false;
  if(o.stack){
    const s=o.stack, layers=[[],[],[]], dots=[[],[],[]];
    runsOf(s.pts,s.w).forEach(run=>{
      any=true;
      const tops=run.map(p=>[p.a,p.a+p.b,p.a+p.b+p.c]);
      if(run.length<2){const p=run[0];tops[0].forEach((v,k)=>dots[k].push([cx(p,s.w),Y(v)]));return;}
      for(let k=0;k<3;k++){
        let d='M'+cx(run[0],s.w).toFixed(1)+' '+Y(tops[0][k]).toFixed(1);
        run.forEach((p,i)=>{d+='L'+cx(p,s.w).toFixed(1)+' '+Y(tops[i][k]).toFixed(1);});
        for(let i=run.length-1;i>=0;i--)d+='L'+cx(run[i],s.w).toFixed(1)+' '+Y(k?tops[i][k-1]:0).toFixed(1);
        layers[k].push(d+'Z');
      }
    });
    for(let k=0;k<3;k++){
      if(layers[k].length)g+=`<path d="${layers[k].join('')}" fill="${s.cols[k]}" fill-opacity=".55" stroke="none"/>`;
      g+=dotsSvg(dots[k],s.cols[k]);
    }
  }
  if(o.bars){
    const b=o.bars, bw=Math.max(2,Math.min(14,b.w/(tmax-tmin)*pw-1)), base=Y(ymin).toFixed(1);
    if(o.rows&&o.rows[0].pts.length)any=true;
    if(b.pts.length){
      g+=`<path d="${b.pts.map(p=>{const x=cx(p,b.w);return 'M'+(x-bw/2).toFixed(1)+' '+base+'V'+Y(p.v).toFixed(1)+'h'+bw.toFixed(1)+'V'+base+'Z';}).join('')}" fill="${b.col}" fill-opacity=".85"/>`;}
    o.barw=bw;
  }
  const downs=ctx.mk.filter(m=>m.kind==='down').map(m=>m.t), maxGap=(tmax-tmin)/6;
  (o.lines||[]).forEach(s=>{
    const dots=[];let band='',line='',whisk='',conn='';
    const runs=runsOf(s.pts,s.w), sparse=s.pts.length<0.4*((tmax-tmin)/s.w);
    // faint connector across empty buckets, but not over a gap longer than a sixth of the window
    // or one that contains an upstream `down` event
    for(let i=1;i<runs.length;i++){
      const a=runs[i-1][runs[i-1].length-1], b=runs[i][0];
      if(b.t-a.t>maxGap||downs.some(t=>t>=a.t&&t<=b.t+s.w))continue;
      conn+='M'+cx(a,s.w).toFixed(1)+' '+Y(a.v).toFixed(1)+'L'+cx(b,s.w).toFixed(1)+' '+Y(b.v).toFixed(1);
    }
    runs.forEach(run=>{
      any=true;
      if(sparse&&run.length>1)run.forEach(p=>dots.push([cx(p,s.w),Y(p.v)]));
      if(run.length<2){const p=run[0],x=cx(p,s.w);dots.push([x,Y(p.v)]);
        if(s.band&&p.v2!=null&&p.v2>p.v)whisk+='M'+x.toFixed(1)+' '+Y(p.v2).toFixed(1)+'V'+Y(p.v).toFixed(1);return;}
      line+=run.map((p,i)=>(i?'L':'M')+cx(p,s.w).toFixed(1)+' '+Y(p.v).toFixed(1)).join('');
      if(s.band){
        band+=run.map((p,i)=>(i?'L':'M')+cx(p,s.w).toFixed(1)+' '+Y(p.v2==null?p.v:p.v2).toFixed(1)).join('')+
              [...run].reverse().map(p=>'L'+cx(p,s.w).toFixed(1)+' '+Y(p.v).toFixed(1)).join('')+'Z';
      }
    });
    const op=s.light?'.45':'1';
    if(conn)g+=`<path class="cn" d="${conn}" stroke="${s.col}" stroke-opacity=".3" stroke-width="1" fill="none"/>`;
    if(band)g+=`<path d="${band}" fill="${s.col}" fill-opacity=".2" stroke="none"/>`;
    if(whisk)g+=`<path d="${whisk}" stroke="${s.col}" stroke-opacity=".5" stroke-width="2" fill="none"/>`;
    if(line)g+=`<path d="${line}" stroke="${s.col}" stroke-opacity="${op}" stroke-width="1.6" fill="none" stroke-linejoin="round"/>`;
    g+=dotsSvg(dots,s.col);
  });
  if(!any)g+=`<text x="${W/2}" y="${CH_H/2+4}" text-anchor="middle" class="nod">no data</text>`;
  // markers: events as lines (with a title), failure buckets as one dashed path
  const mk=ctx.mk.map(m=>({...m,x:X(m.kind==='fail'?m.t+ctx.rw/2:m.t)}));
  let fm='';
  mk.forEach(m=>{
    if(m.kind==='fail'){if(!o.nofail)fm+='M'+m.x.toFixed(1)+' 0V'+CH_H;return;}
    g+=`<line class="mk mk-${m.kind}" x1="${m.x.toFixed(1)}" x2="${m.x.toFixed(1)}" y1="0" y2="${CH_H}"><title>${esc(m.kind.replace('_',' ')+' · '+fstamp(m.t)+(m.detail?' · '+m.detail:''))}</title></line>`;
  });
  if(fm)g+=`<path class="mk mk-fail" d="${fm}"/>`;
  g+=`<line class="xh" x1="0" x2="0" y1="0" y2="${CH_H}"/>`;
  const f=o.yfmt||(v=>fnum(v,1));
  const xt=ticks.map(([t,lab])=>{const pc=100*(X(t)/W);return pc>96?'':`<span style="left:${pc.toFixed(1)}%">${esc(lab)}</span>`;}).join('');
  const rows=o.rows||(o.lines||[]).map(s=>({lab:s.lab,col:s.col,w:s.w,pts:s.pts,fmt:s.fmt}));
  const tol=Math.max(7,(o.barw||0)/2);
  CHW[o.id]={W,tmin,tmax,
    rd(t){
      const parts=[];let extra='';
      rows.forEach(r=>{const p=r.pts.find(q=>q.t<=t&&t<q.t+r.w);if(!p)return;
        parts.push(`<span style="color:${r.col}">${esc(r.lab)} ${esc(r.fmt?r.fmt(p):f(p.v))}</span>`);
        if(p.x&&!extra)extra=` <span class="mono">· ${p.x}</span>`;});
      return `<b>${esc(fstamp(t))}</b> `+(parts.join(' · ')||'<span class="mono">no data</span>')+extra;},
    hit(vx){if(o.nohit)return null;let best=null,bd=tol;
      mk.forEach(m=>{const d=Math.abs(m.x-vx);if(d<=bd){bd=d;best=m;}});
      if(!best)return null;
      const a=Math.floor(best.t/ctx.rw)*ctx.rw;return {from:a,to:a+ctx.rw};}};
  return `<div class="chart" data-id="${esc(o.id)}"><div class="t"><span>${esc(o.title)}</span><span class="cur">${esc(o.val)}</span></div>`+
    `<div class="rd"></div><div class="cplot"><div class="yax"><span>${esc(f(ymax))}</span><span>${esc(f(ymin))}</span></div>`+
    `<div class="cpm"><svg class="cp" viewBox="0 0 ${W} ${CH_H}" preserveAspectRatio="none" role="img" aria-label="${esc(o.title)} over time">${g}</svg><div class="xt">${xt}</div></div></div></div>`;
}
// ---- depth charts: speed against context depth, one point per prompt_n bin (equal spacing = log2) ----
const DPW={};   // chart id -> {rd(bin index), leg}
const DCOL={all:null,'1':'#39d3bb','2':'#ffb454','3':'#5aa2ff','4+':'#ff8fc7','?':'#7d8da0'};
// o: {id,title,col,unit,d,dep} ; dep: {n,series:[{key,bins:[{n,p25,p50,p75}]}]} from /api/history depth
function depthChart(o,ctx,labels,edges,few){
  const {W}=ctx, pw=W-2*PADX, ph=CH_H-PADT-PADB, nb=labels.length, dep=o.dep||{}, ser=Array.isArray(dep.series)?dep.series:[];
  const bx=i=>PADX+(i+0.5)/nb*pw, ex=k=>PADX+k/nb*pw;
  let m=0; ser.forEach(s=>s.bins.forEach(b=>{if(finite(b.p50))m=Math.max(m,b.p50,finite(b.p75)?b.p75:0);}));
  const ymax=m>0?m:1, Y=v=>PADT+(1-Math.max(0,Math.min(ymax,v))/ymax)*ph;
  let g=`<path class="gl" d="M0 ${Y(0).toFixed(1)}H${W}M0 ${Y(ymax).toFixed(1)}H${W}${edges.map((_,k)=>'M'+ex(k+1).toFixed(1)+' '+PADT+'V'+(CH_H-PADB)).join('')}"/>`;
  g+=`<rect class="dh" x="0" y="0" width="${(pw/nb).toFixed(1)}" height="${CH_H}"/>`;
  const band=ser.length===1, cols={};
  ser.forEach((s,si)=>{
    const col=DCOL[s.key]||o.col; cols[s.key]=col;
    const pts=s.bins.map((b,i)=>({i,b})).filter(p=>finite(p.b.p50));
    if(!pts.length)return;
    let line='',bd='',dots='';
    pts.forEach((p,k)=>{line+=(k?'L':'M')+bx(p.i).toFixed(1)+' '+Y(p.b.p50).toFixed(1);});
    if(band&&pts.length>1){
      bd=pts.map((p,k)=>(k?'L':'M')+bx(p.i).toFixed(1)+' '+Y(finite(p.b.p75)?p.b.p75:p.b.p50).toFixed(1)).join('')+
         [...pts].reverse().map(p=>'L'+bx(p.i).toFixed(1)+' '+Y(finite(p.b.p25)?p.b.p25:p.b.p50).toFixed(1)).join('')+'Z';}
    pts.forEach(p=>{const hollow=p.b.n<few;
      dots+=`<circle cx="${bx(p.i).toFixed(1)}" cy="${Y(p.b.p50).toFixed(1)}" r="3" fill="${hollow?'var(--panel)':col}" stroke="${col}" stroke-width="1.5"${hollow?' class="few"':''}/>`;});
    if(bd)g+=`<path d="${bd}" fill="${col}" fill-opacity=".2" stroke="none"/>`;
    if(pts.length>1)g+=`<path d="${line}" stroke="${col}" stroke-width="1.6" fill="none" stroke-linejoin="round"/>`;
    g+=dots;
  });
  if(!ser.length)g+=`<text x="${W/2}" y="${CH_H/2+4}" text-anchor="middle" class="nod">no data</text>`;
  const f=v=>fnum(v,o.d);
  const xt=edges.map((e,k)=>`<span style="left:${(100*ex(k+1)/W).toFixed(1)}%">${esc(e>=1024?(e/1024)+'K':e)}</span>`).join('');
  const kl=k=>k==='all'?'':(k==='?'?'conc. unknown':(k+' slot'+(k==='1'?'':'s')));
  const leg=ser.length>1?`<span class="dl">${ser.map(s=>`<span><i style="background:${cols[s.key]}"></i>${esc(kl(s.key))}</span>`).join(' · ')}</span>`:'';
  DPW[o.id]={nb,leg,
    rd(i){const parts=[];
      ser.forEach(s=>{const b=s.bins[i];if(!b||!finite(b.p50))return;
        parts.push(`<span style="color:${cols[s.key]}">${esc((kl(s.key)?kl(s.key)+' ':'')+f(b.p50)+' '+o.unit)}`+
          (finite(b.p25)&&finite(b.p75)&&b.n>1?esc(' ('+f(b.p25)+'–'+f(b.p75)+')'):'')+esc(' · n='+b.n+(b.n<few?' few':''))+'</span>');});
      return `<b>${esc(labels[i]||'')}</b> `+(parts.join(' · ')||'<span class="mono">no data</span>');}};
  return `<div class="chart depth" data-id="${esc(o.id)}"><div class="t"><span>${esc(o.title)}</span><span class="cur">${esc(dep.n?fint(dep.n)+' turns':'—')}</span></div>`+
    `<div class="rd">${leg}</div><div class="cplot"><div class="yax"><span>${esc(f(ymax))}</span><span>${esc(f(0))}</span></div>`+
    `<div class="cpm"><svg class="dp" viewBox="0 0 ${W} ${CH_H}" preserveAspectRatio="none" role="img" aria-label="${esc(o.title)}">${g}</svg><div class="xt">${xt}</div></div></div></div>`;
}
function depthPos(e,svg){
  const box=svg.closest('.chart'), sp=box&&DPW[box.dataset.id]; if(!sp)return null;
  const r=svg.getBoundingClientRect(), W=+svg.getAttribute('viewBox').split(' ')[2], vx=(e.clientX-r.left)/(r.width||W)*W;
  return Math.max(0,Math.min(sp.nb-1,Math.floor((vx-PADX)/(W-2*PADX)*sp.nb)));
}
function dhairs(on,i){
  [...$('cards').querySelectorAll('.chart.depth')].forEach(el=>{
    const sp=DPW[el.dataset.id], hl=el.querySelector('.dh'), rd=el.querySelector('.rd'); if(!sp||!hl)return;
    if(on){const W=+el.querySelector('svg.dp').getAttribute('viewBox').split(' ')[2];
      hl.setAttribute('x',(PADX+i/sp.nb*(W-2*PADX)).toFixed(1));hl.classList.add('on');rd.innerHTML=sp.rd(i);}
    else{hl.classList.remove('on');rd.innerHTML=sp.leg;}});
}
const LEG=`<div class="leg"><span><i class="lm m-down"></i>down</span><span><i class="lm m-up"></i>up</span><span><i class="lm m-stall"></i>stall</span><span><i class="lm m-stall_cleared"></i>stall cleared</span><span><i class="lm m-fail"></i>failures</span><span class="mono">click a marker to filter the turn list</span></div>`;
// v: window values from the cards, as display strings
function chartBlocks(hi,v,st){
  if(!hi)return {health:'',perf:'',cache:'',services:'',system:''};
  // two columns above 900 px (matches the .chgrid media query), else one. Every chart gets the
  // same W = column width - 76 (40 px y-label gutter + 6 gap + 28 padding + 2 border), so
  // all plot areas are equally wide and start at the same offset inside their column.
  const cw=$('cards').clientWidth||640, two=!(typeof window!=='undefined'&&window.innerWidth)||window.innerWidth>900;
  const W=Math.max(120,Math.round((two?(cw-CH_GAP)/2:cw)-76));
  const gap=curWin>3600?15000:0, now=Date.now();
  if(cs.html&&!cs.force&&cs.win===curWin&&cs.w===W&&now-cs.at<gap)return cs.html;
  const tmax=hi.now, tmin=tmax-hi.window_sec, rw=hi.request_bucket_sec||60, sw=hi.sample_bucket_sec||60;
  const rs=Array.isArray(hi.request_series)?hi.request_series:[], sm=Array.isArray(hi.samples)?hi.samples:[];
  const KINDS=['down','up','stall','stall_cleared'];
  const mk=(hi.events||[]).filter(e=>KINDS.includes(e.kind)&&finite(e.t)).sort((a,b)=>a.t-b.t).slice(-MAXEV)
    .map(e=>({kind:e.kind,t:e.t,detail:e.detail}));
  rs.forEach(p=>{if(p.failed>0)mk.push({kind:'fail',t:p.t});});
  const ctx={tmin,tmax,W,rw,mk};
  const pts=(arr,f)=>arr.filter(p=>finite(f(p))).map(p=>({t:p.t,v:f(p)}));
  const band=(arr,a,b)=>arr.filter(p=>finite(p[a])).map(p=>({t:p.t,v:p[a],v2:finite(p[b])?p[b]:p[a]}));
  const bandFmt=(d,u)=>p=>fnum(p.v,d)+' '+u+(p.v2!==p.v?' (p95 '+fnum(p.v2,d)+')':'');
  const C={a:'#39d3bb',w:'#ffb454',c:'#5aa2ff',b:'#ff5f6d',g:'#39d353',d:'#7d8da0'};
  const bandLine=(id,title,val,key,d,u,col)=>mkChart({id,title,val,
    lines:[{lab:'p50',col,w:rw,pts:band(rs,key+'_p50',key+'_p95'),band:true,fmt:bandFmt(d,u)}]},ctx);
  const pctChart=(id,title,val,key,col,extraKey)=>mkChart({id,title,val,ymin:0,ymax:100,yfmt:x=>fnum(x,0)+'%',
    lines:[{lab:title,col,w:rw,pts:rs.filter(p=>finite(p[key])).map(p=>({t:p.t,v:p[key],
      x:extraKey&&p[extraKey]&&Object.keys(p[extraKey]).length?('miss reasons: '+Object.keys(p[extraKey]).sort().map(k=>esc(k)+' ×'+esc(p[extraKey][k])).join(', ')):''})),
      fmt:p=>fnum(p.v,1)+'%'}]},ctx);
  // memory: stacked free / page cache / other used, swap and GTT as lines
  const total=st&&st.system&&finite(st.system.mem_total_mb)?st.system.mem_total_mb/1024:null;
  const stk=sm.filter(p=>finite(p.mem_free_gb)&&finite(p.page_cache_gb)).map(p=>{
    const o=total==null?0:Math.max(0,total-p.mem_free_gb-p.page_cache_gb);
    return {t:p.t,a:p.mem_free_gb,b:p.page_cache_gb,c:o};});
  const gbf=x=>fnum(x,1)+' GB', sk=['#39d353','#5aa2ff','#7d8da0'];
  const memChart=mkChart({id:'memory',title:'Memory',val:v.mem,ymaxMin:total||0,yfmt:gbf,
    stack:{w:sw,pts:stk,cols:sk},
    lines:[{lab:'swap used',col:C.b,w:sw,pts:pts(sm,p=>p.swap_used_gb)},{lab:'GTT',col:C.w,w:sw,pts:pts(sm,p=>p.gtt_gb)}],
    rows:[{lab:'free',col:sk[0],w:sw,pts:stk.map(p=>({t:p.t,v:p.a})),fmt:p=>gbf(p.v)},
          {lab:'cache',col:sk[1],w:sw,pts:stk.map(p=>({t:p.t,v:p.b})),fmt:p=>gbf(p.v)},
          {lab:'other',col:sk[2],w:sw,pts:stk.map(p=>({t:p.t,v:p.c})),fmt:p=>gbf(p.v)},
          {lab:'swap',col:C.b,w:sw,pts:pts(sm,p=>p.swap_used_gb),fmt:p=>gbf(p.v)},
          {lab:'GTT',col:C.w,w:sw,pts:pts(sm,p=>p.gtt_gb),fmt:p=>gbf(p.v)}]},ctx);
  const barChart=(id,title,val,f,col,nofail)=>mkChart({id,title,val,int:true,nofail,
    bars:{w:rw,col,pts:pts(rs,f).filter(p=>p.v>0)},
    rows:[{lab:title,col,w:rw,pts:pts(rs,f),fmt:p=>fnum(p.v,0)}],yfmt:x=>fnum(x,0)},ctx);
  const tempChart=(id,title,val,mean,max)=>mkChart({id,title,val,ymin:20,ymax:100,yfmt:x=>fnum(x,0)+'°C',
    lines:[{lab:'max',col:C.w,w:sw,pts:pts(sm,p=>p[max]),light:true,fmt:p=>fnum(p.v,1)+'°C'}].concat(mean?
      [{lab:'mean',col:C.w,w:sw,pts:pts(sm,p=>p[mean]),fmt:p=>fnum(p.v,1)+'°C'}]:[])},ctx);
  const hasNvme=sm.some(p=>finite(p.nvme_temp_max_c));
  // depth charts: decode and prefill speed per prompt_n bin, right under their time charts
  const dp=(hi.depth&&typeof hi.depth==='object')?hi.depth:{}, dl=Array.isArray(dp.bins)?dp.bins:[], de=Array.isArray(dp.edges)?dp.edges:[], few=finite(dp.few_below)?dp.few_below:3;
  const depthDec=depthChart({id:'depth_decode',title:'Decode vs depth',col:C.a,unit:'t/s',d:1,dep:dp.decode},ctx,dl,de,few);
  const depthPre=depthChart({id:'depth_prefill',title:'Prefill vs depth',col:C.c,unit:'t/s',d:0,dep:dp.prefill},ctx,dl,de,few);
  const cg=(...charts)=>LEG+'<div class="chgrid">'+charts.join('')+'</div>';
  const html={
    health:cg(barChart('failures','Failures per bucket',v.fail,p=>p.failed,C.b,true),memChart),
    perf:cg(bandLine('decode','Decode',v.decode,'decode',1,'t/s',C.a),bandLine('prefill','Prefill',v.prefill,'prefill',0,'t/s',C.c),
      depthDec,depthPre,
      bandLine('ttft','TTFT',v.ttft,'ttft',2,'s',C.w),barChart('requests','Requests per bucket',v.req,p=>p.n+p.failed,C.a),
      pctChart('draft','Draft accept %',v.draft,'draft_accept_pct',C.g)),
    cache:cg(pctChart('cachehit','Cache hit %',v.hit,'cache_hit_pct',C.c),
      pctChart('miss','Miss %',v.miss,'miss_pct',C.b,'miss_reasons'),bandLine('restore','Restore ms',v.restore,'restore_ms',0,'ms',C.w)),
    services:svcCharts(hi,ctx,band,bandFmt,pts,C),
    system:cg(mkChart({id:'gtt',title:'GPU memory',val:v.gtt,yfmt:gbf,lines:[{lab:'GTT',col:C.a,w:sw,pts:pts(sm,p=>p.gtt_gb),fmt:p=>gbf(p.v)}]},ctx),
      mkChart({id:'power',title:'Power',val:v.power,yfmt:x=>fnum(x,0)+' W',lines:[{lab:'power',col:C.w,w:sw,pts:pts(sm,p=>p.power_w),fmt:p=>fnum(p.v,0)+' W'}]},ctx),
      tempChart('cputemp','CPU temp',v.cpu,'cpu_temp_c','cpu_temp_max_c'),tempChart('gputemp','GPU temp',v.gpu,'gpu_temp_c','gpu_temp_max_c'),
      hasNvme?tempChart('nvmetemp','NVMe temp',v.nvme,null,'nvme_temp_max_c'):'')
  };
  cs.html=html;cs.at=now;cs.win=curWin;cs.w=W;cs.force=false;
  return html;
}
// services: per service a latency chart (p50 line, p95 band) and requests per bucket; markers are
// that service's own down / up events, not the upstream's
const SLEG=`<div class="leg"><span><i class="lm m-down"></i>service down</span><span><i class="lm m-up"></i>service up</span></div>`;
function svcCharts(hi,ctx,band,bandFmt,pts,C){
  const sv=Array.isArray(hi.services)?hi.services:[], out=[];
  sv.forEach((s,i)=>{
    if(!s||!s.metrics)return;
    const ser=Array.isArray(s.series)?s.series:[], rw=ctx.rw, L=s.latency||{}, R=s.requests||{};
    const mk=(Array.isArray(s.events)?s.events:[]).filter(e=>(e.kind==='down'||e.kind==='up')&&finite(e.t)).slice(-MAXEV).map(e=>({kind:e.kind,t:e.t}));
    const sc=Object.assign({},ctx,{mk});
    out.push(mkChart({id:'svc'+i+'_lat',title:s.name+' latency',val:finite(L.p50)?fnum(L.p50,2)+' s':'—',nohit:true,
      lines:[{lab:'p50',col:C.a,w:rw,pts:band(ser,'p50','p95'),band:true,fmt:bandFmt(2,'s')}]},sc));
    out.push(mkChart({id:'svc'+i+'_req',title:s.name+' requests per bucket',val:fint(R.count),int:true,nofail:true,nohit:true,
      bars:{w:rw,col:C.c,pts:pts(ser,p=>p.n).filter(p=>p.v>0)},
      rows:[{lab:'requests',col:C.c,w:rw,pts:pts(ser,p=>p.n),fmt:p=>fnum(p.v,0)},
            {lab:'errors',col:C.b,w:rw,pts:pts(ser,p=>p.errors).filter(p=>p.v>0),fmt:p=>fnum(p.v,0)}],yfmt:x=>fnum(x,0)},sc));
  });
  return out.length?SLEG+'<div class="chgrid">'+out.join('')+'</div>':'';
}
// card colour: red when down or the GPU device was lost in the window, amber on any non-ok request;
// an idle service is not a warning
// card colour: red when down or the GPU device was lost in the window (gufo_device_lost_total
// grew, or a request ended with status device_lost), amber when a request ended with status
// `error` or the live state is stale; cancelled / invalid are shown neutrally, idle is not a warning
function svcLost(s){const by=(s.requests&&s.requests.by_status)||{};return (s.device_lost||0)+(by.device_lost||0);}
function svcCls(s){return (s.up===false||svcLost(s)>0)?'crit':((s.stale||((s.requests&&s.requests.errors)||0)>0)?'warn':'');}
function svcMark(cls,txt){return cls?`<span class="sum-${cls}">⚠ ${txt}</span>`:txt;}
// coarse age for the one-line phone summary: 45s, 12m, 18h, 3d
function fago(x){x=Math.max(0,Math.round(x));return x<60?x+'s':(x<3600?(x/60|0)+'m':(x<86400?(x/3600|0)+'h':(x/86400|0)+'d'));}
function svcAgo(s){return s.last_request_age_s==null?'—':fdur(s.last_request_age_s)+' ago';}
// one card per service: headline median latency, p95 beneath; a service that has never exposed
// request counters (only /health) shows its up / down state as the headline. While down the
// window figures stay on the card (red, ⚠ down)
function svcCard(s){
  const cls=svcCls(s), R=s.requests||{}, L=s.latency||{}, by=R.by_status||{};
  const state=s.up===true?'up':(s.up===false?'down':(s.stale?'stale':'—'));
  const l1=svcMark(s.up===false?'crit':(s.stale?'warn':''),esc(state))+(s.model?' · '+esc(s.model):'')+(s.detail?' · '+esc(s.detail):'')+((s.in_flight||0)>0?' · '+esc(fint(s.in_flight))+' in flight':'');
  if(!s.metrics)return card(esc(s.name),state,'',l1+'<br>no request metrics',s.up===false?'crit':(s.stale?'warn':''));
  const l2='p95 '+esc(num(L.p95,2))+' s · req 1h '+esc(fint(s.requests_1h))+' · 24h '+esc(fint(s.requests_24h));
  // documents and tokens in the window, then each non-ok status: error amber, device_lost red
  const st=Object.keys(by).filter(k=>k!=='ok'&&by[k]>0).sort().map(k=>{const t=esc(k)+' '+esc(fint(by[k]));
    return k==='error'?svcMark('warn',t):(k==='device_lost'?svcMark('crit',t):t);});
  const l3=(s.documents==null?[]:[esc(fint(s.documents))+' docs']).concat(s.tokens==null?[]:[esc(fint(s.tokens))+' tok']).concat(st).join(' · ');
  const l4=((s.device_lost||0)>0?svcMark('crit','device lost ×'+esc(fint(s.device_lost)))+' · ':'')+'last request '+esc(svcAgo(s));
  return card(esc(s.name),num(L.p50,2),' s',[l1,l2,l3,l4].filter(Boolean).join('<br>'),cls);
}
// phone summary: name (with ⚠ when the card is amber / red), requests in 24 h, p50, last request
function svcSum(list){
  const head=s=>{
    if(s.up===false)return svcMark('crit',esc(s.name)+' down');
    if(svcLost(s)>0)return svcMark('crit',esc(s.name)+' device lost');
    if(s.stale)return svcMark('warn',esc(s.name)+' stale');
    if(svcCls(s)==='warn')return svcMark('warn',esc(s.name)+' '+esc(fint(s.requests.errors))+' errors');
    return esc(s.name);};
  if(list.length===1){const s=list[0], p50=num((s.latency||{}).p50,1);
    const ago=s.last_request_age_s==null?'—':fago(s.last_request_age_s)+' ago';
    return [head(s)].concat(s.metrics?[esc(fint(s.requests_24h))+'/24h',esc(p50)+(p50==='—'?'':'s'),esc(ago)]:[]).join(' · ');}
  return list.map(head).join(' · ')+' · '+esc(fint(list.reduce((a,s)=>a+(s.requests_24h||0),0)))+' req/24h';
}
// chart pointer handling: one crosshair across every chart, click a marker to filter the turn list
function chartPos(e,svg){
  const box=svg.closest('.chart'), sp=box&&CHW[box.dataset.id]; if(!sp)return null;
  const r=svg.getBoundingClientRect(), vx=(e.clientX-r.left)/(r.width||sp.W)*sp.W;
  return {sp,vx,t:sp.tmin+Math.max(0,Math.min(1,(vx-PADX)/(sp.W-2*PADX)))*(sp.tmax-sp.tmin)};
}
// x of time t inside one chart's viewBox: from time only, never from page x, so the
// same moment lands on every chart whichever column it is in
function xhairX(sp,t){return PADX+(t-sp.tmin)/(sp.tmax-sp.tmin)*(sp.W-2*PADX);}
function xhairs(on,t){
  [...$('cards').querySelectorAll('.chart')].forEach(el=>{
    const sp=CHW[el.dataset.id], ln=el.querySelector('.xh'), rd=el.querySelector('.rd'); if(!sp||!ln)return;
    if(on){const x=xhairX(sp,t);
      ln.setAttribute('x1',x.toFixed(1));ln.setAttribute('x2',x.toFixed(1));ln.classList.add('on');rd.innerHTML=sp.rd(t);}
    else{ln.classList.remove('on');rd.innerHTML='';}});
}
$('cards').addEventListener('pointermove',e=>{const svg=e.target.closest&&e.target.closest('svg.cp,svg.dp');
  if(!svg){if(cs.hover){cs.hover=0;xhairs(false);dhairs(false);}return;}
  if(svg.classList.contains('dp')){const i=depthPos(e,svg);if(i==null)return;cs.hover=Date.now();xhairs(false);dhairs(true,i);return;}
  const p=chartPos(e,svg);if(!p)return;cs.hover=Date.now();dhairs(false);xhairs(true,p.t);});
$('cards').addEventListener('pointerleave',()=>{cs.hover=0;xhairs(false);dhairs(false);});
$('cards').addEventListener('click',e=>{const svg=e.target.closest&&e.target.closest('svg.cp');
  if(!svg)return;const p=chartPos(e,svg);if(!p)return;const h=p.sp.hit(p.vx);if(h)setRange(h.from,h.to);});
if(typeof window!=='undefined'&&window.addEventListener){let rt=null;
  window.addEventListener('resize',()=>{clearTimeout(rt);rt=setTimeout(()=>{cs.force=true;if(cs.last)renderCards(...cs.last);},200);});}

async function refresh(){
  let st=null; try{ const r=await fetch('/api/state',{cache:'no-store'}); if(r.ok) st=await r.json(); }
  catch(e){ $('health').innerHTML='<span class="dot b"></span><span class="err">fetch failed</span>'; return; }
  if(!st||typeof st!=='object'||!st.health||typeof st.health!=='object'){
    $('health').innerHTML='<span class="dot b"></span><span class="err">state error</span>'; return; }
  const h=st.health,e=st.energy,sy=st.system;
  $('cfg').textContent=h.model_up?((h.config_id||'unknown')+(h.upstream_build?('  ·  '+h.upstream_build):'')):'no model loaded';
  $('clock').textContent=hhmmss(st.now)+(st.poll_age!=null?('  · poll '+st.poll_age+'s ago'):'');
  // one light per side service: green up, red down, grey not polled yet or stale
  const svl=(Array.isArray(st.services)?st.services:[]).map(s=>
     `<span class="nw"><span class="dot ${s.up===true?'g':(s.up===false?'b':'u')}" style="margin-left:12px"></span>${esc(s.name)}</span> `).join('');
  $('health').innerHTML=`<span class="dot ${h.proxy_up?'g':'b'}"></span>proxy `+
     `<span class="dot ${h.model_up?'g':'b'}" style="margin-left:12px"></span>model `+svl+
     `<span style="margin-left:12px" class="mono">${h.slots_ok?(h.slots_busy+'/'+h.slots_total+' busy'):'slots n/a'}</span>`;

  // live slots + recent stream (always live)
  const slotsOk=h.slots_ok, arr=(st.slots&&st.slots.length)?st.slots:[{id:0}];
  const stT=st.health_v2&&st.health_v2.stall_threshold_s;
  $('slots').className='slots'+(arr.length>1?' multi':'');
  $('slots').innerHTML=arr.map(sl=>{const busy=slotsOk&&sl.busy;
    const pct=sl.n_ctx&&sl.n_prompt?Math.min(100,100*sl.n_prompt/sl.n_ctx):0;
    const stt=!slotsOk?'? unknown':(busy?'●\u00a0processing':'○\u00a0idle');
    let sev='';
    if(busy&&stT&&sl.stall_s!=null){ sev=sl.stall_s>=stT?' crit':(sl.stall_s>=stT/2?' warn':''); }
    let ph='';
    if(busy){
      const gen=sl.phase==='generating', tok=gen?sl.n_decoded:sl.n_processed;
      const nw=x=>`<span class="nw">${x}</span>`;
      ph=`<div class="ph">${nw(gen?'generating':'prefill')} · ${nw(esc(fdur(sl.busy_for_s)))} · ${nw((tok==null?'—':Number(tok).toLocaleString())+' '+(gen?'generated':'processed'))}${sev?(' · '+nw('no progress '+esc(fdur(sl.stall_s)))):''}</div>`;
    }
    const meta=!slotsOk?'slots query stalled':(busy?((sl.n_prompt||0).toLocaleString()+' prompt · '+(sl.n_cache||0).toLocaleString()+' cached · task '+esc(sl.id_task)):('ctx '+((sl.n_ctx||0)/1000|0)+'k'));
    return `<div class="slot ${busy?'busy':'idle'}${sev}"><div class="id">SLOT ${esc(sl.id)}</div><div class="st">${stt}</div>${ph}<div class="meta">${meta}</div><div class="bar" style="width:${busy?Math.max(8,pct):0}%"></div></div>`;}).join('');

  // cards use the same measures in every window: live = state.cards (window 900),
  // sampled values (memory, GPU memory, power, temperatures) come from the history summary
  let hi=null, hiBad=false;
  try{ const r=await fetch('/api/history?window='+curWin,{cache:'no-store'}); if(r.ok) hi=await r.json(); }catch(e){}
  if(!hi||typeof hi!=='object'||!hi.summary||typeof hi.summary!=='object'){ hi=null; hiBad=true; }
  if(hiBad) return;   // bad history reply: keep the last good render
  if(hovering()) return;   // keep the crosshair readout still while a chart is being read
  const cards=curWin===900?st.cards:(hi&&hi.cards);
  if(cards){ cs.last=[cards, st, hi]; renderCards(cards, st, hi); }
}

// ---- cards: four labelled groups; one measure per card in every window ----
const gopen={};  // group -> open on narrow screens (page session; health is always open)
try{ Object.assign(gopen,JSON.parse(sessionStorage.getItem('gopen')||'{}')); }catch(e){}
function gsave(){ try{ sessionStorage.setItem('gopen',JSON.stringify(gopen)); }catch(e){} }
function grp(id,name,cards,sum,charts){
  const tog=true, open=!!gopen[id];
  return `<section class="grp${tog?' tog':''}${open?' open':''}" data-g="${id}"><button class="ghead" type="button"${tog?` aria-expanded="${open}"`:''}><span class="gname">${name}</span><span class="gsum">${sum||''}</span><span class="gcar">${open?'▾':'▸'}</span><span class="ghint">${open?'hide charts':'show charts'}</span></button><div class="grid">${cards.join('')}</div><div class="chs">${charts||''}</div></section>`;
}
$('cards').addEventListener('click',e=>{const h=e.target.closest('.ghead');if(!h)return;
  const g=h.parentNode.dataset.g;
  gopen[g]=!gopen[g];gsave();h.parentNode.classList.toggle('open',!!gopen[g]);
  h.setAttribute('aria-expanded',!!gopen[g]);h.querySelector('.gcar').textContent=gopen[g]?'▾':'▸';
  const hint=h.querySelector('.ghint');if(hint)hint.textContent=gopen[g]?'hide charts':'show charts';});
function num(x,d,unit){return (typeof x==='number'&&isFinite(x))?x.toFixed(d):'—';}
function bign(v,u){return esc(v)+(v==='—'?'':`<span class="unit">${esc(u||'')}</span>`);}
// card(): lbl, value and sub are built from esc()'d values only
function card(lbl,v,unit,sub,cls){return `<div class="card"><div class="lbl">${lbl}</div><div class="big ${cls||''}">${bign(v,unit)}</div><div class="sub">${sub||''}</div></div>`;}

function renderCards(c, st, hi){
  c=c||{};
  const hv=st.health_v2||{}, sy=st.system||{}, en=st.energy||{}, t=st.temps||{}, hs=(hi&&hi.summary)||{};
  const D=c.decode||{}, P=c.prefill||{}, T=c.ttft||{}, R=c.requests||{}, DR=c.draft||{}, CH=c.cache_hit||{},
        CS=c.cache_source||{}, RS=c.restore||{}, F=c.failures||{}, E=c.energy||{}, CC=c.concurrency;
  const thr=hv.stall_threshold_s;

  // Health
  const up=hv.upstream||'down';
  const upCard=card('Upstream',up,'',esc(hv.config_id||'—')+' · up '+esc(fdur(hv.uptime_s))+' · restart '+esc(fstamp(hv.last_restart_ts)),up==='up'?'':'crit');
  const age=hv.last_completion_age_s, busy=(hv.busy_slots||0)>0;
  let lcCls='';
  if(busy&&age!=null&&thr){ lcCls=age>=thr?'crit':(age>thr/2?'warn':''); }
  const lcCard=card('Last completion',age==null?'—':fdur(age)+' ago','',busy?('busy for '+esc(fdur(hv.busy_for_s))):'no slot busy',lcCls);
  const fCls=F.count==null?'':((F.pct!=null&&F.pct>5)?'crit':(F.count>0?'warn':''));
  const fCard=card('Failures',F.count==null?'—':String(F.count),'',F.count==null?'':esc(num(F.pct,1)+'% of turns'+(F.top_reason?(' · '+F.top_reason):'')),fCls);
  const minFree=hs.min_mem_free_mb;
  // colour from the CURRENT values on every window; the window extreme only counts on windows <= 1 h
  // (a reload or benchmark days ago must not leave Health red on the 24 h / 72 h / 7 d views)
  const short=((hi&&hi.window_sec)||900)<=3600, curFree=sy.mem_free_mb;
  const mFree=[curFree,short?minFree:null].filter(x=>typeof x==='number');
  const mLow=mFree.length?Math.min(...mFree):null;
  const swapMax=Math.max(sy.swap_used_mb||0,short?(hs.max_swap_used_mb||0):0);
  let mCls='';
  if(mLow!=null&&mLow<2048) mCls='crit'; else if(mLow!=null&&mLow<4096) mCls='warn';
  if(swapMax>1024) mCls='crit';
  const memCard=card('Memory',minFree==null?'—':num(gb(minFree),1),' GB min free',
    'now: '+esc(num(gb(sy.mem_free_mb),1))+' free · '+esc(num(gb(sy.mem_avail_mb),1))+' avail · '+esc(num(gb(sy.page_cache_mb),1))+' cache · swap '+esc(num(gb(sy.swap_used_mb),1))+' GB',mCls);

  // Performance
  const decCard=card('Decode',num(D.p50,1),' t/s','p95 '+esc(num(D.p95,1))+' · '+esc(fint(D.n))+' turns');
  const preCard=card('Prefill',num(P.p50,0),' t/s','p95 '+esc(num(P.p95,0))+' · '+esc(fint(P.n))+' turns');
  const ttCard=card('TTFT',num(T.p50,2),' s','p95 '+esc(num(T.p95,2))+' s · queue wait '+esc(num(T.queue_wait_ms_p50,0))+' ms');
  const rqCard=card('Requests',num(R.per_hour,1),' /h',esc(fint(R.count))+' in window');
  const drCard=card('Draft accept ('+esc(DR.drafter||'Draft')+')',num(DR.pct,0),'%',esc(fint(DR.accepted))+' / '+esc(fint(DR.proposed)));
  const ccCard=CC?card('Concurrency',num(CC.mean,1),' slots','peak '+esc(num(CC.peak,1))+' · ≈ agg '+esc(num(CC.agg_decode_tps,1))+' t/s'):'';

  // Cache
  const chCard=card('Cache hit',num(CH.pct,0),'%',esc(fint(CH.cached_tokens))+' / '+esc(fint(CH.prompt_tokens))+' prompt tokens');
  let csSub='';
  if(CS.kind==='gufo') csSub='memory '+esc(fint(CS.memory))+' · disk '+esc(fint(CS.disk))+' · miss '+esc(fint(CS.miss))+(CS.top_miss_reason?(' ('+esc(CS.top_miss_reason)+')'):'');
  else if(CS.kind) csSub='warm '+esc(fint(CS.warm))+' · cold '+esc(fint(CS.cold))+(CS.top_miss_reason?(' ('+esc(CS.top_miss_reason)+')'):'');
  const csCard=card('Cache source',num(CS.miss_pct,0),CS.kind==='llamacpp'?'% cold':'% missed',csSub);
  const rsCard=RS.source==='proxy'
    ?card('Restore',num(RS.p50,0),' ms','p95 '+esc(num(RS.p95,0))+' · '+esc(fint(RS.n))+' restores · '+esc(fint(RS.misses))+' misses · save ~'+
        esc(RS.save_ms_p50==null?'—':num(RS.save_ms_p50,0)+' ms')+(RS.snapshot_bytes_p50==null?'':' · snapshot ~'+esc(fbytes(RS.snapshot_bytes_p50)))+
        '<br>RAM cache: '+esc(fint(RS.cacheram_restores))+' turns, '+esc(fint(RS.cacheram_tokens))+' tokens')
    :card('Restore',num(RS.p50,0),' ms','p95 '+esc(num(RS.p95,0))+' · snapshot '+esc(num(RS.snapshot_ms_p50,0))+' ms, '+esc(RS.snapshot_bytes_p50==null?'—':fbytes(RS.snapshot_bytes_p50)));

  // System
  const total=gb(sy.mem_total_mb);
  const gttCard=card('GPU memory',hs.max_gtt_used_mb==null?'—':num(gb(hs.max_gtt_used_mb),1),' GB peak','now '+esc(num(gb(sy.gtt_used_mb),1))+' · of '+esc(num(total,0))+' GB');
  const eStale=!!en.stale&&!(typeof en.age_s==='number'&&en.age_s<=30);
  const ek=hs.energy_kwh, eTxt=(typeof ek!=='number'||!isFinite(ek))?'—':(ek<1?(ek*1000).toFixed(0)+' Wh':ek.toFixed(2)+' kWh');
  const powCard=card('Power',num(hs.avg_power_w,0),' W','now '+(eStale?'—':esc(num(en.power_w,0))+' W')+' · '+esc(eTxt)+' in window');
  const whCard=card('Energy / request',num(E.wh_per_request,2),' Wh',esc(num(E.wh_per_1k_tokens,2))+' Wh per 1k generated tokens');
  const tCls1=v=>v==null?'':(v>=t.crit_c?'crit':(v>=t.warn_c?'warn':''));
  const tCls=(now,mx)=>{const a=tCls1(now),b=short?tCls1(mx):'';return (a==='crit'||b==='crit')?'crit':(a||b);};
  const tcard=(lbl,mx,av,now)=>card(lbl,num(mx,1),'°C','mean '+esc(num(av,1))+' · now '+esc(num(now,1))+'°C',tCls(now,mx));
  const cpuCard=tcard('CPU temp',hs.max_cpu_temp_c,hs.avg_cpu_temp_c,t.cpu_c);
  const gpuCard=tcard('GPU temp',hs.max_gpu_temp_c,hs.avg_gpu_temp_c,t.gpu_c);
  const nvmeCard=(t.nvme_c!=null||hs.max_nvme_temp_c!=null)?card('NVMe temp',num(hs.max_nvme_temp_c,1),'°C','now '+esc(num(t.nvme_c,1))+'°C',tCls(t.nvme_c,hs.max_nvme_temp_c)):'';

  const sum=(...xs)=>xs.join(' · ');
  // phone summary item: warning sign and the card's colour on the item that is amber or red
  const mark=(cls,txt)=>cls?`<span class="sum-${cls}">⚠ ${txt}</span>`:txt;
  // chart titles carry the card's window value (same measure as the card)
  const wv=(x,d,u)=>(typeof x==='number'&&isFinite(x))?x.toFixed(d)+u:'—';
  const ch=chartBlocks(hi,{fail:F.count==null?'—':String(F.count),mem:wv(gb(minFree),1,' GB'),
    decode:wv(D.p50,1,' t/s'),prefill:wv(P.p50,0,' t/s'),ttft:wv(T.p50,2,' s'),req:wv(R.per_hour,1,' /h'),
    draft:wv(DR.pct,0,'%'),hit:wv(CH.pct,0,'%'),miss:wv(CS.miss_pct,0,'%'),restore:wv(RS.p50,0,' ms'),
    gtt:wv(gb(hs.max_gtt_used_mb),1,' GB'),power:wv(hs.avg_power_w,0,' W'),cpu:wv(hs.max_cpu_temp_c,1,'°C'),
    gpu:wv(hs.max_gpu_temp_c,1,'°C'),nvme:wv(hs.max_nvme_temp_c,1,'°C')},st);
  // side services (DASH_SERVICES), from the history reply for the selected window (Live: 900 s);
  // no group at all when none are configured
  const svcSrc=hi&&hi.services, svc=Array.isArray(svcSrc)?svcSrc.filter(s=>s&&typeof s==='object'):[];
  $('cards').innerHTML=
    grp('perf','Performance',[decCard,preCard,ttCard,rqCard,drCard,ccCard].filter(Boolean),
        sum(esc(num(D.p50,1))+' t/s','TTFT '+esc(num(T.p50,1))+' s',esc(num(R.per_hour,1))+'/h'),ch.perf)+
    grp('cache','Cache',[chCard,csCard,rsCard],
        sum('hit '+esc(num(CH.pct,0))+'%',(CS.kind==='llamacpp'?'cold ':'miss ')+esc(num(CS.miss_pct,0))+'%',esc(num(RS.p50,0))+' ms'),ch.cache)+
    grp('health','Health',[upCard,lcCard,fCard,memCard],
        sum(mark(up!=='up'?'crit':lcCls,(up!=='up'||!lcCls)?esc(up):'stalled'),mark(fCls,(F.count==null?'—':String(F.count))+' failed'),mark(mCls,esc(num(gb(minFree),1))+' GB free')),ch.health)+
    (svc.length?grp('services','Services',svc.map(svcCard),svcSum(svc),ch.services):'')+
    grp('system','System',[gttCard,powCard,whCard,cpuCard,gpuCard,nvmeCard].filter(Boolean),
        sum('GPU mem '+esc(num(gb(hs.max_gtt_used_mb),1))+' GB',esc(num(hs.avg_power_w,0))+' W','CPU '+esc(num(hs.max_cpu_temp_c,0))+'°C'),ch.system);
}
function fbytes(b){if(typeof b!=='number')return '—';const u=['B','KB','MB','GB'];let i=0;while(b>=1024&&i<3){b/=1024;i++;}return b.toFixed(i?1:0)+' '+u[i];}

refresh(); setInterval(refresh,3000); tlRender(); tlSchedule(true);
</script></body></html>"""


def main():
    try:
        os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    except Exception:
        pass
    _load_from_db()
    backfill()
    backfill_requests()
    _flush_requests()
    threading.Thread(target=collector, daemon=True).start()
    start_service_collectors()
    srv = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
    print(f"slotpin-dash on http://{LISTEN_HOST}:{LISTEN_PORT} (db={DB_PATH})")
    srv.serve_forever()


if __name__ == "__main__":
    main()
