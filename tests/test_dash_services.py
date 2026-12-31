"""Side services (DASH_SERVICES): parsing, deltas, quantiles, persistence, API and page."""

from __future__ import annotations

import collections
import importlib
import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer

import pytest
from test_dash_review import _card, _hist, _run, _state, needs_node

import slotpin.dash as dash

NOW = 1_800_000_000.0

GUFO_TEXT = """# HELP gufo_device_lost_total Device lost events.
# TYPE gufo_device_lost_total counter
gufo_device_lost_total 0
gufo_rerank_requests_total{status="ok"} 3
gufo_rerank_requests_total{status="error"} 0
gufo_rerank_requests_total{status="cancelled"} 0
gufo_rerank_requests_total{status="invalid"} 0
gufo_rerank_requests_total{status="device_lost"} 0
gufo_rerank_documents_total 44
gufo_rerank_input_tokens_total 38778
gufo_rerank_request_seconds_bucket{le="0.005"} 0
gufo_rerank_request_seconds_bucket{le="0.01"} 0
gufo_rerank_request_seconds_bucket{le="0.025"} 0
gufo_rerank_request_seconds_bucket{le="0.05"} 0
gufo_rerank_request_seconds_bucket{le="0.1"} 0
gufo_rerank_request_seconds_bucket{le="0.25"} 1
gufo_rerank_request_seconds_bucket{le="0.5"} 2
gufo_rerank_request_seconds_bucket{le="1"} 3
gufo_rerank_request_seconds_bucket{le="2.5"} 3
gufo_rerank_request_seconds_bucket{le="5"} 3
gufo_rerank_request_seconds_bucket{le="10"} 3
gufo_rerank_request_seconds_bucket{le="30"} 3
gufo_rerank_request_seconds_bucket{le="+Inf"} 3
gufo_rerank_request_seconds_sum 1.23
gufo_rerank_request_seconds_count 3
gufo_rerank_requests_in_flight 0
"""

LES = ("0.25", "0.5", "1.0", "+Inf")


def _m(ok=0, error=0, buckets=(0, 0, 0, 0), docs=0, toks=0, dl=0, ssum=0.0):
    """A parsed-metrics dict like _parse_service_metrics returns."""
    return {
        "requests": {"ok": float(ok), "error": float(error)},
        "buckets": {le: float(c) for le, c in zip(LES, buckets, strict=True)},
        "documents": float(docs),
        "tokens": float(toks),
        "seconds_sum": ssum,
        "seconds_count": float(buckets[-1]),
        "in_flight": 0.0,
        "device_lost": float(dl),
        "kind": "rerank",
    }


def _row(ts, m):
    return {"ts": ts, **{k: m.get(k) for k in dash._SVC_FLAT_SRC}}


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(dash, "DB_PATH", str(tmp_path / "rollup.db"))
    monkeypatch.setattr(dash, "METRICS_FILE", str(tmp_path / "metrics.jsonl"))
    monkeypatch.setattr(dash, "SLOTPIN_CFG", str(tmp_path / "none.toml"))
    monkeypatch.setattr(dash, "_offset", 0)
    monkeypatch.setattr(dash, "_stall", dash.StallTracker())
    monkeypatch.setattr(dash, "_stall_info", None)
    monkeypatch.setattr(dash, "_last_completion_ts", None)
    monkeypatch.setattr(dash, "_restart", dash.RestartDetector())
    monkeypatch.setattr(dash, "_live", dict(dash._live))
    monkeypatch.setattr(dash, "_svc_live", {})
    monkeypatch.setattr(dash, "_svc_track", {})
    monkeypatch.setattr(dash, "SERVICES", [("reranker", "http://127.0.0.1:9")])
    dash._buckets.clear()
    dash._events.clear()
    dash._req_pending.clear()
    monkeypatch.setattr(time, "time", lambda: NOW)
    yield tmp_path
    dash._events.clear()
    dash._buckets.clear()


# ---------------- parsing ----------------
def test_parse_gufo_rerank_metrics():
    m = dash._parse_service_metrics(GUFO_TEXT)
    assert m["kind"] == "rerank"
    assert m["requests"] == {"ok": 3, "error": 0, "cancelled": 0, "invalid": 0, "device_lost": 0}
    assert m["documents"] == 44 and m["tokens"] == 38778
    assert m["seconds_sum"] == 1.23 and m["seconds_count"] == 3
    assert m["in_flight"] == 0 and m["device_lost"] == 0
    assert m["buckets"]["0.25"] == 1 and m["buckets"]["1.0"] == 3 and m["buckets"]["+Inf"] == 3
    assert len(m["buckets"]) == 13


def test_parse_is_generic_over_the_kind_and_sums_kinds():
    txt = GUFO_TEXT.replace("gufo_rerank_", "gufo_embed_")
    m = dash._parse_service_metrics(txt)
    assert m["kind"] == "embed" and m["requests"]["ok"] == 3 and m["documents"] == 44
    both = dash._parse_service_metrics(GUFO_TEXT + txt.replace("gufo_device_lost_total 0", ""))
    assert both["kind"] == "rerank+embed"
    assert both["requests"]["ok"] == 6 and both["buckets"]["+Inf"] == 6


def test_parse_requests_without_status_label_count_as_ok():
    m = dash._parse_service_metrics("gufo_x_requests_total 5\n")
    assert m["requests"] == {"ok": 5}


@pytest.mark.parametrize(
    "txt",
    [
        "",
        None,
        "not found",
        "<html><body>404</body></html>",
        "llamacpp:prompt_tokens_total 123\n# HELP foo\nfoo_bar 1\n",
        'gufo_rerank_requests_total{status="ok"} NaN\ngufo_rerank_documents_total abc\n',
        "\x00\xff garbage {{{ }}}",
        "gufo_device_lost_total 0\n",  # device counter alone is not request metrics
    ],
)
def test_parse_health_only_or_garbage_is_empty(txt):
    assert dash._parse_service_metrics(txt) == {}


# ---------------- deltas ----------------
def test_delta_plain_increase():
    a = _row(0, _m(ok=3, buckets=(1, 2, 3, 3), docs=44, toks=100))
    b = _row(60, _m(ok=5, error=1, buckets=(2, 4, 5, 6), docs=70, toks=150))
    d = dash._svc_delta(a, b)
    assert d["req:ok"] == 2 and d["req:error"] == 1
    assert d["le:+Inf"] == 3 and d["documents"] == 26 and d["tokens"] == 50


def test_delta_counter_reset_counts_from_zero_and_never_negative():
    a = _row(0, _m(ok=100, buckets=(50, 80, 100, 100), docs=900, toks=9000))
    b = _row(60, _m(ok=2, buckets=(1, 2, 2, 2), docs=20, toks=9500))  # restarted
    d = dash._svc_delta(a, b)
    assert d["req:ok"] == 2 and d["le:+Inf"] == 2 and d["documents"] == 20
    assert d["tokens"] == 9500  # the restart applies to every counter of that step
    assert all(v >= 0 for v in d.values())
    # restart to zero: nothing counted, nothing negative
    z = dash._svc_delta(a, _row(60, _m()))
    assert all(v == 0 for v in z.values())


def test_delta_seconds_sum_wobble_is_not_a_reset():
    a = _row(0, _m(ok=10, buckets=(5, 8, 10, 10), ssum=3.4567))
    b = _row(60, _m(ok=10, buckets=(5, 8, 10, 10), ssum=3.456))
    d = dash._svc_delta(a, b)
    assert d["req:ok"] == 0 and d["seconds_sum"] == 0


def test_steps_skip_down_rows_and_sum_across_a_restart():
    rows = [
        _row(0, _m(ok=10, buckets=(10, 10, 10, 10))),
        _row(60, _m(ok=12, buckets=(12, 12, 12, 12))),
        {"ts": 120, "requests": None},  # down: no counters
        _row(180, _m(ok=3, buckets=(3, 3, 3, 3))),  # back, restarted
        _row(240, _m(ok=4, buckets=(4, 4, 4, 4))),
    ]
    steps = dash._svc_steps(rows)
    assert [t for t, _ in steps] == [60, 180, 240]
    assert dash._svc_sum(steps)["req:ok"] == 2 + 3 + 1


# ---------------- histogram quantile ----------------
def test_quantile_interpolates_inside_the_bucket():
    bk = {"0.25": 1, "0.5": 2, "1.0": 3, "+Inf": 3}
    assert dash._hist_quantile(0.5, bk) == pytest.approx(0.375)
    assert dash._hist_quantile(0.95, bk) == pytest.approx(0.925)
    # the first bucket interpolates from 0
    assert dash._hist_quantile(0.5, {"1.0": 4, "+Inf": 4}) == pytest.approx(0.5)


def test_quantile_empty_and_missing_inf_are_none():
    assert dash._hist_quantile(0.5, {}) is None
    assert dash._hist_quantile(0.5, None) is None
    assert dash._hist_quantile(0.5, {"0.5": 0, "1.0": 0, "+Inf": 0}) is None
    assert dash._hist_quantile(0.5, {"0.5": 2, "1.0": 3}) is None  # no +Inf bucket


def test_quantile_in_inf_bucket_returns_highest_finite_bound():
    assert dash._hist_quantile(0.5, {"0.5": 0, "30.0": 0, "+Inf": 4}) == 30.0
    assert dash._hist_quantile(0.95, {"0.5": 1, "30.0": 1, "+Inf": 4}) == 30.0
    assert dash._hist_quantile(0.5, {"+Inf": 4}) is None  # no finite bound at all


# ---------------- recording, persistence, window figures ----------------
def _poll(ok=0, error=0, buckets=None, up=True, dl=0, docs=0):
    if not up:
        return {"up": False, "model": None, "m": {}}
    b = buckets if buckets is not None else (ok + error,) * 4
    return {"up": True, "model": "demo-reranker", "m": _m(ok=ok, error=error, buckets=b, dl=dl, docs=docs)}


def test_last_request_tracked_and_survives_restart(env):
    dash._svc_record("reranker", _poll(ok=3), NOW - 7200)
    dash._svc_record("reranker", _poll(ok=3), NOW - 7140)
    assert dash._svc_track["reranker"]["last_req"] is None  # unchanged counters: no request seen
    dash._svc_record("reranker", _poll(ok=5), NOW - 3600)
    dash._svc_record("reranker", _poll(ok=5), NOW - 60)
    assert dash._svc_track["reranker"]["last_req"] == NOW - 3600
    # dashboard restart: memory gone, the db remembers
    dash._svc_track.clear()
    dash._svc_live.clear()
    tr = dash._svc_init("reranker")
    assert tr["last_req"] == NOW - 3600 and tr["up"] is True
    assert tr["prev"]["requests"]["ok"] == 5
    s = dash.service_stats(900, NOW)[0]
    assert s["last_request_ts"] == NOW - 3600 and s["last_request_age_s"] == 3600
    # a service restart with new requests counts as a request
    dash._svc_record("reranker", _poll(ok=1), NOW - 30)
    assert dash._svc_track["reranker"]["last_req"] == NOW - 30


def test_one_sample_row_per_service_per_minute(env):
    base = (NOW // 60) * 60
    for k in range(4):
        dash._svc_record("reranker", _poll(ok=k), base + 15 * k)
    con = dash._db()
    rows = con.execute("SELECT minute, requests FROM service_samples").fetchall()
    con.close()
    assert len(rows) == 1 and json.loads(rows[0][1])["ok"] == 3  # newest poll of the minute


def test_window_figures_resets_statuses_latency_and_events(env):
    t0 = NOW - 7200
    dash._svc_record("reranker", _poll(ok=10, buckets=(5, 8, 10, 10), docs=100), t0)  # baseline
    dash._svc_record("reranker", _poll(ok=12, buckets=(6, 10, 12, 12), docs=130), NOW - 600)
    dash._svc_record("reranker", _poll(up=False), NOW - 400)
    dash._svc_record("reranker", _poll(ok=1, error=1, buckets=(0, 1, 2, 2), docs=7), NOW - 300)
    dash._svc_record("reranker", _poll(ok=1, error=1, buckets=(0, 1, 2, 2), docs=7), NOW - 10)
    s = dash.service_stats(900, NOW)[0]
    assert s["requests"] == {"count": 4, "by_status": {"ok": 3, "error": 1}, "errors": 1, "not_ok": 1}
    assert s["documents"] == 30 + 7
    assert s["requests_1h"] == 4 and s["requests_24h"] == 4
    assert [e["kind"] for e in s["events"]] == ["down", "up"] and s["downs"] == 1
    assert s["up"] is True and s["model"] == "demo-reranker" and s["metrics"] is True
    # latency over the summed bucket deltas: (1,2,2,2) + (0,1,2,2) = (1,3,4,4)
    assert s["latency"]["p50"] == pytest.approx(0.25 + 0.25 * (2 - 1) / 2, abs=1e-3)
    assert s["device_lost"] == 0
    hist = dash.service_stats(86400, NOW, series=True)[0]
    assert hist["requests"]["count"] == 4
    assert sum(p["n"] for p in hist["series"]) == 4 and all(p["n"] > 0 for p in hist["series"])


def test_idle_service_has_null_latency_and_device_lost_delta(env):
    dash._svc_record("reranker", _poll(ok=3, dl=0), NOW - 600)
    dash._svc_record("reranker", _poll(ok=3, dl=1), NOW - 60)
    s = dash.service_stats(900, NOW)[0]
    assert s["requests"]["count"] == 0
    assert s["latency"] == {"p50": None, "p95": None}
    assert s["device_lost"] == 1


def test_health_only_service_is_up_without_metrics(env):
    dash._svc_record("reranker", {"up": True, "model": None, "m": {}}, NOW - 30)
    s = dash.service_stats(900, NOW)[0]
    assert s["up"] is True and s["metrics"] is False and s["requests"]["count"] == 0


def test_down_keeps_metrics_layout_and_events(env):
    """Item: one down poll (or a failed /metrics read) must not turn the card health-only."""
    dash._svc_record("reranker", _poll(ok=3), NOW - 600)
    dash._svc_record("reranker", _poll(ok=5), NOW - 300)
    dash._svc_record("reranker", _poll(up=False), NOW - 10)
    s = dash.service_stats(900, NOW, series=True)[0]
    assert s["up"] is False and s["metrics"] is True
    assert s["requests"]["count"] == 2 and [e["kind"] for e in s["events"]] == ["down"]
    # up but /metrics failed once: still the metrics card
    dash._svc_record("reranker", {"up": True, "model": "m", "m": {}}, NOW - 5)
    assert dash.service_stats(900, NOW)[0]["metrics"] is True
    # dashboard restart while the service is down: the rows still say it had counters
    dash._svc_live.clear()
    dash._svc_track.clear()
    dash._svc_init("reranker")
    s = dash.service_stats(900, NOW)[0]
    assert s["metrics"] is True and s["up"] is None  # not polled yet by this process


def test_stale_live_state_is_unknown(env):
    dash._svc_record("reranker", _poll(ok=3), NOW - 3 * dash.SERVICE_POLL_SEC - 1)
    lv = dash.service_live(NOW)[0]
    assert lv["up"] is None and lv["stale"] is True and lv["in_flight"] is None
    s = dash.service_stats(900, NOW)[0]
    assert s["up"] is None and s["stale"] is True
    assert "slotpin_service_up" not in dash.render_metrics()
    dash._svc_record("reranker", _poll(ok=3), NOW - 1)
    assert dash.service_live(NOW)[0]["up"] is True and dash.service_live(NOW)[0]["stale"] is False


def test_start_time_change_is_a_reset(env):
    a = _row(0, dict(_m(ok=10, buckets=(10, 10, 10, 10)), start_time=1000.0))
    b = _row(60, dict(_m(ok=12, buckets=(12, 12, 12, 12)), start_time=2000.0))  # restarted, grew past
    assert dash._svc_delta(a, b)["req:ok"] == 12
    c = _row(60, dict(_m(ok=12, buckets=(12, 12, 12, 12)), start_time=1000.0))
    assert dash._svc_delta(a, c)["req:ok"] == 2
    m = dash._parse_service_metrics(GUFO_TEXT + "process_start_time_seconds 1.7e9\n")
    assert m["start_time"] == 1.7e9
    assert dash._parse_service_metrics("process_start_time_seconds 1.7e9\n") == {}


def test_rows_are_pruned_with_retention(env, monkeypatch):
    old = NOW - (dash.RETENTION_DAYS + 1) * 86400
    dash._svc_record("reranker", _poll(ok=1), old)
    dash._svc_record("reranker", _poll(up=False), old + 60)
    dash._svc_record("reranker", _poll(ok=1), NOW - 60)
    dash._flush_db()
    con = dash._db()
    assert con.execute("SELECT COUNT(*) FROM service_samples").fetchone()[0] == 1
    assert con.execute("SELECT COUNT(*) FROM service_events WHERE ts < ?", (NOW - 86400,)).fetchone()[0] == 0
    con.close()


# ---------------- polling a real (local) HTTP service ----------------
def _serve(routes):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            body = routes.get(self.path)
            if body is None:
                self.send_error(404)
                return
            data = body.encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def test_poll_gufo_like_health_only_and_down():
    models = json.dumps({"object": "list", "data": [{"id": "demo-reranker"}]})
    srv, url = _serve({"/health": "ok", "/v1/models": models, "/metrics": GUFO_TEXT})
    srv2, url2 = _serve({"/health": "ok"})
    try:
        r = dash._svc_poll(url + "/", timeout=2)
        assert r["up"] is True and r["model"] == "demo-reranker" and r["m"]["requests"]["ok"] == 3
        r = dash._svc_poll(url2, timeout=2)
        assert r == {"up": True, "model": None, "m": {}}
    finally:
        for s in (srv, srv2):
            s.shutdown()
            s.server_close()
    r = dash._svc_poll(url2, timeout=1)  # closed port
    assert r == {"up": False, "model": None, "m": {}}


class _Routes(BaseHTTPRequestHandler):
    routes: dict = {}

    def log_message(self, *a):
        pass

    def do_GET(self):
        code, body = self.routes.get(self.path, (404, ""))
        data = body.encode()
        self.send_response(code)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def _serve_codes(routes):
    H = type("H", (_Routes,), {"routes": routes})
    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def test_health_decides_up_and_models_only_without_health():
    models = json.dumps({"data": [{"id": "demo-reranker"}]})
    cases = [
        ({"/health": (503, "loading"), "/v1/models": (200, models)}, False),
        ({"/health": (500, "x"), "/v1/models": (200, models)}, False),
        ({"/v1/models": (200, models)}, True),  # no /health route: /v1/models decides
        ({"/health": (405, ""), "/v1/models": (200, models)}, True),
        ({"/health": (404, "")}, False),  # neither route
    ]
    for routes, want in cases:
        srv, url = _serve_codes(routes)
        try:
            r = dash._svc_poll(url, timeout=2)
        finally:
            srv.shutdown()
            srv.server_close()
        assert r["up"] is want, routes
        if want:
            assert r["model"] == "demo-reranker"


def test_oversize_models_and_metrics_are_ignored(monkeypatch):
    monkeypatch.setattr(dash, "SERVICE_METRICS_MAX", len(GUFO_TEXT) - 1)
    big = json.dumps({"data": [{"id": "m", "pad": "x" * (dash.SERVICE_MODELS_MAX + 10)}]})
    srv, url = _serve_codes({"/health": (200, "ok"), "/v1/models": (200, big),
                             "/metrics": (200, GUFO_TEXT)})
    try:
        r = dash._svc_poll(url, timeout=2)
    finally:
        srv.shutdown()
        srv.server_close()
    assert r == {"up": True, "model": None, "m": {}}  # truncated text is not parsed


def test_poll_deadline_skips_remaining_endpoints(monkeypatch):
    calls = []
    clock = {"t": 0.0}

    def fake_open(url, timeout=None):
        calls.append(url)
        clock["t"] += 10.0  # every request takes "10 s"
        raise dash.urllib.error.HTTPError(url, 404, "nf", {}, None)

    monkeypatch.setattr(dash.urllib.request, "urlopen", fake_open)
    monkeypatch.setattr(dash.time, "monotonic", lambda: clock["t"])
    r = dash._svc_poll("http://127.0.0.1:9", timeout=3)
    assert r["up"] is False and calls == ["http://127.0.0.1:9/health"]


def test_histograms_with_different_bounds_are_not_merged():
    other = GUFO_TEXT.replace("gufo_rerank_", "gufo_embed_").replace('le="0.005"', 'le="0.002"')
    m = dash._parse_service_metrics(GUFO_TEXT + other)
    assert m["requests"]["ok"] == 6 and m["buckets"] == {}
    assert dash._svc_figures(collections.Counter({"req:ok": 6}))["p50"] is None


# ---------------- empty DASH_SERVICES: nothing changes ----------------
def test_default_is_empty(monkeypatch):
    monkeypatch.delenv("DASH_SERVICES", raising=False)
    try:
        fresh = importlib.reload(dash)
        assert fresh.DASH_SERVICES == "" and fresh.SERVICES == []
    finally:
        monkeypatch.undo()
        importlib.reload(dash)


def test_duplicate_service_names_keep_the_first(capsys):
    pairs = dash._parse_boxes("a=http://127.0.0.1:9000,b=http://127.0.0.1:9001,a=http://127.0.0.1:9002")
    assert dash._unique_services(pairs) == [("a", "http://127.0.0.1:9000"), ("b", "http://127.0.0.1:9001")]
    assert "duplicate name 'a' ignored" in capsys.readouterr().out


def test_parse_services_like_boxes():
    assert dash._parse_boxes("reranker=http://127.0.0.1:9000, bad, =x,embed=http://127.0.0.1:9001") == [
        ("reranker", "http://127.0.0.1:9000"),
        ("embed", "http://127.0.0.1:9001"),
    ]


def test_empty_services_no_polling_no_api_keys(env, monkeypatch):
    monkeypatch.setattr(dash, "SERVICES", [])

    def _no_thread(*a, **k):
        raise AssertionError("no service thread may start when DASH_SERVICES is empty")

    monkeypatch.setattr(dash.threading, "Thread", _no_thread)
    dash.start_service_collectors()
    assert dash.service_stats(900, NOW) == []
    assert "services" not in dash.build_state()
    assert "services" not in dash.build_history(3600)
    assert "slotpin_service_" not in dash.render_metrics()


def test_api_and_metrics_carry_services(env):
    dash._svc_record("reranker", _poll(ok=3), NOW - 600)
    dash._svc_record("reranker", _poll(ok=5), NOW - 10)
    st = dash.build_state()
    assert [s["name"] for s in st["services"]] == ["reranker"]
    assert "requests" not in st["services"][0]  # /api/state: the cheap live view only
    assert st["services"][0]["up"] is True and st["services"][0]["last_request_ts"] == NOW - 10
    hi = dash.build_history(3600)
    assert hi["services"][0]["requests"]["count"] == 2 and "series" in hi["services"][0]
    txt = dash.render_metrics()
    assert 'slotpin_service_up{service="reranker"} 1' in txt
    assert 'slotpin_service_last_request_age_seconds{service="reranker"} 10' in txt
    assert "# TYPE slotpin_service_up gauge" in txt


def test_service_collector_survives_a_failing_poll(env, monkeypatch):
    class Stop(Exception):
        pass

    def boom(url):
        raise OSError("unreachable")

    monkeypatch.setattr(dash, "_svc_poll", boom)
    monkeypatch.setattr(dash.time, "sleep", lambda *_: (_ for _ in ()).throw(Stop()))
    with pytest.raises(Stop):
        dash.service_collector("reranker", "http://127.0.0.1:9")
    assert dash._svc_live["reranker"]["up"] is False
    # an error anywhere else in the loop is logged and the loop goes on
    n = {"sleeps": 0}

    def sleep(*_):
        n["sleeps"] += 1
        if n["sleeps"] >= 2:
            raise Stop()

    monkeypatch.setattr(dash, "_svc_record", lambda *a: (_ for _ in ()).throw(RuntimeError("db")))
    monkeypatch.setattr(dash.time, "sleep", sleep)
    with pytest.raises(Stop):
        dash.service_collector("reranker", "http://127.0.0.1:9")
    assert n["sleeps"] == 2


# ---------------- page ----------------
def _svc(**over):
    s = {
        "name": "reranker",
        "up": True,
        "model": "demo-reranker",
        "kind": "rerank",
        "metrics": True,
        "in_flight": 0,
        "requests": {"count": 3, "by_status": {"ok": 3}, "errors": 0, "not_ok": 0},
        "requests_1h": 1,
        "requests_24h": 3,
        "documents": 44,
        "tokens": 38778,
        "latency": {"p50": 0.375, "p95": 0.925},
        "device_lost": 0,
        "last_request_ts": NOW - 64800,
        "last_request_age_s": 64800,
        "events": [],
        "downs": 0,
        "series": [{"t": NOW - 600, "n": 3, "errors": 0, "p50": 0.375, "p95": 0.925, "documents": 44}],
    }
    s.update(over)
    return s


def _order(html):
    return re.findall(r'data-g="(\w+)"', html)


@needs_node
def test_page_without_services_has_no_group(tmp_path):
    res = _run(tmp_path, 900, wins=(900,))
    assert _order(res["w900"]) == ["perf", "cache", "health", "system"]
    assert "Services" not in res["w900"]


@needs_node
def test_page_services_group_card_and_summary(tmp_path):
    st = _state(services=[_svc()])
    hi = _hist()
    hi["services"] = [_svc()]
    res = _run(tmp_path, 900, state=st, history=hi, wins=(900,))
    html = res["w900"]
    assert _order(html) == ["perf", "cache", "health", "services", "system"]
    c = _card(html, "reranker")
    assert c["cls"] == "" and c["big"].startswith("0.38")
    assert "up · demo-reranker" in c["sub"] and "p95 0.93 s" in c["sub"]
    assert "req 1h 1 · 24h 3" in c["sub"] and "<br>44 docs · 38,778 tok<br>" in c["sub"]
    assert "3 req" not in c["sub"]  # the window count is not repeated
    assert "last request 18h 0m ago" in c["sub"] and "⚠" not in c["sub"]  # idle is not a warning
    assert "reranker · 3/24h · 0.4s · 18h ago" in html


@needs_node
def test_page_services_amber_and_red(tmp_path):
    def run(**over):
        s = _svc(**over)
        hi = _hist()
        hi["services"] = [s]
        res = _run(tmp_path, 3600, state=_state(services=[s]), history=hi, wins=(3600,))
        return res["w3600"]

    html = run(requests={"count": 5, "by_status": {"ok": 2, "cancelled": 1, "invalid": 1, "error": 1},
                         "errors": 1, "not_ok": 3})
    c = _card(html, "reranker")
    assert c["cls"] == "warn"
    assert ('44 docs · 38,778 tok · cancelled 1 · <span class="sum-warn">⚠ error 1</span> · invalid 1'
            in c["sub"])
    assert '<span class="sum-warn">⚠ reranker 1 errors</span>' in html
    # cancelled / invalid alone are neutral
    html = run(requests={"count": 4, "by_status": {"ok": 2, "cancelled": 1, "invalid": 1},
                         "errors": 0, "not_ok": 2})
    c = _card(html, "reranker")
    assert c["cls"] == "" and "cancelled 1 · invalid 1" in c["sub"] and "⚠" not in html
    html = run(up=False)
    c = _card(html, "reranker")
    assert c["cls"] == "crit" and '<span class="sum-crit">⚠ down</span>' in c["sub"]
    assert "p95 0.93 s" in c["sub"] and "44 docs" in c["sub"]  # window figures stay while down
    assert "⚠ reranker down" in html
    html = run(up=None, stale=True)
    c = _card(html, "reranker")
    assert c["cls"] == "warn" and '<span class="sum-warn">⚠ stale</span>' in c["sub"]
    assert "⚠ reranker stale" in html
    html = run(device_lost=1)
    assert _card(html, "reranker")["cls"] == "crit" and "device lost" in html
    # health-only service: state headline, no latency
    html = run(metrics=False, up=True)
    c = _card(html, "reranker")
    assert c["big"].startswith("up<") and "no request metrics" in c["sub"]


@needs_node
def test_page_escapes_service_strings(tmp_path):
    s = _svc(name="<b>x</b>", model="<img src=x>", requests={"count": 1, "by_status": {"<i>": 1}, "errors": 1})
    hi = _hist()
    hi["services"] = [s]
    res = _run(tmp_path, 900, state=_state(services=[s]), history=hi, wins=(900,))
    assert "<b>x</b>" not in res["w900"] and "<img" not in res["w900"] and "<i>" not in res["w900"]
    assert "&lt;b&gt;x&lt;/b&gt;" in res["w900"]


def test_page_script_has_service_charts_and_no_network():
    html = dash.render_page()
    assert "function svcCharts(" in html and "requests per bucket" in html
    assert "hit(vx){if(o.nohit)return null;" in html  # service markers never filter the turn list
    assert html.count("nohit:true") == 2


@needs_node
def test_phone_summary_without_latency_has_no_unit(tmp_path):
    s = _svc(latency={"p50": None, "p95": None})
    hi = _hist()
    hi["services"] = [s]
    res = _run(tmp_path, 900, state=_state(services=[s]), history=hi, wins=(900,))
    assert "reranker · 3/24h · — · 18h ago" in res["w900"]


@needs_node
def test_service_charts_render_while_down(tmp_path):
    s = _svc(up=False, series=[], events=[{"t": NOW - 60, "kind": "down"}])
    hi = _hist()
    hi["services"] = [s]
    res = _run(tmp_path, 900, state=_state(services=[s]), history=hi, wins=(900,))
    html = res["w900"]  # chart markup is in the group even while collapsed
    assert 'data-id="svc0_lat"' in html and 'data-id="svc0_req"' in html
    assert "mk-down" in html and "service down" in html


# ---------------- header lights, detail, services without documents ----------------
def test_health_detail_is_kept_short_and_optional(env):
    cases = [
        (json.dumps({"status": "ok", "detail": " image model loaded "}), "image model loaded"),
        (json.dumps({"detail": "x" * 500}), "x" * dash.SERVICE_DETAIL_MAX),
        (json.dumps({"detail": 5}), None),
        (json.dumps({"detail": "  "}), None),
        (json.dumps(["detail"]), None),
        ("ok", None),
    ]
    for body, want in cases:
        srv, url = _serve_codes({"/health": (200, body)})
        try:
            r = dash._svc_poll(url, timeout=2)
        finally:
            srv.shutdown()
            srv.server_close()
        assert r["up"] is True and r.get("detail") == want
    dash._svc_record("reranker", {"up": True, "model": "m", "m": {}, "detail": "swapping"}, NOW)
    assert dash._svc_live_view("reranker", NOW + 1)["detail"] == "swapping"
    assert dash._svc_live_view("reranker", NOW + 600)["detail"] is None  # stale


def test_service_without_documents_reports_null(env):
    m = dash._parse_service_metrics('gufo_image_requests_total{status="ok"} 2\n')
    dash._svc_record("reranker", {"up": True, "model": "m", "m": m}, NOW - 60)
    s = dash.service_stats(900, now=NOW)[0]
    assert s["metrics"] is True and s["documents"] is None and s["tokens"] is None


@needs_node
def test_header_lights_follow_the_live_state(tmp_path):
    svs = [_svc(name="a"), _svc(name="b", up=False), _svc(name="c", up=None, stale=True), _svc(name="<i>")]
    h = _run(tmp_path, 900, state=_state(services=svs))["health"]
    dots = re.findall(r'class="dot (\w)"[^>]*></span>([^<\s]+)', h)
    assert dots == [("g", "proxy"), ("g", "model"), ("g", "a"), ("b", "b"), ("u", "c"), ("g", "&lt;i&gt;")]
    assert "<i>" not in h
    h = _run(tmp_path, 900, state=_state())["health"]
    assert h.count('class="dot') == 2  # none configured: proxy and model only


@needs_node
def test_card_shows_detail_and_omits_absent_documents(tmp_path):
    s = _svc(name="images", detail="worker <loaded>", documents=None, tokens=None)
    hi = _hist()
    hi["services"] = [s]
    sub = _card(_run(tmp_path, 900, state=_state(services=[s]), history=hi, wins=(900,))["w900"], "images")["sub"]
    assert "demo-reranker · worker &lt;loaded&gt;" in sub
    assert "docs" not in sub and "tok" not in sub and "<br><br>" not in sub


@pytest.mark.parametrize("how", ["trickle", "stall", "truncated", "oversize"])
def test_bad_health_body_never_affects_up_or_the_other_reads(how):
    stop = threading.Event()
    models = json.dumps({"data": [{"id": "demo-reranker"}]}).encode()

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            body = {"/v1/models": models, "/metrics": GUFO_TEXT.encode()}.get(self.path)
            self.send_response(200)
            if body is not None:
                self.end_headers()
                self.wfile.write(body)
                return
            if how == "truncated":
                self.send_header("Content-Length", "500")
            self.end_headers()
            try:
                self.wfile.write(b'{"detail": "x"' if how != "oversize" else b" " * (2 << 16))
                if how == "oversize":
                    self.wfile.write(b'{"detail": "x"}')
                while how in ("trickle", "stall") and not stop.wait(0.1):
                    if how == "trickle":
                        self.wfile.write(b" ")
            except OSError:
                pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        t0 = time.monotonic()
        r = dash._svc_poll(f"http://127.0.0.1:{srv.server_address[1]}", timeout=1)
        took = time.monotonic() - t0
    finally:
        stop.set()
        srv.shutdown()
        srv.server_close()
    assert r["up"] is True and r["model"] == "demo-reranker" and r["m"]["requests"]["ok"] == 3
    assert "detail" not in r and took < 5


@pytest.mark.parametrize("size", [0, 4 << 20])
def test_one_connection_at_a_time_server_keeps_model_and_metrics(size):
    models = json.dumps({"data": [{"id": "demo-reranker"}]}).encode()
    health = json.dumps({"detail": "model loaded"}).encode() + b" " * size

    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def do_GET(self):
            body = {"/v1/models": models, "/metrics": GUFO_TEXT.encode()}.get(self.path, health)
            self.close_connection = False  # keep-alive whatever the client asked for
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except OSError:
                self.close_connection = True

    class Quiet(HTTPServer):
        def handle_error(self, *a):
            pass

    srv = Quiet(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        r = dash._svc_poll(f"http://127.0.0.1:{srv.server_address[1]}", timeout=1)
    finally:
        srv.shutdown()
        srv.server_close()
    assert r["up"] is True and r["model"] == "demo-reranker" and r["m"]["requests"]["ok"] == 3
    assert r.get("detail") == (None if size else "model loaded")
