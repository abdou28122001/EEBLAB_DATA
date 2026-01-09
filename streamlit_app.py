# app.py
"""
ThingsBoard Multi-Device Telemetry Exporter (Streamlit) — AUTO MODE (Clean CSV)

✅ What this version does (as you requested)
- UI does NOT show chunk size or API limit
- Chunk size is AUTO-determined from selected time range + slowest device sampling
- No practical export limit: we paginate internally until we fetch EVERYTHING in the range
  (REST still uses a per-request page size; we keep it high and loop by timestamp so export is complete)
- Output is a CLEAN CSV:
  - Timestamp column "ts" formatted: dd/mm/yy hh:mm:ss (Africa/Casablanca by default)
  - Headers are ONLY key names (device prefix removed)
  - If the same key exists in multiple devices → we auto-disambiguate: key__DeviceName
- Shows progress % + ETA

✅ Updates in this version
- Fix for "CIGS/Mono missing when exporting with other devices": per-column LOCF (ffill) + optional bfill
- Parallel fetching using ThreadPoolExecutor (threads)
- Thread-safe TBClient (Session + token lock + auto re-login on 401)

Default TB URL: http://192.168.9.103:9090
"""

from __future__ import annotations

import math
import os
import time
import zipfile
import json
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple, Any
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd
import requests
import streamlit as st

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# -----------------------------
# Helpers
# -----------------------------

LOCAL_TZ = "Africa/Casablanca"  # change if you want another timezone

# Smart default for your machine: 32 threads -> 8 workers
DEFAULT_WORKERS = min(10, max(4, (os.cpu_count() or 8) // 4))


def utc_ms(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return int(dt.timestamp() * 1000)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def human_seconds(s: float) -> str:
    s = max(0.0, float(s))
    if s < 60:
        return f"{int(s)}s"
    m, s = divmod(int(s), 60)
    if m < 60:
        return f"{m}m {s}s"
    h, m = divmod(m, 60)
    return f"{h}h {m}m"


def chunk_list(items: List[str], n: int):
    for i in range(0, len(items), n):
        yield items[i : i + n]


def safe_filename(name: str) -> str:
    keep = []
    for ch in name:
        if ch.isalnum() or ch in ("-", "_", ".", " "):
            keep.append(ch)
        else:
            keep.append("_")
    out = "".join(keep).strip().replace(" ", "_")
    return out[:120] if out else "file"


# -----------------------------
# ThingsBoard Client (thread-safe + connection pooling)
# -----------------------------

@dataclass
class TBClient:
    base_url: str
    username: str
    password: str
    timeout: int = 60
    token: Optional[str] = None

    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _session: requests.Session = field(default_factory=requests.Session, init=False, repr=False)

    def __post_init__(self):
        # Retries for transient errors + pooling for speed with threads
        retry = Retry(
            total=5,
            backoff_factor=0.4,
            status_forcelist=[429, 502, 503, 504],
            allowed_methods=["GET", "POST"],
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=50, pool_maxsize=50)
        self._session.mount("http://", adapter)
        self._session.mount("https://", adapter)

    def _url(self, path: str) -> str:
        return f"{self.base_url.rstrip('/')}{path}"

    def login(self) -> str:
        r = self._session.post(
            self._url("/api/auth/login"),
            json={"username": self.username, "password": self.password},
            timeout=30,
        )
        r.raise_for_status()
        self.token = r.json()["token"]
        return self.token

    def headers(self) -> Dict[str, str]:
        # Ensure token exists; thread-safe
        with self._lock:
            if not self.token:
                self.login()
            return {"X-Authorization": f"Bearer {self.token}"}

    def get(self, path: str, params: Optional[dict] = None) -> dict:
        # Attempt; if 401 re-login once (token may expire)
        r = self._session.get(
            self._url(path),
            headers=self.headers(),
            params=params,
            timeout=self.timeout,
        )

        if r.status_code == 401:
            with self._lock:
                self.token = None
                self.login()
            r = self._session.get(
                self._url(path),
                headers=self.headers(),
                params=params,
                timeout=self.timeout,
            )

        r.raise_for_status()
        return r.json()

    def list_tenant_devices(self, page_size: int = 2000) -> List[dict]:
        out = []
        page = 0
        while True:
            data = self.get("/api/tenant/devices", params={"page": page, "pageSize": page_size})
            out.extend(data.get("data", []))
            if data.get("hasNext"):
                page += 1
            else:
                break
        return out

    def get_device_keys(self, device_id: str) -> List[str]:
        return self.get(f"/api/plugins/telemetry/DEVICE/{device_id}/keys/timeseries")

    def get_timeseries(
        self,
        device_id: str,
        keys: List[str],
        start_ts: int,
        end_ts: int,
        limit: int,
        order_by: str = "ASC",
        use_strict: bool = True,
    ) -> Dict[str, Any]:
        params = {
            "keys": ",".join(keys),
            "startTs": start_ts,
            "endTs": end_ts,
            "agg": "NONE",
            "interval": 0,
            "orderBy": order_by,
            "limit": int(limit),
        }
        if use_strict:
            params["useStrictDataTypes"] = "true"
        return self.get(f"/api/plugins/telemetry/DEVICE/{device_id}/values/timeseries", params=params)


# -----------------------------
# AUTO tuning (chunk size + internal pagination)
# -----------------------------

def auto_chunk_seconds(total_seconds: int, slowest_step_ms: int) -> int:
    """
    Choose a safe chunk size automatically based on time range and sampling speed.
    Heuristics to avoid timeouts while keeping number of calls reasonable.
    """
    if total_seconds <= 10 * 60:
        base = 10
    elif total_seconds <= 60 * 60:
        base = 30
    elif total_seconds <= 6 * 60 * 60:
        base = 60
    elif total_seconds <= 24 * 60 * 60:
        base = 120
    elif total_seconds <= 7 * 24 * 60 * 60:
        base = 300
    else:
        base = 600

    step_s = max(0.001, slowest_step_ms / 1000.0)
    target_rows = 20000
    sampling_based = int(max(10, min(900, target_rows * step_s)))  # cap 15 min

    return int(max(10, min(base, sampling_based)))


def estimate_sampling_step_ms(tb: TBClient, device_id: str, probe_key: str, probe_minutes: int = 5) -> int:
    """Median Δts from last probe window; fallback 1000ms."""
    end_ts = int(time.time() * 1000)
    start_ts = end_ts - probe_minutes * 60 * 1000
    try:
        payload = tb.get_timeseries(device_id, [probe_key], start_ts, end_ts, limit=50000, order_by="ASC")
        arr = payload.get(probe_key, [])
        if len(arr) < 4:
            return 1000
        ts = sorted({int(p["ts"]) for p in arr if "ts" in p})
        if len(ts) < 4:
            return 1000
        deltas = [ts[i] - ts[i - 1] for i in range(1, len(ts)) if ts[i] > ts[i - 1]]
        if not deltas:
            return 1000
        deltas.sort()
        return int(deltas[len(deltas) // 2])
    except Exception:
        return 1000


def normalize_payload_to_df(payload: Dict, col_prefix: str) -> pd.DataFrame:
    """
    payload: {key:[{ts,value},...], ...}
    -> wide DF with 'ts_ms' and columns '<device>.<key>'
    """
    frames = []
    for key, arr in payload.items():
        if not arr:
            continue
        df = pd.DataFrame(arr)
        if df.empty:
            continue
        df = df[["ts", "value"]].copy()
        df.rename(columns={"ts": "ts_ms", "value": f"{col_prefix}.{key}"}, inplace=True)
        frames.append(df)

    if not frames:
        return pd.DataFrame(columns=["ts_ms"])

    merged = frames[0]
    for dfk in frames[1:]:
        merged = pd.merge(merged, dfk, on="ts_ms", how="outer")

    merged["ts_ms"] = merged["ts_ms"].astype("int64")
    merged = merged.groupby("ts_ms", as_index=False).last()
    merged.sort_values("ts_ms", inplace=True)
    return merged


def fetch_all_for_window(
    tb: TBClient,
    device_name: str,
    device_id: str,
    keys: List[str],
    window_start: int,
    window_end: int,
    per_request_limit: int,
    key_batch_size: int,
    throttle_ms: int,
    progress_counter,  # thread-safe counter (NO streamlit UI calls here)
) -> pd.DataFrame:
    """
    Fetch all telemetry for (device, keys, window) with internal pagination.
    This removes any practical limit: request pages until [window_start, window_end] is covered.
    """
    merged_window = None

    for kb in chunk_list(keys, key_batch_size):
        cursor = window_start
        batch_df_parts = []

        while cursor < window_end:
            payload = tb.get_timeseries(
                device_id=device_id,
                keys=kb,
                start_ts=cursor,
                end_ts=window_end,
                limit=per_request_limit,
                order_by="ASC",
            )
            df_k = normalize_payload_to_df(payload, col_prefix=device_name)
            progress_counter(1)

            if df_k.empty:
                break

            batch_df_parts.append(df_k)

            max_ts = int(df_k["ts_ms"].max())
            cursor = max_ts + 1

            if throttle_ms:
                time.sleep(throttle_ms / 1000.0)

            max_len = 0
            for k in kb:
                arr = payload.get(k, [])
                max_len = max(max_len, len(arr))
            if max_len < per_request_limit:
                break

        if batch_df_parts:
            batch_df = pd.concat(batch_df_parts, ignore_index=True).sort_values("ts_ms")
            batch_df = batch_df.groupby("ts_ms", as_index=False).last()
        else:
            batch_df = pd.DataFrame(columns=["ts_ms"])

        if merged_window is None or merged_window.empty:
            merged_window = batch_df
        else:
            if not batch_df.empty:
                merged_window = pd.merge(merged_window, batch_df, on="ts_ms", how="outer")

    return merged_window if merged_window is not None else pd.DataFrame(columns=["ts_ms"])


def align_to_slowest_timeline(device_frames: List[pd.DataFrame], base_step_ms: int) -> pd.DataFrame:
    non_empty = [df for df in device_frames if df is not None and not df.empty and "ts_ms" in df.columns]
    if not non_empty:
        return pd.DataFrame()

    min_ts = min(int(df["ts_ms"].min()) for df in non_empty)
    max_ts = max(int(df["ts_ms"].max()) for df in non_empty)

    timeline = pd.DataFrame({"ts_ms": list(range(min_ts, max_ts + 1, int(base_step_ms)))})
    out = timeline.sort_values("ts_ms").copy()

    for df in non_empty:
        df2 = df.sort_values("ts_ms").copy()
        out = pd.merge_asof(out, df2, on="ts_ms", direction="backward")

    return out


def prettify_columns_only_keys(df: pd.DataFrame) -> pd.DataFrame:
    """
    Convert columns like 'DEVICE.KEY' -> 'KEY'
    If duplicate KEY exists across devices, rename duplicates to 'KEY__DEVICE'
    Keeps 'ts' and 'ts_ms' untouched.
    """
    df = df.copy()
    ts_cols = {"ts", "ts_ms"}

    data_cols = [c for c in df.columns if c not in ts_cols]

    parsed: Dict[str, Tuple[str, str]] = {}
    for c in data_cols:
        if "." in c:
            device, key = c.split(".", 1)
            parsed[c] = (device, key)
        else:
            parsed[c] = ("", c)

    key_counts: Dict[str, int] = {}
    for _, (_, key) in parsed.items():
        key_counts[key] = key_counts.get(key, 0) + 1

    rename: Dict[str, str] = {}
    for old, (device, key) in parsed.items():
        if key_counts.get(key, 0) == 1:
            rename[old] = key
        else:
            rename[old] = f"{key}__{device}" if device else key

    return df.rename(columns=rename)


# -----------------------------
# Streamlit UI
# -----------------------------

st.set_page_config(page_title="TB Exporter (AUTO Clean CSV)", layout="wide")
st.title("ThingsBoard Exporter (AUTO • No Practical Limit • Clean CSV)")

with st.sidebar:
    st.subheader("ThingsBoard Connection")
    base_url = st.text_input("TB URL", value="http://192.168.9.103:9090")
    username = st.text_input("Username", value="", placeholder="tenant@thingsboard.org")
    password = st.text_input("Password", value="", type="password")
    login_btn = st.button("Login")

if "tb_client" not in st.session_state:
    st.session_state.tb_client = None

if login_btn:
    try:
        client = TBClient(base_url=base_url, username=username, password=password, timeout=60)
        client.login()
        st.session_state.tb_client = client
        st.success("Logged in ✅")
    except Exception as e:
        st.session_state.tb_client = None
        st.error(f"Login failed: {e}")

tb: TBClient = st.session_state.tb_client
if not tb:
    st.info("Login from the sidebar to continue.")
    st.stop()

# Devices
st.subheader("1) Select devices")
try:
    devices = tb.list_tenant_devices(page_size=2000)
except Exception as e:
    st.error(f"Failed to load devices: {e}")
    st.stop()

name_to_id = {}
for d in devices:
    try:
        name_to_id[d["name"]] = d["id"]["id"]
    except Exception:
        pass

selected_device_names = st.multiselect("Devices", options=sorted(name_to_id.keys()))
if not selected_device_names:
    st.stop()

# Keys
st.subheader("2) Select keys per device (headers will be ONLY key names)")
selected_keys_by_device: Dict[str, List[str]] = {}
for dev_name in selected_device_names:
    dev_id = name_to_id[dev_name]
    try:
        keys = sorted(tb.get_device_keys(dev_id))
    except Exception as e:
        st.warning(f"Could not load keys for {dev_name}: {e}")
        keys = []
    default_keys = keys[: min(10, len(keys))]
    selected_keys_by_device[dev_name] = st.multiselect(
        f"{dev_name} keys",
        options=keys,
        default=default_keys,
        help="Choose only what you need. Leave empty to skip the device.",
    )

# Time range + output
st.subheader("3) Time range & export")
c1, c2, c3 = st.columns([1.2, 1.2, 1.0])
with c1:
    start_dt = st.datetime_input(
        "Start (UTC)",
        value=datetime(now_utc().year, now_utc().month, now_utc().day, 0, 0, 0, tzinfo=timezone.utc),
    )
with c2:
    end_dt = st.datetime_input("End (UTC)", value=now_utc())
with c3:
    export_name = st.text_input("Export name", value="tb_export_clean")

export_format = st.selectbox("Output format", ["csv", "parquet"], index=0)

# Advanced options (still no chunk size / api limit exposed)
with st.expander("Advanced (optional)", expanded=False):
    probe_minutes = st.number_input("Probe minutes (estimate sampling)", min_value=1, max_value=60, value=5, step=1)
    throttle_ms = st.number_input("Throttle between requests (ms)", min_value=0, max_value=200, value=20, step=10)

    parallel_workers = st.number_input(
        "Parallel workers (threads)",
        min_value=1,
        max_value=32,
        value=int(DEFAULT_WORKERS),
        step=1,
        help="Default is auto-selected for your PC. If you see errors (429/503), reduce to 4–6.",
    )

    fill_initial_gap = st.checkbox(
        "Fill initial gaps (bfill after ffill)",
        value=False,
        help="If enabled, fills NaNs at the very start of the selected range using the first available value.",
    )

start_export = st.button("🚀 Start export", type="primary")

if start_export:
    start_ts = utc_ms(start_dt)
    end_ts = utc_ms(end_dt)
    if end_ts <= start_ts:
        st.error("End must be after start.")
        st.stop()

    plan: List[Tuple[str, str, List[str]]] = []
    for dev_name in selected_device_names:
        keys = selected_keys_by_device.get(dev_name, [])
        if keys:
            plan.append((dev_name, name_to_id[dev_name], keys))

    if not plan:
        st.error("Select at least one key for at least one device.")
        st.stop()

    # Estimate slowest step across selected devices
    step_rows = []
    steps = []
    for dev_name, dev_id, keys in plan:
        step = estimate_sampling_step_ms(tb, dev_id, keys[0], probe_minutes=int(probe_minutes))
        steps.append(step)
        step_rows.append({"device": dev_name, "probe_key": keys[0], "estimated_step_ms": step})
    slowest_step_ms = int(max(steps)) if steps else 1000

    total_seconds = int((end_ts - start_ts) / 1000)
    chunk_seconds = auto_chunk_seconds(total_seconds=total_seconds, slowest_step_ms=slowest_step_ms)

    # Internal pagination settings (hidden from UI):
    PER_REQUEST_LIMIT = 50000
    KEY_BATCH_SIZE = 20

    st.info(
        f"Auto alignment step: **{slowest_step_ms} ms** | "
        f"Auto chunking: **{chunk_seconds}s** | "
        f"Timezone for ts: **{LOCAL_TZ}** | "
        f"Parallel workers: **{int(parallel_workers)}**"
    )
    st.dataframe(pd.DataFrame(step_rows), use_container_width=True)

    total_chunks = max(1, math.ceil((end_ts - start_ts) / (chunk_seconds * 1000)))
    base_calls = 0
    for _, _, keys in plan:
        base_calls += total_chunks * math.ceil(len(keys) / KEY_BATCH_SIZE)

    prog = st.progress(0.0)
    status = st.empty()
    eta_box = st.empty()

    t0 = time.time()

    # Thread-safe progress counter (use dict to avoid nonlocal issues at module level)
    progress_state = {"done_calls": 0}
    done_calls_lock = threading.Lock()

    def progress_counter(incr: int):
        with done_calls_lock:
            progress_state["done_calls"] += incr

    def update_ui(extra: str = ""):
        with done_calls_lock:
            dc = progress_state["done_calls"]
        elapsed = time.time() - t0
        rate = dc / max(elapsed, 1e-6)
        remaining = max(0, base_calls - dc) / max(rate, 1e-6)
        pct = min(dc / max(1, base_calls), 1.0)
        prog.progress(pct)
        eta_box.write(
            f"Fetching… **{min(int(pct * 100), 100)}%** | "
            f"Calls: **{dc}** | Speed: **{rate:.1f} calls/s** | ETA: **{human_seconds(remaining)}** {extra}"
        )

    # -----------------------------
    # PARALLEL FETCH: per (device, window)
    # -----------------------------
    status.write("Building parallel fetch tasks …")

    per_device_windows: Dict[str, List[pd.DataFrame]] = {dev_name: [] for dev_name, _, _ in plan}

    tasks = []
    for dev_name, dev_id, keys in plan:
        for chunk_i in range(total_chunks):
            w_start = start_ts + chunk_i * chunk_seconds * 1000
            w_end = min(end_ts, w_start + chunk_seconds * 1000)
            tasks.append((dev_name, dev_id, keys, chunk_i, w_start, w_end))

    total_tasks = len(tasks)
    completed = 0

    def worker(task):
        dev_name, dev_id, keys, chunk_i, w_start, w_end = task
        df = fetch_all_for_window(
            tb=tb,
            device_name=dev_name,
            device_id=dev_id,
            keys=keys,
            window_start=w_start,
            window_end=w_end,
            per_request_limit=PER_REQUEST_LIMIT,
            key_batch_size=KEY_BATCH_SIZE,
            throttle_ms=int(throttle_ms),
            progress_counter=progress_counter,
        )
        return dev_name, chunk_i, df

    status.write(f"Fetching in parallel with **{int(parallel_workers)}** threads …")

    with ThreadPoolExecutor(max_workers=int(parallel_workers)) as ex:
        future_map = {ex.submit(worker, t): t for t in tasks}

        for fut in as_completed(future_map):
            completed += 1
            try:
                dev_name, chunk_i, df = fut.result()
                if df is not None and not df.empty:
                    per_device_windows[dev_name].append(df)
            except Exception as e:
                t = future_map[fut]
                st.warning(f"Task failed (device={t[0]}, chunk={t[3]}): {e}")

            update_ui(extra=f"| Windows done: {completed}/{total_tasks}")

    # -----------------------------
    # Merge per device + LOCF per column (the key fix)
    # -----------------------------
    status.write("Merging per device + applying LOCF per column …")

    device_frames: List[pd.DataFrame] = []
    for dev_name, _, _ in plan:
        dfs = per_device_windows.get(dev_name, [])
        if not dfs:
            continue

        dev_df = pd.concat(dfs, ignore_index=True).sort_values("ts_ms")
        dev_df = dev_df.groupby("ts_ms", as_index=False).last()

        # ✅ FIX: carry last value per key/column (prevents CIGS/Mono disappearing)
        value_cols = [c for c in dev_df.columns if c != "ts_ms"]
        dev_df[value_cols] = dev_df[value_cols].ffill()
        if fill_initial_gap:
            dev_df[value_cols] = dev_df[value_cols].bfill()

        device_frames.append(dev_df)

    status.write("Aligning to slowest device timeline …")
    aligned = align_to_slowest_timeline(device_frames, base_step_ms=slowest_step_ms)

    if aligned.empty:
        st.warning("No data returned for this range/selection.")
        st.stop()

    # ✅ Safety: LOCF again after alignment
    value_cols = [c for c in aligned.columns if c != "ts_ms"]
    aligned[value_cols] = aligned[value_cols].ffill()
    if fill_initial_gap:
        aligned[value_cols] = aligned[value_cols].bfill()

    # -----------------------------
    # CLEAN OUTPUT (timestamp + headers)
    # -----------------------------
    aligned["ts"] = (
        pd.to_datetime(aligned["ts_ms"], unit="ms", utc=True)
        .dt.tz_convert(LOCAL_TZ)
        .dt.strftime("%d/%m/%y %H:%M:%S")
    )

    cols = ["ts", "ts_ms"] + [c for c in aligned.columns if c not in ("ts", "ts_ms")]
    aligned = aligned[cols].sort_values("ts_ms")

    aligned = prettify_columns_only_keys(aligned)

    # -----------------------------
    # Save output
    # -----------------------------
    out_dir = "exports"
    os.makedirs(out_dir, exist_ok=True)

    stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    base = safe_filename(export_name)
    zip_path = os.path.join(out_dir, f"{base}_{stamp}.zip")

    tmp_dir = os.path.join(out_dir, f"tmp_{base}_{stamp}")
    os.makedirs(tmp_dir, exist_ok=True)

    meta = {
        "tb_url": tb.base_url,
        "devices": [p[0] for p in plan],
        "slowest_step_ms": slowest_step_ms,
        "auto_chunk_seconds": chunk_seconds,
        "key_batch_size": KEY_BATCH_SIZE,
        "per_request_page_size": PER_REQUEST_LIMIT,
        "parallel_workers": int(parallel_workers),
        "fill_rule": "ffill" + (" + bfill" if fill_initial_gap else ""),
        "start_utc": start_dt.astimezone(timezone.utc).isoformat(),
        "end_utc": end_dt.astimezone(timezone.utc).isoformat(),
        "created_utc": datetime.utcnow().isoformat() + "Z",
        "format": export_format,
        "ts_timezone": LOCAL_TZ,
        "ts_format": "dd/mm/yy hh:mm:ss",
        "header_rule": "key only; duplicates become key__DeviceName",
    }

    meta_path = os.path.join(tmp_dir, "metadata.json")
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)

    data_path = os.path.join(tmp_dir, f"data.{export_format}")
    if export_format == "parquet":
        aligned.to_parquet(data_path, index=False)
    else:
        aligned.to_csv(data_path, index=False)

    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as z:
        z.write(meta_path, arcname="metadata.json")
        z.write(data_path, arcname=os.path.basename(data_path))

    # best-effort cleanup
    try:
        for fn in os.listdir(tmp_dir):
            os.remove(os.path.join(tmp_dir, fn))
        os.rmdir(tmp_dir)
    except Exception:
        pass

    status.write("✅ Export complete.")
    st.success(f"Export created: {zip_path}")

    with open(zip_path, "rb") as f:
        st.download_button(
            "⬇️ Download export ZIP",
            data=f.read(),
            file_name=os.path.basename(zip_path),
            mime="application/zip",
        )

    st.caption("Preview (first 50 rows):")
    st.dataframe(aligned.head(50), use_container_width=True)
