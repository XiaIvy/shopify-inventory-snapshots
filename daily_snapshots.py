
from __future__ import annotations

import os
import csv
import io
import json
import time
import uuid
import smtplib
import hashlib
from email.message import EmailMessage
from datetime import datetime, timezone, timedelta, date
from typing import Dict, Any, List, Optional, Tuple
from collections import defaultdict, Counter

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from google.cloud import bigquery, storage


# ============================================================
# Config / Env
# ============================================================


def _json_safe(x):
    if isinstance(x, (datetime, date)):
        return x.isoformat()
    if isinstance(x, dict):
        return {str(k): _json_safe(v) for k, v in x.items()}
    if isinstance(x, (list, tuple)):
        return [_json_safe(v) for v in x]
    return x


def _normalize_shop_domain(raw: str) -> str:
    v = (raw or "").strip()
    v = v.replace("https://", "").replace("http://", "")
    return v.strip("/")


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _parse_iso(dt: Optional[str]) -> Optional[datetime]:
    if not dt:
        return None
    try:
        return datetime.fromisoformat(dt.replace("Z", "+00:00"))
    except Exception:
        return None


def _digits_only(x: Optional[str]) -> Optional[str]:
    s = (x or "").strip()
    if not s:
        return None
    d = "".join(ch for ch in s if ch.isdigit())
    return d or None


def _normalize_sku(x: Optional[str]) -> Optional[str]:
    s = (x or "").strip()
    return s.upper() or None


def _slug_from_location_name_or_id(loc: str) -> str:
    if not loc:
        return "unknown"
    s = str(loc).strip()
    if "-" in s:
        return s.split("-", 1)[0].strip().lower()
    return s.replace(" ", "_").lower()


def _coerce_json(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, (dict, list)):
        return v
    if isinstance(v, str):
        try:
            return json.loads(v)
        except Exception:
            return None
    return None


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y"}


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return int(raw)


def _load_json_object(raw: str, *, source: str) -> Dict[str, Any]:
    try:
        loaded = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"{source} must be valid JSON.") from exc

    if not isinstance(loaded, dict):
        raise RuntimeError(f"{source} must decode to a JSON object.")
    return loaded


def _table_env_value(name: str, *, project_id: str, dataset: str, default_suffix: str) -> str:
    explicit = (os.getenv(name, "") or "").strip()
    if explicit:
        return explicit
    if project_id and dataset:
        return f"{project_id}.{dataset}.{default_suffix}"
    return ""


def _load_location_name_map() -> Dict[str, str]:
    mapping: Dict[str, str] = {}

    map_path = (os.getenv("LOCATION_NAME_BY_ID_PATH", "") or "").strip()
    if map_path:
        with open(map_path, "r", encoding="utf-8") as fh:
            mapping.update(_load_json_object(fh.read(), source="LOCATION_NAME_BY_ID_PATH"))

    map_json = (os.getenv("LOCATION_NAME_BY_ID_JSON", "") or "").strip()
    if map_json:
        mapping.update(_load_json_object(map_json, source="LOCATION_NAME_BY_ID_JSON"))

    return {str(k): str(v) for k, v in mapping.items()}


BQ_PROJECT_ID = (os.getenv("BQ_PROJECT_ID", "") or "").strip()
BQ_DATASET = (os.getenv("BQ_DATASET", "") or "").strip()

BASE_TABLE = _table_env_value(
    "BASE_TABLE",
    project_id=BQ_PROJECT_ID,
    dataset=BQ_DATASET,
    default_suffix="shopify_orders_base_lines",
)
SNAPSHOT_TABLE = _table_env_value(
    "SNAPSHOT_TABLE",
    project_id=BQ_PROJECT_ID,
    dataset=BQ_DATASET,
    default_suffix="shopify_order_snapshots",
)
DELTA_TABLE = _table_env_value(
    "DELTA_TABLE",
    project_id=BQ_PROJECT_ID,
    dataset=BQ_DATASET,
    default_suffix="shopify_order_deltas",
)

LOOKBACK_DAYS = _env_int("ORDERS_LOOKBACK_DAYS", 40)
MAX_ORDERS = _env_int("MAX_ORDERS", 0)  # 0 = no limit

# Writes toggles
WRITE_SNAPSHOTS_TO_BQ = _env_bool("WRITE_SNAPSHOTS_TO_BQ", True)
WRITE_DELTAS_TO_BQ = _env_bool("WRITE_DELTAS_TO_BQ", True)
WRITE_CSVS_TO_GCS = _env_bool("WRITE_CSVS_TO_GCS", True)

# Output bucket (optional)
CSV_BUCKET = os.getenv("CSV_BUCKET", "").strip()

# Variant fetch behavior: ONLY used if line did NOT exist in baseline
ALLOW_VARIANT_FETCH_FOR_NEW_ITEMS = _env_bool("ALLOW_VARIANT_FETCH_FOR_NEW_ITEMS", True)

# Strictness around location mapping
REQUIRE_COMPLETE_LOCATION_MAP = _env_bool("REQUIRE_COMPLETE_LOCATION_MAP", True)
REQUIRE_LOCATION_ID_NON_NULL = _env_bool("REQUIRE_LOCATION_ID_NON_NULL", True)

# Optional: ignore moves into pickup destination locations (no inventory adjustment)
IGNORE_MOVES_TO_LOCATION_IDS = {
    x.strip() for x in (os.getenv("IGNORE_MOVES_TO_LOCATION_IDS", "") or "").split(",") if x.strip()
}

# Shopify
SHOPIFY_STORE_DOMAIN = _normalize_shop_domain(os.getenv("SHOPIFY_STORE_DOMAIN", ""))
SHOPIFY_ACCESS_TOKEN = os.getenv("SHOPIFY_ACCESS_TOKEN", "")
SHOPIFY_API_VERSION = os.getenv("SHOPIFY_API_VERSION", "2024-01")

LOCATION_NAME_BY_ID = _load_location_name_map()

_missing_required_config = [
    name
    for name, value in (
        ("SHOPIFY_STORE_DOMAIN", SHOPIFY_STORE_DOMAIN),
        ("SHOPIFY_ACCESS_TOKEN", SHOPIFY_ACCESS_TOKEN),
        ("BASE_TABLE", BASE_TABLE),
        ("SNAPSHOT_TABLE", SNAPSHOT_TABLE),
        ("DELTA_TABLE", DELTA_TABLE),
    )
    if not value
]
if _missing_required_config:
    raise RuntimeError(
        "Missing required configuration: "
        + ", ".join(_missing_required_config)
        + ". Set the variables directly or provide BQ_PROJECT_ID and BQ_DATASET."
    )


def _location_name(loc_id: Optional[str]) -> Optional[str]:
    if not loc_id:
        return None
    return LOCATION_NAME_BY_ID.get(str(loc_id)) or str(loc_id)


# ============================================================
# Clients
# ============================================================

bq_client = bigquery.Client(project=BQ_PROJECT_ID or None)


def _build_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=6,
        backoff_factor=0.6,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        raise_on_status=False,
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=50, pool_maxsize=50)
    s.mount("https://", adapter)
    s.headers.update(
        {
            "X-Shopify-Access-Token": SHOPIFY_ACCESS_TOKEN,
            "Content-Type": "application/json",
        }
    )
    return s


SESSION = _build_session()


class ShopifyAPIError(RuntimeError):
    pass


def _shopify_get_json(path: str, params: Optional[Dict[str, Any]] = None) -> dict:
    url = f"https://{SHOPIFY_STORE_DOMAIN}/admin/api/{SHOPIFY_API_VERSION}/{path.lstrip('/')}"
    resp = SESSION.get(url, params=params, timeout=30)
    if resp.status_code == 404:
        return {}
    if not resp.ok:
        raise ShopifyAPIError(f"Shopify GET failed {resp.status_code} for {path}: {resp.text[:200]}")
    return resp.json()


# ============================================================
# Shopify fetchers
# ============================================================

def fetch_order(order_id: str) -> Dict[str, Any]:
    js = _shopify_get_json(f"orders/{order_id}.json")
    return js.get("order") or {}


def fetch_fulfillment_orders_map(order_id: str) -> Dict[str, str]:
    """
    line_item_id -> assigned_location_id
    """
    js = _shopify_get_json(f"orders/{order_id}/fulfillment_orders.json")
    out: Dict[str, str] = {}
    for fo in js.get("fulfillment_orders", []) or []:
        loc = fo.get("assigned_location_id")
        if not loc:
            continue
        for li in fo.get("line_items", []) or []:
            li_id = li.get("line_item_id") or li.get("id")
            if li_id is not None:
                out[str(li_id)] = str(loc)
    return out


def fetch_fulfillments(order_id: str) -> List[Dict[str, Any]]:
    js = _shopify_get_json(f"orders/{order_id}/fulfillments.json")
    return js.get("fulfillments", []) or []


def fill_location_map_with_fulfillments(*, base_map: Dict[str, str], fulfillments: List[Dict[str, Any]]) -> Dict[str, str]:
    out = dict(base_map)
    for f in fulfillments or []:
        loc_id = str(f.get("location_id") or "").strip()
        if not loc_id:
            continue
        for li in f.get("line_items", []) or []:
            li_id = li.get("id") or li.get("line_item_id")
            if li_id is not None and str(li_id) not in out:
                out[str(li_id)] = loc_id
    return out


def _is_pickup_order(order: Dict[str, Any]) -> bool:
    tags = (order.get("tags") or "")
    if isinstance(tags, str) and "pickup" in tags.lower():
        return True
    for sl in (order.get("shipping_lines") or []):
        for k in ("delivery_category", "delivery_method_type", "code", "title"):
            v = sl.get(k)
            if isinstance(v, str) and "pickup" in v.lower():
                return True
        if (sl.get("delivery_category") == "pickup") or (sl.get("delivery_method_type") in {"pickup", "local"}):
            return True
    return False


# ============================================================
# Baseline helpers (BQ baseline table is source of truth for UPC)
# ============================================================

def fetch_baseline_rows(order_id: str) -> List[Dict[str, Any]]:
    sql = f"""
    SELECT
      order_id,
      order_number,
      created_at,
      order_date,
      line_item_id,
      product_id,
      variant_id,
      sku,
      upc,
      barcode,
      quantity,
      current_quantity,
      fulfillment_location_id
    FROM `{BASE_TABLE}`
    WHERE order_id = @order_id
    """
    job = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("order_id", "STRING", str(order_id))]
    )
    return [dict(r) for r in bq_client.query(sql, job_config=job).result()]


def build_baseline_maps(rows: List[Dict[str, Any]]) -> Tuple[Dict[str, str], Dict[str, str], set[str], set[str]]:
    """
    Returns:
      variant_id -> upc_digits
      sku_norm   -> upc_digits
      baseline_variant_ids
      baseline_skus
    """
    vid_to_upc: Dict[str, str] = {}
    sku_to_upc: Dict[str, str] = {}
    baseline_variant_ids: set[str] = set()
    baseline_skus: set[str] = set()

    for r in rows:
        vid = r.get("variant_id")
        if vid:
            baseline_variant_ids.add(str(vid))
        sku = _normalize_sku(r.get("sku"))
        if sku:
            baseline_skus.add(sku)

        upc = _digits_only(r.get("upc")) or _digits_only(r.get("barcode"))
        if not upc:
            continue

        if vid:
            vid_to_upc[str(vid)] = upc
        if sku:
            sku_to_upc[sku] = upc

    return vid_to_upc, sku_to_upc, baseline_variant_ids, baseline_skus


# ============================================================
# Variant barcode cache (ONLY for truly new items)
# ============================================================

_variant_cache: Dict[str, Optional[str]] = {}


def fetch_variant_barcode_digits(variant_id: Optional[str]) -> Optional[str]:
    if not variant_id:
        return None
    vid = str(variant_id)
    if vid in _variant_cache:
        return _variant_cache[vid]
    js = _shopify_get_json(f"variants/{vid}.json")
    v = js.get("variant") or {}
    upc = _digits_only(v.get("barcode"))
    _variant_cache[vid] = upc
    return upc


# ============================================================
# Item identity & UPC resolution
# ============================================================

def _make_item_key(upc_digits: Optional[str], sku: Optional[str]) -> Tuple[str, bool]:
    """
    Prefer UPC key. If no UPC, fallback to SKU key (goes to warning file).
    Returns (item_key, used_sku_fallback)
    """
    if upc_digits:
        return (f"UPC:{upc_digits}", False)
    sku_norm = _normalize_sku(sku) or "__MISSING_SKU__"
    return (f"SKU:{sku_norm}", True)


def _resolve_upc_digits_for_current_line(
    li: Dict[str, Any],
    *,
    baseline_vid_to_upc: Dict[str, str],
    baseline_sku_to_upc: Dict[str, str],
    baseline_variant_ids: set[str],
    baseline_skus: set[str],
) -> Optional[str]:
    """
    Resolution order:
      1) direct barcode/upc on line item (rare)
      2) baseline by variant_id
      3) baseline by sku
      4) variant fetch ONLY if line did NOT exist in baseline at all
         (prevents fake deltas when baseline UPC was missing)
    """
    direct = _digits_only(li.get("barcode")) or _digits_only(li.get("upc"))
    if direct:
        return direct

    vid = li.get("variant_id")
    vid_s = str(vid) if vid is not None else None
    if vid_s and vid_s in baseline_vid_to_upc:
        return baseline_vid_to_upc[vid_s]

    sku = _normalize_sku(li.get("sku"))
    if sku and sku in baseline_sku_to_upc:
        return baseline_sku_to_upc[sku]

    existed_in_baseline = (vid_s in baseline_variant_ids) or (sku in baseline_skus)
    if existed_in_baseline:
        # baseline didn’t have UPC; keep SKU fallback to avoid fake change
        return None

    if ALLOW_VARIANT_FETCH_FOR_NEW_ITEMS and vid_s:
        return fetch_variant_barcode_digits(vid_s)

    return None


# ============================================================
# Snapshot hashing
# ============================================================

def compute_snapshot_hash(snapshot: Dict[str, Any]) -> str:
    """
    MATCHES OLD SCRIPT:
    ONLY item_key (UPC:... or SKU:...) + location_id + current_quantity define changes,
    and uses the *line_items list* (not the aggregated bag).
    """
    canonical = {
        "order_id": str(snapshot["order_id"]),
        "lines": [
            {
                "k": li.get("item_key"),
                "loc": li.get("fulfillment_location_id"),
                "cq": int(li.get("current_quantity") or 0),
            }
            for li in (snapshot.get("line_items") or [])
        ],
    }
    s = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def compute_snapshot_hash_ignore_location(snapshot: Dict[str, Any]) -> str:
    """
    MATCHES OLD SCRIPT:
    Canonical hash that ignores fulfillment location.
    If equal but normal hash differs => location-only transfer.
    """
    bag = Counter()
    for li in (snapshot.get("line_items") or []):
        k = li.get("item_key")
        if not k:
            continue
        cq = int(li.get("current_quantity") or 0)
        if cq != 0:
            bag[k] += cq

    canonical = {
        "order_id": str(snapshot["order_id"]),
        "bag": [{"k": k, "cq": int(cq)} for k, cq in sorted(bag.items(), key=lambda x: x[0])],
    }
    s = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


# ============================================================
# Snapshot builders
# ============================================================

def snapshot_from_baseline(order_id: str) -> Dict[str, Any]:
    rows = fetch_baseline_rows(order_id)
    if not rows:
        raise RuntimeError(f"No baseline rows found for order_id={order_id}")

    first = rows[0]
    created_at = first.get("created_at")
    created_at_dt = _parse_iso(created_at) if isinstance(created_at, str) else created_at
    order_date = first.get("order_date") or (created_at_dt.date() if created_at_dt else None)

    bag: Counter = Counter()
    line_items: List[Dict[str, Any]] = []
    tags_list: List[str] = []  # baseline table doesn’t have tags; keep empty

    for r in rows:
        loc_id = str(r.get("fulfillment_location_id") or "").strip()
        if REQUIRE_LOCATION_ID_NON_NULL and not loc_id:
            raise RuntimeError(f"Baseline missing location_id for order {order_id} (line_item_id={r.get('line_item_id')})")

        upc_digits = _digits_only(r.get("upc")) or _digits_only(r.get("barcode"))
        item_key, used_sku_fallback = _make_item_key(upc_digits, r.get("sku"))

        qty = int(r.get("quantity") or 0)
        cq = r.get("current_quantity")
        cq = qty if cq is None else int(cq)

        if cq != 0:
            bag[(item_key, loc_id)] += cq

        line_items.append(
            {
                "line_item_id": str(r.get("line_item_id")),
                "variant_id": str(r.get("variant_id") or ""),
                "sku": _normalize_sku(r.get("sku")) or "",
                "upc": upc_digits or "",
                "item_key": item_key,
                "used_sku_fallback": bool(used_sku_fallback),
                "current_quantity": int(cq),
                "fulfillment_location_id": loc_id,
                "fulfillment_location_code": _location_name(loc_id) or loc_id,
            }
        )

    line_items.sort(key=lambda x: (x["item_key"], x["fulfillment_location_id"], x["line_item_id"]))

    snap = {
        "order_id": str(order_id),
        "order_number": int(first.get("order_number")) if first.get("order_number") is not None else None,
        "order_date": order_date,
        "snapshot_time": _now_utc(),
        "tags_list": tags_list,
        "financial_status": None,
        "fulfillment_status": None,
        "is_pickup": False,
        "line_items": line_items,
        "bag": [
            {"item_key": k, "location_id": loc, "current_quantity": int(cq)}
            for (k, loc), cq in sorted(bag.items(), key=lambda x: (x[0][0], x[0][1]))
        ],
        "source_note": "baseline_table",
    }
    snap["snapshot_hash"] = compute_snapshot_hash(snap)
    return snap


def snapshot_from_shopify(order_id: str) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    baseline_rows = fetch_baseline_rows(order_id)
    vid_to_upc, sku_to_upc, baseline_variant_ids, baseline_skus = build_baseline_maps(baseline_rows)

    order = fetch_order(order_id)
    if not order:
        raise ShopifyAPIError("Shopify order not found")

    is_pickup = _is_pickup_order(order)
    tags_str = order.get("tags") or ""
    tags_list = [t.strip() for t in tags_str.split(",") if t.strip()]

    fo_map = fetch_fulfillment_orders_map(order_id)
    fo_map = fill_location_map_with_fulfillments(base_map=fo_map, fulfillments=fetch_fulfillments(order_id))

    lines = order.get("line_items") or []
    all_line_ids = [str(li.get("id")) for li in lines if li.get("id") is not None]
    missing_line_ids = [lid for lid in all_line_ids if lid not in fo_map]
    if REQUIRE_COMPLETE_LOCATION_MAP and missing_line_ids:
        raise ShopifyAPIError(f"Incomplete location map for order {order_id}. Missing {len(missing_line_ids)} line ids.")

    created_at_dt = _parse_iso(order.get("created_at"))
    order_date = created_at_dt.date() if created_at_dt else None

    bag: Counter = Counter()
    line_items: List[Dict[str, Any]] = []
    warning_rows: List[Dict[str, Any]] = []

    order_number = int(order.get("order_number")) if order.get("order_number") is not None else None

    for li in lines:
        line_item_id = str(li.get("id"))
        loc_id = str(fo_map.get(line_item_id) or "").strip()

        if REQUIRE_LOCATION_ID_NON_NULL and not loc_id:
            raise ShopifyAPIError(f"Location_id is NULL for order {order_id}, line_item_id={line_item_id}")

        qty = int(li.get("quantity") or 0)
        cq = li.get("current_quantity")
        cq = qty if cq is None else int(cq)

        upc_digits = _resolve_upc_digits_for_current_line(
            li,
            baseline_vid_to_upc=vid_to_upc,
            baseline_sku_to_upc=sku_to_upc,
            baseline_variant_ids=baseline_variant_ids,
            baseline_skus=baseline_skus,
        )
        item_key, used_sku_fallback = _make_item_key(upc_digits, li.get("sku"))

        if cq != 0:
            bag[(item_key, loc_id)] += cq

        row = {
            "line_item_id": line_item_id,
            "variant_id": str(li.get("variant_id") or ""),
            "sku": _normalize_sku(li.get("sku")) or "",
            "upc": (upc_digits or ""),
            "item_key": item_key,
            "used_sku_fallback": bool(used_sku_fallback),
            "current_quantity": int(cq),
            "fulfillment_location_id": loc_id,
            "fulfillment_location_code": _location_name(loc_id) or loc_id,
        }
        line_items.append(row)

        if used_sku_fallback:
            warning_rows.append(
                {
                    "order_id": str(order_id),
                    "order_number": order_number,
                    "location_id": loc_id,
                    "location_code": _location_name(loc_id) or loc_id,
                    "sku": _normalize_sku(li.get("sku")) or "",
                    "delta": None,
                    "reason": "missing_upc_after_baseline_and_variant_lookup",
                    "item_key": item_key,
                    "old_qty": None,
                    "new_qty": int(cq),
                }
            )

    line_items.sort(key=lambda x: (x["item_key"], x["fulfillment_location_id"], x["line_item_id"]))

    snap = {
        "order_id": str(order_id),
        "order_number": order_number,
        "order_date": order_date,
        "snapshot_time": _now_utc(),
        "tags_list": tags_list,
        "financial_status": order.get("financial_status"),
        "fulfillment_status": order.get("fulfillment_status"),
        "is_pickup": bool(is_pickup),
        "line_items": line_items,
        "bag": [
            {"item_key": k, "location_id": loc, "current_quantity": int(cq)}
            for (k, loc), cq in sorted(bag.items(), key=lambda x: (x[0][0], x[0][1]))
        ],
        "source_note": "shopify_live",
    }
    snap["snapshot_hash"] = compute_snapshot_hash(snap)
    return snap, warning_rows



def _extract_bag_from_snapshot_row(row: Dict[str, Any]) -> Counter:
    raw = _coerce_json(row.get("raw"))
    if isinstance(raw, dict) and isinstance(raw.get("bag"), list):
        bag = Counter()
        for it in raw["bag"]:
            k = (it.get("item_key") or "").strip()
            loc = (it.get("location_id") or "").strip()
            cq = int(it.get("current_quantity") or 0)
            if k and loc and cq != 0:
                bag[(k, loc)] += cq
        if bag:
            return bag

    # fallback: compute from line_items
    bag = Counter()
    li = row.get("line_items")
    if isinstance(li, list):
        for r in li:
            k = (r.get("item_key") or "").strip()
            loc = (r.get("fulfillment_location_id") or "").strip()
            cq = int(r.get("current_quantity") or 0)
            if k and loc and cq != 0:
                bag[(k, loc)] += cq
    return bag


def _extract_line_items_from_snapshot_row(row: Dict[str, Any]) -> List[Dict[str, Any]]:
    # 1) structured column
    li = row.get("line_items")
    if isinstance(li, list) and li:
        return li

    # 2) raw json
    raw = _coerce_json(row.get("raw"))
    if isinstance(raw, dict) and isinstance(raw.get("line_items"), list) and raw["line_items"]:
        return raw["line_items"]

    return []


def load_latest_snapshot_row(order_id: str) -> Optional[Dict[str, Any]]:
    sql = f"""
    SELECT *
    FROM `{SNAPSHOT_TABLE}`
    WHERE order_id = @order_id
    ORDER BY snapshot_time DESC
    LIMIT 1
    """
    job = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("order_id", "STRING", str(order_id))]
    )
    it = bq_client.query(sql, job_config=job).result()
    row = next(iter(it), None)
    return dict(row) if row else None


def insert_snapshot_to_bq(snapshot: Dict[str, Any], *, source: str) -> Dict[str, Any]:
    snapshot_id = uuid.uuid4().hex
    row = {
        "snapshot_id": snapshot_id,
        "order_id": str(snapshot["order_id"]),
        "order_number": snapshot.get("order_number"),
        "order_date": snapshot.get("order_date"),
        "snapshot_time": snapshot.get("snapshot_time"),
        "snapshot_hash": snapshot.get("snapshot_hash"),
        "source": source,
        "tags": snapshot.get("tags_list") or [],
        "financial_status": snapshot.get("financial_status"),
        "fulfillment_status": snapshot.get("fulfillment_status"),
        "line_items": snapshot.get("line_items") or [],
        "raw": json.dumps(_json_safe(snapshot), separators=(",", ":"), ensure_ascii=False),
    }

    row["_bq_inserted"] = False
    if WRITE_SNAPSHOTS_TO_BQ:
        try:
            row_for_insert = _json_safe(row)
            errors = bq_client.insert_rows_json(
                SNAPSHOT_TABLE,
                [row_for_insert],
                row_ids=[snapshot_id],
                ignore_unknown_values=True,
            )
            if errors:
                print(f"[WARN] Snapshot insert errors order_id={snapshot['order_id']}: {errors}")
            else:
                row["_bq_inserted"] = True
        except Exception as e:
            print(f"[WARN] Snapshot insert exception order_id={snapshot['order_id']}: {e}")

    return row


def insert_delta_to_bq(delta_row: Dict[str, Any]) -> None:
    if not WRITE_DELTAS_TO_BQ:
        return

    safe = {
        "delta_id": delta_row["delta_id"],
        "order_id": str(delta_row["order_id"]),
        "from_snapshot_id": delta_row.get("from_snapshot_id"),
        "to_snapshot_id": delta_row.get("to_snapshot_id"),
        "delta_time": delta_row.get("delta_time"),
        "classification": delta_row.get("classification"),
        "tags_before": delta_row.get("tags_before") or [],
        "tags_after": delta_row.get("tags_after") or [],
        "raw_diff": json.dumps(_json_safe(delta_row.get("raw_diff") or {}), separators=(",", ":"), ensure_ascii=False),
        "removed_items": [],
        "added_items": [],
        "qty_changes": [],
        "fulfillment_moves": [],
    }

    try:
        safe_for_insert = _json_safe(safe)
        errors = bq_client.insert_rows_json(
            DELTA_TABLE,
            [safe_for_insert],
            row_ids=[safe["delta_id"]],
            ignore_unknown_values=True,
        )
        if errors:
            print(f"[WARN] Delta insert errors order_id={safe['order_id']}: {errors}")
    except Exception as e:
        print(f"[WARN] Delta insert exception order_id={safe['order_id']}: {e}")



def suppress_moves_into_locations(inventory_rows: List[Dict[str, Any]], ignore_to_ids: set[str]) -> List[Dict[str, Any]]:
    """
    If the delta is purely a move: same UPC leaves one location and enters an ignored destination
    with equal magnitude, remove both.
    """
    by_upc: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in inventory_rows:
        upc = r.get("upc")
        if upc:
            by_upc[upc].append(r)

    keep: List[Dict[str, Any]] = []
    suppressed = set()

    for upc, rows in by_upc.items():
        pos_ignored = [r for r in rows if int(r.get("delta") or 0) > 0 and r.get("location_id") in ignore_to_ids]
        neg_any = [r for r in rows if int(r.get("delta") or 0) < 0]

        used_neg = set()
        for pr in pos_ignored:
            p = int(pr["delta"])
            for ni, nr in enumerate(neg_any):
                if ni in used_neg:
                    continue
                n = int(nr["delta"])  # negative
                if p == -n:
                    suppressed.add((upc, pr["location_id"], pr["delta"]))
                    suppressed.add((upc, nr["location_id"], nr["delta"]))
                    used_neg.add(ni)
                    break

        for r in rows:
            k = (upc, r["location_id"], r["delta"])
            if k not in suppressed:
                keep.append(r)

    # de-dup
    out = []
    seen = set()
    for r in keep:
        k = (r.get("upc"), r.get("location_id"), r.get("delta"), r.get("item_key"))
        if k not in seen:
            seen.add(k)
            out.append(r)
    return out


def classify_delta(inventory_rows: List[Dict[str, Any]], warning_rows: List[Dict[str, Any]]) -> str:
    if not inventory_rows and warning_rows:
        return "manual_only"
    if not inventory_rows and not warning_rows:
        return "none"
    pos = any(int(r.get("delta") or 0) > 0 for r in inventory_rows)
    neg = any(int(r.get("delta") or 0) < 0 for r in inventory_rows)
    if pos and neg:
        return "exchange_or_move"
    if pos:
        return "return_or_increase"
    if neg:
        return "decrease_or_add"
    return "unknown"


def compute_movements_from_bags(
    order_id: str,
    base_bag: Counter,
    curr_bag: Counter,
    *,
    order_number: Optional[int] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    delta = old_qty - new_qty
    Returns (inventory_rows_for_cp, warning_rows_for_manual)
    """
    inventory_rows: List[Dict[str, Any]] = []
    warning_rows: List[Dict[str, Any]] = []

    keys = set(base_bag.keys()) | set(curr_bag.keys())
    for (item_key, loc_id) in sorted(keys, key=lambda x: (x[0], x[1])):
        old_qty = int(base_bag.get((item_key, loc_id), 0))
        new_qty = int(curr_bag.get((item_key, loc_id), 0))
        if old_qty == new_qty:
            continue

        delta = old_qty - new_qty
        loc_name = _location_name(loc_id) or loc_id

        upc = item_key.split(":", 1)[1] if item_key.startswith("UPC:") else None
        sku = item_key.split(":", 1)[1] if item_key.startswith("SKU:") else None

        row = {
            "order_id": str(order_id),
            "order_number": order_number,
            "location_id": loc_id,
            "location_code": loc_name,
            "item_key": item_key,
            "upc": upc,
            "sku": sku,
            "delta": int(delta),
            "old_qty": old_qty,
            "new_qty": new_qty,
            "reason": None,
        }

        if item_key.startswith("UPC:") and upc:
            inventory_rows.append(row)
        else:
            row["reason"] = "missing_upc"
            warning_rows.append(row)

    return inventory_rows, warning_rows


# ============================================================
# CSV generation (in-memory) + optional GCS upload
# ============================================================

def build_csv_blobs(
    inventory_rows: List[Dict[str, Any]],
    warning_rows: List[Dict[str, Any]],
    run_date: date,
) -> Tuple[List[Tuple[str, bytes]], Optional[Tuple[str, bytes]]]:
    """
    Returns:
      - list of (filename, bytes) for per-location inventory adjustment files
      - optional (warning_filename, bytes)
    """
    agg: Dict[Tuple[str, str], int] = defaultdict(int)
    for r in inventory_rows:
        upc = _digits_only(r.get("upc"))
        if not upc:
            continue
        loc_code = r.get("location_code") or (r.get("location_id") or "unknown")
        agg[(loc_code, upc)] += int(r.get("delta") or 0)

    per_loc: Dict[str, List[Tuple[str, int]]] = defaultdict(list)
    for (loc_code, upc), d in agg.items():
        if d != 0:
            per_loc[loc_code].append((upc, d))

    files: List[Tuple[str, bytes]] = []
    for loc_code, rows in per_loc.items():
        rows.sort(key=lambda x: x[0])
        slug = _slug_from_location_name_or_id(loc_code)
        fname = f"{slug}_{run_date.isoformat()}.csv"

        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["upc", "delta"])
        for upc, d in rows:
            w.writerow([upc, d])

        files.append((fname, buf.getvalue().encode("utf-8")))

    warn_blob: Optional[Tuple[str, bytes]] = None
    if warning_rows:
        fname = f"WARNING_missing_upc_{run_date.isoformat()}.csv"
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["order_id", "order_number", "location_id", "location_code", "sku", "delta", "reason", "item_key", "old_qty", "new_qty"])
        for r in warning_rows:
            w.writerow(
                [
                    r.get("order_id", ""),
                    r.get("order_number", ""),
                    r.get("location_id", ""),
                    r.get("location_code", ""),
                    r.get("sku", ""),
                    r.get("delta", ""),
                    r.get("reason", ""),
                    r.get("item_key", ""),
                    r.get("old_qty", ""),
                    r.get("new_qty", ""),
                ]
            )
        warn_blob = (fname, buf.getvalue().encode("utf-8"))

    return files, warn_blob


def build_summary_blob(
    inventory_rows: List[Dict[str, Any]],
    warning_rows: List[Dict[str, Any]],
    run_date: date,
) -> Tuple[str, bytes]:
    """
    One file that includes:
      - aggregated UPC adjustments BUT with order_id + order_number
      - all warning rows (SKU fallback) included
    """
    agg: Dict[Tuple[str, Any, str, str], int] = defaultdict(int)
    for r in inventory_rows:
        upc = _digits_only(r.get("upc"))
        if not upc:
            continue
        order_id = str(r.get("order_id") or "")
        order_number = r.get("order_number")
        loc_code = r.get("location_code") or (r.get("location_id") or "unknown")
        agg[(order_id, order_number, loc_code, upc)] += int(r.get("delta") or 0)

    fname = f"SUMMARY_all_deltas_{run_date.isoformat()}.csv"
    buf = io.StringIO()
    w = csv.writer(buf)

    w.writerow(["run_date", "row_type", "order_id", "order_number", "location_code", "upc", "delta", "sku", "reason", "item_key", "old_qty", "new_qty"])

    for (order_id, order_number, loc_code, upc), d in sorted(
        agg.items(),
        key=lambda x: (x[0][0], (x[0][1] if x[0][1] is not None else 0), x[0][2], x[0][3]),
    ):
        if int(d) == 0:
            continue
        w.writerow([run_date.isoformat(), "UPC_DELTA", order_id, order_number, loc_code, upc, int(d), "", "", "", "", ""])

    for r in warning_rows:
        w.writerow(
            [
                run_date.isoformat(),
                "WARNING",
                r.get("order_id", ""),
                r.get("order_number", ""),
                r.get("location_code") or r.get("location_id") or "",
                "",
                r.get("delta", ""),
                r.get("sku", ""),
                r.get("reason", ""),
                r.get("item_key", ""),
                r.get("old_qty", ""),
                r.get("new_qty", ""),
            ]
        )

    return fname, buf.getvalue().encode("utf-8")


def upload_blobs_to_gcs(blobs: List[Tuple[str, bytes]]) -> List[str]:
    if not (CSV_BUCKET and WRITE_CSVS_TO_GCS and blobs):
        return []
    storage_client = storage.Client(project=BQ_PROJECT_ID or None)
    bucket = storage_client.bucket(CSV_BUCKET)
    uploaded: List[str] = []
    for fname, b in blobs:
        bucket.blob(fname).upload_from_string(b, content_type="text/csv")
        uploaded.append(fname)
    return uploaded



def _attachments_total_bytes(blobs: List[Tuple[str, bytes]]) -> int:
    return sum(len(b) for _, b in (blobs or []))


def _send_email_smtp(*, subject: str, html: str, attachments: List[Tuple[str, bytes]]) -> None:
    smtp_host = os.getenv("SMTP_HOST", "smtp.gmail.com")
    smtp_port = int(os.getenv("SMTP_PORT", "587"))
    email_user = os.getenv("EMAIL_FROM", "")
    email_pass = os.getenv("EMAIL_APP_PASSWORD", "")
    to_email = os.getenv("EMAIL_TO", "")
    attach = _env_bool("EMAIL_ATTACH_FILES", False)

    if not (email_user and email_pass and to_email):
        print("[INFO] Email not sent (missing EMAIL_FROM / EMAIL_APP_PASSWORD / EMAIL_TO).")
        return

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = email_user
    msg["To"] = to_email

    msg.set_content("Inventory delta files are ready. (HTML email expected.)")
    msg.add_alternative(html, subtype="html")

    # Attachments are optional; if too large we still send the email with no attachments (or reduced set).
    if attach and attachments:
        for fname, b in attachments:
            msg.add_attachment(b, maintype="text", subtype="csv", filename=fname)

    with smtplib.SMTP(smtp_host, smtp_port, timeout=30) as server:
        server.ehlo()
        server.starttls()
        server.ehlo()
        server.login(email_user, email_pass)
        server.send_message(msg)

    print("[INFO] Email sent via SMTP.")



def get_order_ids_for_run(cutoff: date) -> List[str]:
    limit_sql = ""
    params = [bigquery.ScalarQueryParameter("cutoff", "DATE", cutoff)]
    if MAX_ORDERS and MAX_ORDERS > 0:
        limit_sql = "LIMIT @max_orders"
        params.append(bigquery.ScalarQueryParameter("max_orders", "INT64", MAX_ORDERS))

    sql = f"""
    SELECT DISTINCT order_id
    FROM `{BASE_TABLE}`
    WHERE order_date >= @cutoff
    {limit_sql}
    """
    job = bigquery.QueryJobConfig(query_parameters=params)
    return [str(r["order_id"]) for r in bq_client.query(sql, job_config=job).result()]


def process_order(order_id: str) -> Dict[str, Any]:
    """
    Incremental logic (kept aligned to old script behavior):
      - prev snapshot = latest in snapshot table
      - if none exists, create baseline snapshot from BASE_TABLE (and attempt insert)
      - current snapshot = Shopify live
      - change detection uses snapshot_hash
      - delta rows use bag diff (location-aware)
    RULE CHANGE:
      - ONLY for pickup orders: if the change is location-only (ignore-location hash equal),
        then do NOT compute delta; just write snapshot and return.
      - For NON-pickup orders: location-only changes MUST compute delta (no suppression).
    Always returns rows for CSV/email even if BQ insert fails.
    """
    # 1) Load latest snapshot row (BQ)
    latest_row = None
    latest_bag = Counter()
    latest_tags: List[str] = []
    latest_snapshot_id: Optional[str] = None
    latest_hash: Optional[str] = None
    latest_order_number: Optional[int] = None
    latest_line_items: List[Dict[str, Any]] = []

    try:
        latest_row = load_latest_snapshot_row(order_id)
        if latest_row:
            latest_snapshot_id = latest_row.get("snapshot_id")
            latest_hash = latest_row.get("snapshot_hash")
            latest_tags = latest_row.get("tags") or []
            latest_order_number = latest_row.get("order_number")
            latest_bag = _extract_bag_from_snapshot_row(latest_row)
            latest_line_items = _extract_line_items_from_snapshot_row(latest_row)
    except Exception as e:
        print(f"[WARN] Failed to load latest snapshot for order {order_id}: {e}")

    # 2) If no snapshot exists, create baseline snapshot (in-memory) and attempt insert
    base_snap: Optional[Dict[str, Any]] = None
    if not latest_row:
        base_snap = snapshot_from_baseline(order_id)
        base_insert = insert_snapshot_to_bq(base_snap, source="baseline_init")
        latest_snapshot_id = base_insert.get("snapshot_id")
        latest_hash = base_snap.get("snapshot_hash")
        latest_tags = []
        latest_order_number = base_snap.get("order_number")
        latest_line_items = base_snap.get("line_items") or []

        # baseline bag from baseline snapshot
        latest_bag = Counter()
        for it in base_snap.get("bag") or []:
            k = (it.get("item_key") or "").strip()
            loc = (it.get("location_id") or "").strip()
            cq = int(it.get("current_quantity") or 0)
            if k and loc and cq != 0:
                latest_bag[(k, loc)] += cq

    # 3) Current snapshot from Shopify
    curr_snap, warn_from_snapshot = snapshot_from_shopify(order_id)
    curr_bag = Counter()
    for it in curr_snap.get("bag") or []:
        k = (it.get("item_key") or "").strip()
        loc = (it.get("location_id") or "").strip()
        cq = int(it.get("current_quantity") or 0)
        if k and loc and cq != 0:
            curr_bag[(k, loc)] += cq
    curr_hash = curr_snap.get("snapshot_hash")

    order_number = curr_snap.get("order_number") or latest_order_number

    # 4) If no change, still return warnings from snapshot build (SKU fallbacks)
    if latest_hash and curr_hash and latest_hash == curr_hash:
        for r in (warn_from_snapshot or []):
            if r.get("order_number") is None:
                r["order_number"] = order_number
        return {
            "order_id": order_id,
            "order_number": order_number,
            "status": "no_change",
            "inventory_rows": [],
            "warning_rows": warn_from_snapshot,
            "from_snapshot_id": latest_snapshot_id,
            "to_snapshot_id": None,
            "classification": "none",
        }

    # ============================================================
    # PICKUP IGNORE (location-only) — MUST happen BEFORE snapshot insert/delta compute
    # ============================================================
    if curr_snap.get("is_pickup"):
        prev_like = {"order_id": str(order_id), "line_items": latest_line_items or []}
        prev_noloc = compute_snapshot_hash_ignore_location(prev_like)
        curr_noloc = compute_snapshot_hash_ignore_location(curr_snap)

        if prev_noloc == curr_noloc:
            # location-only transfer on pickup order -> write snapshot, no delta
            curr_insert = insert_snapshot_to_bq(curr_snap, source="pickup_transfer_ignored")
            curr_snapshot_id = curr_insert.get("snapshot_id")

            for r in (warn_from_snapshot or []):
                if r.get("order_number") is None:
                    r["order_number"] = order_number

            return {
                "order_id": order_id,
                "order_number": order_number,
                "status": "pickup_transfer_ignored",
                "inventory_rows": [],
                "warning_rows": warn_from_snapshot,
                "from_snapshot_id": latest_snapshot_id,
                "to_snapshot_id": curr_snapshot_id,
                "classification": "none",
            }

    # 5) Insert current snapshot (non-blocking)
    curr_insert = insert_snapshot_to_bq(curr_snap, source="shopify_scan")
    curr_snapshot_id = curr_insert.get("snapshot_id")

    # 6) Compute delta from previous bag to current bag (this drives inventory adjustment CSVs)
    inventory_rows, warning_rows = compute_movements_from_bags(
        order_id,
        latest_bag,
        curr_bag,
        order_number=order_number,
    )

    # IMPORTANT: suppression of moves into ignored locations is PICKUP-ONLY
    if curr_snap.get("is_pickup") and IGNORE_MOVES_TO_LOCATION_IDS and inventory_rows:
        inventory_rows = suppress_moves_into_locations(inventory_rows, IGNORE_MOVES_TO_LOCATION_IDS)

    # merge warning rows (delta warnings + snapshot UPC-missing warnings)
    all_warning = (warning_rows or []) + (warn_from_snapshot or [])
    for r in all_warning:
        if r.get("order_number") is None:
            r["order_number"] = order_number

    classification = classify_delta(inventory_rows, all_warning)

    delta_row = {
        "delta_id": uuid.uuid4().hex,
        "order_id": str(order_id),
        "from_snapshot_id": latest_snapshot_id,
        "to_snapshot_id": curr_snapshot_id,
        "delta_time": curr_snap.get("snapshot_time") or _now_utc(),
        "classification": classification,
        "tags_before": latest_tags or [],
        "tags_after": curr_snap.get("tags_list") or [],
        "raw_diff": {
            "inventory_rows": inventory_rows,
            "warning_rows": all_warning,
            "prev_hash": latest_hash,
            "curr_hash": curr_hash,
            "is_pickup": curr_snap.get("is_pickup"),
            "order_number": order_number,
        },
    }

    # 7) Insert delta to BQ (non-blocking)
    insert_delta_to_bq(delta_row)

    status = "changed" if (inventory_rows or all_warning) else "hash_changed_but_no_rows"
    return {
        "order_id": order_id,
        "order_number": order_number,
        "status": status,
        "inventory_rows": inventory_rows,
        "warning_rows": all_warning,
        "from_snapshot_id": latest_snapshot_id,
        "to_snapshot_id": curr_snapshot_id,
        "classification": classification,
    }


def run_daily_job() -> Dict[str, Any]:
    cutoff = (_now_utc() - timedelta(days=LOOKBACK_DAYS)).date()
    order_ids = get_order_ids_for_run(cutoff)

    today = _now_utc().date()
    all_inventory_rows: List[Dict[str, Any]] = []
    all_warning_rows: List[Dict[str, Any]] = []
    results: List[Dict[str, Any]] = []

    print(f"[INFO] LOOKBACK_DAYS={LOOKBACK_DAYS} cutoff={cutoff} orders_to_scan={len(order_ids)}")
    t0 = time.perf_counter()

    for i, oid in enumerate(order_ids, 1):
        print(f"[INFO] ({i}/{len(order_ids)}) processing order {oid}")
        try:
            res = process_order(oid)
            results.append(
                {
                    "order_id": oid,
                    "order_number": res.get("order_number"),
                    "status": res.get("status"),
                    "classification": res.get("classification"),
                    "inv": len(res.get("inventory_rows") or []),
                    "warn": len(res.get("warning_rows") or []),
                }
            )
            all_inventory_rows.extend(res.get("inventory_rows") or [])
            all_warning_rows.extend(res.get("warning_rows") or [])
        except Exception as e:
            print(f"[ERROR] Order {oid} failed: {e}")
            results.append({"order_id": oid, "status": "error", "error": str(e)})

    runtime_s = time.perf_counter() - t0
    print(f"[INFO] Total runtime: {runtime_s:.1f}s")

    # Build CSVs in-memory ALWAYS (so email can attach or summarize even if GCS/BQ fails)
    per_loc_blobs, warn_blob = build_csv_blobs(all_inventory_rows, all_warning_rows, today)
    summary_blob = build_summary_blob(all_inventory_rows, all_warning_rows, today)

    all_blobs = list(per_loc_blobs) + ([warn_blob] if warn_blob else []) + [summary_blob]

    uploaded: List[str] = []
    try:
        uploaded = upload_blobs_to_gcs(all_blobs)
    except Exception as e:
        print(f"[WARN] GCS upload failed: {e}")

    # Email (never crash the job) — ALWAYS send the email if EMAIL_TO exists
    try:
        if os.getenv("EMAIL_TO"):
            gcs_paths = []
            if CSV_BUCKET and uploaded:
                gcs_paths = [f"gs://{CSV_BUCKET}/{f}" for f in uploaded]

            html = "<p>Daily inventory delta files are ready.</p>"
            html += f"<p><b>Date:</b> {today.isoformat()}<br>"
            html += f"<b>Inventory rows (UPC):</b> {len(all_inventory_rows)}<br>"
            html += f"<b>Warning rows (SKU):</b> {len(all_warning_rows)}<br>"
            html += f"<b>Orders scanned:</b> {len(order_ids)}<br>"
            html += f"<b>Runtime:</b> {runtime_s:.1f}s</p>"

            html += f"<p><b>Files generated:</b> {len(all_blobs)} (includes SUMMARY)</p>"

            if gcs_paths:
                html += "<p><b>Uploaded to GCS:</b></p><ul>"
                for p in gcs_paths:
                    html += f"<li>{p}</li>"
                html += "</ul>"
            else:
                html += "<p><i>No GCS upload (CSV_BUCKET empty or upload failed).</i></p>"

            # Attachment policy:
            # - If enabled and under size, attach all.
            # - If too large, reduce to SUMMARY (+ warning if exists).
            # - If STILL too large, send email with no attachments (but still sent).
            attachments_to_send: List[Tuple[str, bytes]] = []
            attach_enabled = _env_bool("EMAIL_ATTACH_FILES", False)

            if attach_enabled:
                attachments_to_send = all_blobs
                total_bytes = _attachments_total_bytes(attachments_to_send)

                # Keep a safety margin under common SMTP attachment limits.
                if total_bytes > 20 * 1024 * 1024:
                    reduced = [summary_blob] + ([warn_blob] if warn_blob else [])
                    reduced_bytes = _attachments_total_bytes(reduced)
                    attachments_to_send = reduced
                    html += f"<p><b>Attachments reduced:</b> total was {total_bytes/1024/1024:.1f}MB. Sent SUMMARY{'+WARNING' if warn_blob else ''}.</p>"

                    if reduced_bytes > 20 * 1024 * 1024:
                        attachments_to_send = []
                        html += "<p><b>Attachments removed:</b> even reduced attachments exceed safe size. Email sent without attachments.</p>"

            _send_email_smtp(
                subject=f"Inventory deltas ready ({today.isoformat()})",
                html=html,
                attachments=attachments_to_send,
            )
    except Exception as e:
        print(f"[WARN] Email failed: {e}")

    print(
        f"[INFO] Done. Inventory rows: {len(all_inventory_rows)} | Warnings: {len(all_warning_rows)} | CSV files: {len(per_loc_blobs)}"
    )
    return {
        "orders": len(order_ids),
        "inventory_rows": len(all_inventory_rows),
        "warning_rows": len(all_warning_rows),
        "csv_files": [f for f, _ in per_loc_blobs],
        "warning_file": warn_blob[0] if warn_blob else None,
        "summary_file": summary_blob[0],
        "uploaded": uploaded,
        "results": results,
    }


if __name__ == "__main__":
    run_daily_job()
