#!/usr/bin/env bash
set -euo pipefail

if [[ -f /opt/news-scraper/.env ]]; then
  set -a
  # shellcheck disable=SC1091
  source /opt/news-scraper/.env
  set +a
fi

DB_PATH="${DB_PATH:-/var/lib/news-scraper/news.db}"
LOCAL_RETENTION_DAYS="${LOCAL_RETENTION_DAYS:-365}"
OCI_S3_ENDPOINT="${OCI_S3_ENDPOINT:-}"
OCI_S3_BUCKET="${OCI_S3_BUCKET:-}"
OCI_S3_REGION="${OCI_S3_REGION:-ap-hyderabad-1}"
OCI_S3_ACCESS_KEY="${OCI_S3_ACCESS_KEY:-}"
OCI_S3_SECRET_KEY="${OCI_S3_SECRET_KEY:-}"
OCI_S3_PREFIX="${OCI_S3_PREFIX:-news_}"

if [[ ! -f "$DB_PATH" ]]; then
  echo "ERROR: SQLite DB not found at $DB_PATH" >&2
  exit 1
fi

ROW_COUNT="$(sqlite3 "$DB_PATH" "SELECT COUNT(*) FROM news;")"
if [[ "${ROW_COUNT:-0}" -eq 0 ]]; then
  echo "No rows in local SQLite DB; skipping OCI Object Storage backup."
  exit 0
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

if [[ -n "$OCI_S3_ENDPOINT" && -n "$OCI_S3_BUCKET" && -n "$OCI_S3_ACCESS_KEY" && -n "$OCI_S3_SECRET_KEY" ]]; then
  BACKUP_KEY="${OCI_S3_PREFIX}$(date -u +%Y-%m-%d_%H%M%SZ).db.gz"
  SNAP_DB="${TMP_DIR}/news.db"
  SNAP_GZ="${SNAP_DB}.gz"

  echo "Creating safe SQLite snapshot (${ROW_COUNT} rows)..."
  sqlite3 "$DB_PATH" ".timeout 5000" ".backup '${SNAP_DB}'"
  gzip -f "$SNAP_DB"
  gzip -t "$SNAP_GZ"

  ARCHIVE_BYTES="$(wc -c < "$SNAP_GZ" | tr -d ' ')"
  echo "Uploading ${BACKUP_KEY} (${ARCHIVE_BYTES} bytes) to s3://${OCI_S3_BUCKET}/..."

  python3 - "$OCI_S3_ENDPOINT" "$OCI_S3_REGION" "$OCI_S3_BUCKET" "$BACKUP_KEY" "$OCI_S3_PREFIX" "$OCI_S3_ACCESS_KEY" "$OCI_S3_SECRET_KEY" "$SNAP_GZ" <<'PY'
import datetime
import hashlib
import hmac
import http.client
import os
import sys
import urllib.parse
import xml.etree.ElementTree as ET

endpoint, region, bucket, new_key, prefix, access_key, secret_key, file_path = sys.argv[1:9]
parsed = urllib.parse.urlparse(endpoint.rstrip("/"))
if parsed.scheme not in ("https", "http"):
    raise SystemExit(f"Invalid OCI_S3_ENDPOINT scheme: {parsed.scheme}")

host = parsed.netloc
port = parsed.port or (443 if parsed.scheme == "https" else 80)
hostname = parsed.hostname
service = "s3"

def hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()

def file_sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()

def s3_request(method: str, canonical_uri: str, query_params: dict, payload_hash: str, body_path: str = None):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")

    sorted_items = sorted(query_params.items(), key=lambda kv: (kv[0], kv[1]))
    canonical_qs = "&".join(
        f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}"
        for k, v in sorted_items
    )

    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join([
        method,
        canonical_uri,
        canonical_qs,
        canonical_headers,
        signed_headers,
        payload_hash,
    ])
    scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join([
        "AWS4-HMAC-SHA256",
        amz_date,
        scope,
        hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
    ])
    k_date = hmac_sha256(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = hmac_sha256(k_date, region)
    k_service = hmac_sha256(k_region, service)
    k_signing = hmac_sha256(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    auth = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )

    headers = {
        "Host": host,
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload_hash,
        "Authorization": auth,
    }
    target = f"{canonical_uri}?{canonical_qs}" if canonical_qs else canonical_uri

    conn_cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
    conn = conn_cls(hostname, port, timeout=180)
    try:
        if body_path is not None:
            size = os.path.getsize(body_path)
            headers["Content-Length"] = str(size)
            headers["Content-Type"] = "application/gzip"
            with open(body_path, "rb") as f:
                conn.request(method, target, body=f, headers=headers)
        else:
            conn.request(method, target, headers=headers)
        resp = conn.getresponse()
        body = resp.read()
        return resp.status, body
    finally:
        conn.close()

empty_hash = hashlib.sha256(b"").hexdigest()
encoded_key = urllib.parse.quote(new_key, safe="/-_.~")
put_uri = f"/{bucket}/{encoded_key}"
payload_hash = file_sha256(file_path)

# 1. Upload NEW backup first. Never touch old backups unless upload succeeds!
status, body = s3_request("PUT", put_uri, {}, payload_hash, body_path=file_path)
if status not in (200, 201, 204):
    raise SystemExit(
        f"ERROR: Backup upload failed (HTTP {status}): {body.decode('utf-8', 'replace')[:400]}. "
        "Existing backup(s) left untouched."
    )
print(f"Upload succeeded: s3://{bucket}/{new_key} (HTTP {status})")

# 2. List existing backups matching prefix and delete every older .db.gz (keep only new_key).
keys_to_delete = []
continuation = None
while True:
    params = {"list-type": "2", "prefix": prefix}
    if continuation:
        params["continuation-token"] = continuation
    l_status, l_body = s3_request("GET", f"/{bucket}", params, empty_hash)
    if l_status != 200:
        raise SystemExit(
            f"ERROR: Upload succeeded, but failed to list old backups (HTTP {l_status}): "
            f"{l_body.decode('utf-8', 'replace')[:400]}"
        )
    root = ET.fromstring(l_body)
    for elem in root.iter():
        tag = elem.tag.split("}")[-1]
        if tag == "Key" and elem.text:
            k = elem.text.strip()
            if k != new_key and k.startswith(prefix) and k.endswith(".db.gz"):
                keys_to_delete.append(k)
    is_truncated = False
    next_token = None
    for elem in root.iter():
        tag = elem.tag.split("}")[-1]
        if tag == "IsTruncated" and (elem.text or "").lower() == "true":
            is_truncated = True
        elif tag == "NextContinuationToken" and elem.text:
            next_token = elem.text.strip()
    if is_truncated and next_token:
        continuation = next_token
    else:
        break

delete_errors = []
for old_key in sorted(set(keys_to_delete)):
    del_uri = f"/{bucket}/{urllib.parse.quote(old_key, safe='/-_.~')}"
    d_status, d_body = s3_request("DELETE", del_uri, {}, empty_hash)
    if d_status in (200, 204):
        print(f"Deleted previous backup: s3://{bucket}/{old_key} (HTTP {d_status})")
    else:
        msg = f"Failed to delete s3://{bucket}/{old_key} (HTTP {d_status}): {d_body.decode('utf-8', 'replace')[:200]}"
        print(msg, file=sys.stderr)
        delete_errors.append(msg)

if delete_errors:
    raise SystemExit(f"Upload succeeded, but {len(delete_errors)} old backup delete(s) failed.")

print(f"OCI Object Storage rotation complete (kept {new_key}, removed {len(set(keys_to_delete))}).")
PY
else
  echo "OCI_S3_* settings incomplete; skipping cloud upload/delete (local retention still applies)."
fi

# Keep rolling LOCAL_RETENTION_DAYS (default 365 days) online in SQLite
echo "Pruning local SQLite (> ${LOCAL_RETENTION_DAYS} days)..."
sqlite3 "$DB_PATH" <<SQL
PRAGMA busy_timeout = 5000;
DELETE FROM news WHERE published_at < strftime('%Y-%m-%dT%H:%M:%SZ', 'now', '-${LOCAL_RETENTION_DAYS} days');
PRAGMA wal_checkpoint(TRUNCATE);
SQL

echo "OCI backup and local retention complete."
