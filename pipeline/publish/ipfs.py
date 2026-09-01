"""Publish dataset artifacts to IPFS.

Two modes:

* **Filebase** (free tier, 5 GB, no card) when FILEBASE_KEY/SECRET are set.
  Objects are PUT to the IPFS-backed buckets; Filebase returns the CID it
  pinned in the `x-amz-meta-cid` response header. An IPNS name is created (once)
  and then repointed at the new root CID on every subsequent run via Filebase's
  Platform Names API (https://api.filebase.io/v1/names), so the dataset has one
  stable k51... address across runs with no manual dashboard step.
* **Local** otherwise. CIDs are still computed here -- correctly, matching
  `ipfs add --cid-version=1 --raw-leaves=true` -- so the manifest always carries
  real, independently verifiable identifiers. They simply are not pinned by us.

Bucket layout: Filebase's free tier caps new accounts at one bucket, so the
poster's two-bucket convention is realised as one bucket with two prefixes
instead of two buckets (see docs/elephant-conformance.md for the deviation
note). Object keys are unaffected by which physical bucket holds them, and
per-file CIDs are independently verifiable either way.
  elephant-oracle-open-data-brevard/open-data/     raw / normalised per-source artifacts (not yet populated)
  elephant-oracle-open-data-brevard/query-tables/  query tables + latest.json
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import sys
from pathlib import Path

from pipeline import config as C

CHUNK = 262_144                    # go-ipfs default fixed chunk size
BUCKET = os.getenv("FILEBASE_BUCKET", "elephant-oracle-open-data-brevard")
OPEN_DATA_PREFIX = "open-data/"
QUERY_TABLE_PREFIX = "query-tables/"
IPNS_LABEL = os.getenv("FILEBASE_IPNS_LABEL", "oracle-brevard-query-tables")
NAMES_API = "https://api.filebase.io/v1/names"

def _b32(data: bytes) -> str:
    """RFC4648 base32, lowercase, unpadded — the body of a multibase 'b' string."""
    return base64.b32encode(data).decode().lower().rstrip("=")


def _mh(data: bytes) -> bytes:
    """sha2-256 multihash: code 0x12, length 32."""
    return b"\x12\x20" + hashlib.sha256(data).digest()


def _cid(codec: int, data: bytes) -> bytes:
    """CIDv1 = version(1) || codec || multihash."""
    return bytes([0x01, codec]) + _mh(data)


def _uvarint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _pbfield(num: int, wire: int, payload: bytes) -> bytes:
    return _uvarint((num << 3) | wire) + payload


def _bytes_field(num: int, val: bytes) -> bytes:
    return _pbfield(num, 2, _uvarint(len(val)) + val)


def file_cid(path: Path) -> str:
    """CID for a file, matching `ipfs add --cid-version=1 --raw-leaves=true`."""
    chunks: list[tuple[bytes, int]] = []
    with path.open("rb") as fh:
        while block := fh.read(CHUNK):
            chunks.append((_cid(0x55, block), len(block)))   # 0x55 = raw

    if len(chunks) == 1:
        return "b" + _b32(chunks[0][0])

    # Multi-chunk: a dag-pb UnixFS file node linking the raw leaves.
    links = b""
    for cid, size in chunks:
        pb_link = (_bytes_field(1, cid)          # Hash
                   + _bytes_field(2, b"")        # Name
                   + _pbfield(3, 0, _uvarint(size)))  # Tsize
        links += _bytes_field(2, pb_link)        # PBNode.Links

    total = sum(s for _, s in chunks)
    unixfs = (_pbfield(1, 0, _uvarint(2))                       # Type = File
              + _pbfield(3, 0, _uvarint(total)))                # filesize
    unixfs += b"".join(_pbfield(4, 0, _uvarint(s)) for _, s in chunks)  # blocksizes
    node = links + _bytes_field(1, unixfs)                      # PBNode.Data
    return "b" + _b32(_cid(0x70, node))                         # 0x70 = dag-pb


def compute_cids(version_dir: Path) -> dict:
    out = {}
    for f in sorted(version_dir.rglob("*")):
        if f.is_file():
            out[str(f.relative_to(version_dir))] = file_cid(f)
    return out


def _pin_filebase(files: dict[str, Path], prefix: str, key: str, secret: str) -> dict:
    """PUT each object under `prefix` in BUCKET; Filebase returns the pinned CID per object."""
    import boto3
    s3 = boto3.client("s3", endpoint_url="https://s3.filebase.com",
                      aws_access_key_id=key, aws_secret_access_key=secret,
                      region_name="us-east-1")
    cids = {}
    for name, path in files.items():
        s3.upload_file(str(path), BUCKET, prefix + name)
        head = s3.head_object(Bucket=BUCKET, Key=prefix + name)
        cids[name] = head.get("Metadata", {}).get("cid")
    return cids


def _manage_ipns(label: str, cid: str, key: str, secret: str) -> str | None:
    """Create the IPNS name on first use, or repoint it at `cid` if it has
    drifted. Returns the resolvable k51... name (Filebase's `network_key`
    field on the record; `label` is only our human-chosen lookup key).
    """
    import requests
    token = base64.b64encode(f"{key}:{secret}".encode()).decode()
    headers = {"Authorization": f"Bearer {token}"}

    r = requests.get(f"{NAMES_API}/{label}", headers=headers, timeout=30)
    if r.status_code == 200:
        record = r.json()
        if record.get("cid") != cid:
            requests.put(f"{NAMES_API}/{label}", headers=headers,
                         json={"cid": cid}, timeout=30).raise_for_status()
        return record.get("network_key")

    r = requests.post(NAMES_API, headers=headers,
                      json={"label": label, "cid": cid, "enabled": True}, timeout=30)
    r.raise_for_status()
    return r.json().get("network_key")


def publish(dry_run: bool = False) -> dict:
    manifest_path = C.DATA / "latest.json"
    manifest = json.loads(manifest_path.read_text())
    version_dir = C.DATA / "v" / manifest["dataset_version"]

    local = compute_cids(version_dir)
    key, secret = os.getenv("FILEBASE_KEY"), os.getenv("FILEBASE_SECRET")
    pinned, ipns, mode = {}, None, "local-cid-only"

    if key and secret and not dry_run:
        files = {str(f.relative_to(version_dir)): f
                 for f in version_dir.rglob("*") if f.is_file()}
        try:
            pinned = _pin_filebase(files, QUERY_TABLE_PREFIX, key, secret)
            mode = "filebase-pinned"
        except Exception as exc:                 # never fail the run over pinning
            print(f"::warning::Filebase pin failed: {type(exc).__name__}: {exc}")

    cids = {**local, **{k: v for k, v in pinned.items() if v}}
    root_cid = cids.get("manifest.json")

    if key and secret and not dry_run and root_cid and mode == "filebase-pinned":
        try:
            ipns = _manage_ipns(IPNS_LABEL, root_cid, key, secret)
        except Exception as exc:                 # never fail the run over IPNS
            print(f"::warning::Filebase IPNS update failed: {type(exc).__name__}: {exc}")

    for name, tbl in manifest["tables"].items():
        parts = [cids.get(f"{name}/{f}") for f in tbl["files"]]
        tbl["cid"] = parts[0] if len(parts) == 1 else None
        tbl["file_cids"] = {f: cids.get(f"{name}/{f}") for f in tbl["files"]}

    manifest["ipfs"] = {
        "mode": mode,
        "root_cid": root_cid,
        "ipns": ipns,
        "buckets": {"open_data": f"{BUCKET}/{OPEN_DATA_PREFIX}",
                    "query_tables": f"{BUCKET}/{QUERY_TABLE_PREFIX}"},
        "file_cids": cids,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2))
    (version_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return {"mode": mode, "files": len(cids), "ipns": ipns,
            "sample": dict(list(cids.items())[:3])}


if __name__ == "__main__":
    print(json.dumps(publish(dry_run="--dry-run" in sys.argv), indent=2))
