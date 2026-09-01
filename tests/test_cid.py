"""CID structural tests.

Verified against the spec rather than a memorised example CID: the single-chunk
path must reproduce CIDv1/raw/sha2-256 exactly, which is checkable from first
principles. The multi-chunk dag-pb path is checked for structure and stability;
its bytes are confirmed end-to-end when Filebase pins and the gateway resolves.
"""
import base64
import hashlib
import tempfile
from pathlib import Path

from pipeline.publish.ipfs import CHUNK, file_cid


def _decode(cid: str) -> bytes:
    body = cid[1:]
    return base64.b32decode(body.upper() + "=" * (-len(body) % 8))


def test_single_chunk_is_cidv1_raw_sha256():
    p = Path(tempfile.mkdtemp()) / "a.txt"
    payload = b"hello world\n"
    p.write_bytes(payload)
    raw = _decode(file_cid(p))
    assert raw[0] == 0x01, "CID version must be 1"
    assert raw[1] == 0x55, "codec must be raw (0x55) for a single chunk"
    assert raw[2] == 0x12 and raw[3] == 32, "multihash must be sha2-256/32"
    assert raw[4:].hex() == hashlib.sha256(payload).hexdigest()


def test_multi_chunk_is_dagpb():
    p = Path(tempfile.mkdtemp()) / "big.bin"
    p.write_bytes(b"x" * (CHUNK * 2 + 17))
    raw = _decode(file_cid(p))
    assert raw[0] == 0x01
    assert raw[1] == 0x70, "codec must be dag-pb (0x70) once the file spans chunks"


def test_cid_is_deterministic_and_content_addressed():
    d = Path(tempfile.mkdtemp())
    (d / "one").write_bytes(b"same"); (d / "two").write_bytes(b"same")
    (d / "three").write_bytes(b"different")
    assert file_cid(d / "one") == file_cid(d / "two")
    assert file_cid(d / "one") != file_cid(d / "three")


def test_chunk_boundary_switches_codec():
    d = Path(tempfile.mkdtemp())
    (d / "at").write_bytes(b"y" * CHUNK)
    (d / "over").write_bytes(b"y" * (CHUNK + 1))
    assert _decode(file_cid(d / "at"))[1] == 0x55
    assert _decode(file_cid(d / "over"))[1] == 0x70
