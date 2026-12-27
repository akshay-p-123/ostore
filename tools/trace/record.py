"""mitmproxy addon: write one JSON line per S3 request. Never writes credentials or signatures.

mitmproxy itself is not imported, so the tests can load this file without it.
"""
import json
import os
import re
from urllib.parse import parse_qsl, unquote, urlsplit

# Headers whose presence matters for deciding which S3 features to support.
NOTABLE = re.compile(
    r"^(if-.*|content-md5|x-amz-checksum-.*|x-amz-sdk-checksum-algorithm|x-amz-trailer"
    r"|x-amz-copy-source.*|x-amz-server-side-encryption.*|x-amz-tagging|x-amz-storage-class"
    r"|x-amz-acl|x-amz-meta-.*|expect|content-encoding)$"
)


def split_path(path):
    """Return (bucket, key, query dict) for a path-style URL."""
    parts = urlsplit(path)
    bucket, _, key = parts.path.lstrip("/").partition("/")
    return unquote(bucket), unquote(key), dict(parse_qsl(parts.query, keep_blank_values=True))


def operation(method, path, header_names):
    """Name the S3 operation from the method, URL and header names (lower case)."""
    _, key, q = split_path(path)
    copy = "x-amz-copy-source" in header_names
    if key:
        if method == "PUT" and "partNumber" in q:
            return "UploadPartCopy" if copy else "UploadPart"
        if method == "POST" and "uploads" in q:
            return "CreateMultipartUpload"
        if method == "POST" and "uploadId" in q:
            return "CompleteMultipartUpload"
        if method == "DELETE" and "uploadId" in q:
            return "AbortMultipartUpload"
        if method == "GET" and "uploadId" in q:
            return "ListParts"
        if method == "PUT" and not set(q) - {"x-id"}:
            return "CopyObject" if copy else "PutObject"
        if not set(q) - {"x-id", "versionId"}:
            known = {"GET": "GetObject", "HEAD": "HeadObject", "DELETE": "DeleteObject"}
            if method in known:
                return known[method]
    else:
        if method == "POST" and "delete" in q:
            return "DeleteObjects"
        if method == "GET" and q.get("list-type") == "2":
            return "ListObjectsV2"
        if method == "GET" and "uploads" in q:
            return "ListMultipartUploads"
        if method == "HEAD":
            return "HeadBucket"
        if method == "GET" and not set(q) - {"prefix", "delimiter", "marker", "max-keys", "encoding-type"}:
            return "ListObjects"
    # Unknown requests must stand out in the summary, not be guessed at.
    return "OTHER " + method + (" key" if key else " bucket") + " ?" + ",".join(sorted(q))


def payload_kind(value):
    """Return x-amz-content-sha256 only when it is a fixed keyword, never an actual hash."""
    return value if value and (value.startswith("STREAMING-") or value == "UNSIGNED-PAYLOAD") else None


def to_int(text):
    return int(text) if text and text.isdigit() else None


class Recorder:
    def __init__(self):
        self.out = None

    def load(self, loader):
        self.out = open(os.environ["TRACE_FILE"], "a", buffering=1)

    def requestheaders(self, flow):
        flow.metadata["in"] = 0
        flow.metadata["out"] = 0
        # DeleteObjects bodies are small and hold the keys, so let mitmproxy buffer those.
        if operation(flow.request.method, flow.request.path, set()) != "DeleteObjects":
            flow.request.stream = self._counter(flow, "in")

    def responseheaders(self, flow):
        flow.response.stream = self._counter(flow, "out")

    @staticmethod
    def _counter(flow, name):
        def count(chunk):
            flow.metadata[name] += len(chunk)
            return chunk
        return count

    def response(self, flow):
        self._write(flow, None)

    def error(self, flow):
        self._write(flow, str(flow.error))

    def _write(self, flow, error):
        req, resp = flow.request, flow.response
        names = {n.lower() for n in req.headers}
        op = operation(req.method, req.path, names)
        bucket, key, query = split_path(req.path)
        attempt = re.search(r"attempt=(\d+)", req.headers.get("amz-sdk-request", ""))
        row = {
            "t": req.timestamp_start,
            "ms": None,
            "client": flow.client_conn.peername[0],
            "op": op,
            "bucket": bucket,
            "key": key,
            "query": sorted(query),
            "range": req.headers.get("range"),
            "status": resp.status_code if resp else None,
            "req_bytes": flow.metadata.get("in", 0),
            # With aws-chunked encoding the wire carries framing, so keep the real size too.
            "object_bytes": to_int(req.headers.get("x-amz-decoded-content-length")
                                   or req.headers.get("content-length")),
            "resp_bytes": flow.metadata.get("out", 0),
            "headers": sorted(n for n in names if NOTABLE.match(n)),
            "encoding": req.headers.get("content-encoding"),
            "payload": payload_kind(req.headers.get("x-amz-content-sha256")),
            "attempt": int(attempt.group(1)) if attempt else None,
            "error": error,
        }
        if resp and resp.timestamp_end:
            row["ms"] = round((resp.timestamp_end - req.timestamp_start) * 1000, 3)
        if op == "DeleteObjects":
            body = req.raw_content or b""
            row["req_bytes"] = len(body)
            row["deleted_keys"] = re.findall(r"<Key>(.*?)</Key>", body.decode("utf-8", "replace"))
        self.out.write(json.dumps(row) + "\n")


addons = [Recorder()]
