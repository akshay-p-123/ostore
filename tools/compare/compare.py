"""Sends the same requests to our server and to S3, one at a time, and compares the responses.

See README.md. Only the standard library is used: an S3 library would correct or retry the
malformed requests that this has to send.
"""

import argparse
import base64
import configparser
import dataclasses
import hashlib
import hmac
import http.client
import os
import random
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ElementTree
import zlib
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from xml.sax.saxutils import escape

UPLOADS = {
    "hash": None,  # the SHA-256 of the body
    "unsigned": "UNSIGNED-PAYLOAD",
    "signed chunks": "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
    "signed chunks, trailer": "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
    "unsigned chunks, trailer": "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
}
CHUNK = 64 * 1024  # S3 wants at least 8 KiB, except for the last chunk

NAMES = ["a", "b/c", "with space", "per%cent", "%41", "plus+plus", "amp&ersand", "less<than",
         "ünï/日本", "/leading", "trailing/", "double//slash"]
MISSING = ["missing-1", "missing-2"]  # never written


@dataclass(frozen=True)
class Request:
    case: int  # the number of the case in README.md
    method: str
    key: str | None = None  # nothing for a request to the bucket
    query: str = ""
    headers: tuple[tuple[str, str], ...] = ()
    body: bytes = b""  # the object itself, without chunks
    upload: str = "hash"
    fault: str = ""  # "unknown key", "wrong secret", "old time" or "wrong body hash"
    refused: bool = False  # the generator expects an error. Not compared, only used to order requests

    def __str__(self):
        parts = [f"case {self.case}: {self.method} {self.key!r}{self.query and ' ?' + self.query}"]
        parts += [f"{name}: {value}" for name, value in self.headers]
        if self.method != "GET":
            parts.append(f"{len(self.body)} bytes as {self.upload!r}")
        if self.method == "POST":
            parts.append(repr(self.body[:400]))
        if self.fault:
            parts.append(self.fault)
        return ", ".join(parts)


@dataclass(frozen=True)
class Response:
    status: int
    headers: dict[str, str]  # with names in lower case
    body: bytes


@dataclass(frozen=True)
class Credentials:
    key_id: str
    secret: str = dataclasses.field(repr=False)


@dataclass
class Budget:
    requests: int
    bytes: int  # downloaded
    used_requests: int = 0
    used_bytes: int = 0
    dollars: float = 0.0


@dataclass(frozen=True)
class Difference:
    index: int
    request: Request
    fields: list[str]
    ours: dict
    reference: dict


class LimitReached(Exception):
    pass


class Inconclusive(Exception):
    pass


# Hashes and signatures


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def base64_text(data):
    return base64.b64encode(data).decode()


def crc(data, width, reversed_polynomial):
    ones = (1 << width) - 1
    state = ones
    for byte in data:
        state ^= byte
        for _ in range(8):
            state = (state >> 1) ^ (reversed_polynomial if state & 1 else 0)
    return state ^ ones


CHECKSUMS = ["crc32", "crc32c", "crc64nvme", "sha1", "sha256"]


def checksum(kind, data):
    if kind in ("sha1", "sha256"):
        return base64_text(hashlib.new(kind, data).digest())
    if kind == "crc32":
        return base64_text(zlib.crc32(data).to_bytes(4, "big"))
    if kind == "crc32c":
        return base64_text(crc(data, 32, 0x82F63B78).to_bytes(4, "big"))
    return base64_text(crc(data, 64, 0x9A6C9329AC4BC9B5).to_bytes(8, "big"))


def signing_key(secret, date, region):
    key = ("AWS4" + secret).encode()
    for part in (date, region, "s3", "aws4_request"):
        key = hmac.digest(key, part.encode(), "sha256")
    return key


def sign_text(text, secret, date, region):
    return hmac.new(signing_key(secret, date, region), text.encode(), "sha256").hexdigest()


def signature(method, path, query, headers, secret, region):
    """`headers` are all signed, and have names in lower case. `path` is already encoded."""
    names = sorted(headers)
    canonical = "\n".join([method, path, f"{query}=" if query else "",
                           *(f"{name}:{headers[name]}" for name in names), "",
                           ";".join(names), headers["x-amz-content-sha256"]])
    stamp = headers["x-amz-date"]
    scope = f"{stamp[:8]}/{region}/s3/aws4_request"
    text = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, sha256(canonical.encode())])
    return sign_text(text, secret, stamp[:8], region)


def chunked(body, upload, stamp, first_signature, secret, region):
    """The format is in "Using trailing checksums" and "Signature calculations ... chunked upload"."""
    scope = f"{stamp[:8]}/{region}/s3/aws4_request"
    previous = first_signature

    def sign_next(kind, hashes):
        nonlocal previous
        text = "\n".join([f"AWS4-HMAC-SHA256-{kind}", stamp, scope, previous, hashes])
        previous = sign_text(text, secret, stamp[:8], region)
        return previous

    signed = not upload.startswith("unsigned")
    parts = []
    for start in [*range(0, len(body), CHUNK), len(body)]:
        data = body[start:start + CHUNK]
        line = f"{len(data):x}"
        if signed:
            line += ";chunk-signature=" + sign_next("PAYLOAD", sha256(b"") + "\n" + sha256(data))
        parts += [line.encode(), b"\r\n", data, b"\r\n" if data else b""]
    if upload.endswith("trailer"):
        line = "x-amz-checksum-crc32:" + checksum("crc32", body)
        parts.append(line.encode() + b"\r\n")
        if signed:
            last = sign_next("TRAILER", sha256(line.encode() + b"\n"))
            parts.append(f"x-amz-trailer-signature:{last}\r\n".encode())
    return b"".join(parts) + b"\r\n"


# Sending


class Store:
    def __init__(self, url, bucket, region, credentials, budget=None, retries=0, wait=time.sleep):
        self.url = urllib.parse.urlsplit(url)
        self.bucket = bucket
        self.region = region
        self.credentials = credentials
        self.budget = budget
        self.retries = retries
        self.wait = wait
        secure = self.url.scheme == "https"
        kind = http.client.HTTPSConnection if secure else http.client.HTTPConnection
        self.connection = kind(self.url.hostname, self.url.port, timeout=30)

    def send(self, request):
        """Repeats a request that got 503 or no response, if the store has retries. That is safe,
        because requests go one at a time, and repeating any of them leaves the same objects."""
        for attempt in range(self.retries + 1):
            try:
                response = self.send_once(request)
                if response.status != 503 or self.retries == 0:
                    return response
                problem = "503"
            except (OSError, http.client.HTTPException) as error:
                problem = f"no response ({type(error).__name__}: {error})"
            print(f"{problem} on attempt {attempt + 1}: {request}", file=sys.stderr)
            if attempt < self.retries:
                self.wait(2 ** attempt)
        raise Inconclusive(f"{problem} after {self.retries} retries: {request}")

    def send_once(self, request):
        budget = self.budget
        if budget is None:
            return self.exchange(request)
        if budget.used_requests >= budget.requests or budget.used_bytes >= budget.bytes:
            raise LimitReached(f"after {budget.used_requests} requests and "
                               f"{budget.used_bytes} downloaded bytes")
        budget.used_requests += 1  # before sending, because a failed request can cost money too
        response = self.exchange(request)
        budget.used_bytes += len(response.body)
        # The prices of us-east-1 in AWS's price list on 2027-01-01, without the free allowance.
        budget.dollars += (0.0000004 if request.method == "GET" else 0.000005)
        budget.dollars += len(response.body) / 2**30 * 0.09
        return response

    def encode(self, request):
        """Returns the target, the headers and the bytes of the body."""
        path = "/" + self.bucket
        if request.key is not None:
            path += "/" + urllib.parse.quote(request.key, safe="/-_.~")
        now = datetime.now(timezone.utc)
        if request.fault == "old time":
            now -= timedelta(hours=1)
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
        key_id, secret = self.credentials.key_id, self.credentials.secret
        if request.fault == "unknown key":
            key_id = "AKIAIOSFODNN7EXAMPLE"  # from AWS's documentation
        if request.fault == "wrong secret":
            secret += "x"

        headers = {"host": self.url.netloc, "x-amz-date": stamp, **dict(request.headers)}
        hashed = request.body + b"x" if request.fault == "wrong body hash" else request.body
        headers["x-amz-content-sha256"] = UPLOADS[request.upload] or sha256(hashed)
        in_chunks = "chunks" in request.upload
        if in_chunks:
            headers["content-encoding"] = "aws-chunked"
            headers["x-amz-decoded-content-length"] = str(len(request.body))
        if request.upload.endswith("trailer"):
            headers["x-amz-trailer"] = "x-amz-checksum-crc32"
        sign = signature(request.method, path, request.query, headers, secret, self.region)
        names = ";".join(sorted(headers))
        headers["authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={key_id}/{stamp[:8]}/{self.region}/s3/aws4_request,"
            f"SignedHeaders={names},Signature={sign}")
        body = request.body
        if in_chunks:
            body = chunked(body, request.upload, stamp, sign, secret, self.region)
        if request.method != "GET":
            headers["content-length"] = str(len(body))
        return path + (f"?{request.query}" if request.query else ""), headers, body

    def exchange(self, request):
        """Uses one connection for all requests, and opens a new one if the store closed it."""
        target, headers, body = self.encode(request)
        connection = self.connection
        try:
            connection.putrequest(request.method, target, skip_host=True, skip_accept_encoding=True)
            for name, value in headers.items():
                connection.putheader(name, value)
            try:
                connection.endheaders(body or None)
            except (BrokenPipeError, ConnectionResetError):
                if not body:
                    raise
                # The store can refuse a request before it has read all of the body.
            response = connection.getresponse()
            return Response(response.status, {k.lower(): v for k, v in response.getheaders()},
                            response.read())
        except (OSError, http.client.HTTPException):
            connection.close()
            raise


# Generating


def delete_request(case, keys, quiet=False, refused=False):
    entries = "".join(f"<Object><Key>{escape(key)}</Key></Object>" for key in keys)
    quiet_element = "<Quiet>true</Quiet>" if quiet else ""
    return delete_body(case, '<Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                             f"{quiet_element}{entries}</Delete>", refused)


def delete_body(case, xml, refused=False):
    body = xml.encode()
    md5 = base64_text(hashlib.md5(body).digest())
    return Request(case, "POST", query="delete", headers=(("content-md5", md5),), body=body,
                   refused=refused)


def etag(data):
    return f'"{hashlib.md5(data).hexdigest()}"'


def good_range(rng, size):
    first = rng.randrange(size) if size else 0
    last = rng.randrange(first, size) if size else 0
    return rng.choice([f"{first}-{last}", f"{first}-", "4090-4100", f"{first}-{size + 100}",
                       f"{size}-", f"{size + 5}-{size + 9}", "-1", f"-{max(size, 1)}",
                       f"-{size + 10}", "-0", "0-0"])


BAD_RANGES = ["bytes=5-2", "bytes=abc", "bytes=", "bytes=-", "bytes 0-5", "items=0-5",
              "bytes=0-1,3-4"]


def generate(seed, steps):
    """The requests depend only on the arguments. The last ones read every name that was used."""
    rng = random.Random(seed)
    names = rng.sample(NAMES, 6)  # few, so that requests often meet an object that changed
    objects = {}  # what each name should hold
    old = {}  # the ETag each name had before
    requests = []

    def data(largest=None):
        sizes = [0, 1, 4095, 4096, 4097, 8191, 8192, 8193, 100_000, 3 * 2**20]
        size = rng.choices(sizes, [3, 3, 3, 3, 3, 3, 3, 3, 3, 1])[0]
        return rng.randbytes(min(size, largest) if largest else size)

    def put(case, key, body, **options):
        requests.append(Request(case, "PUT", key, body=body, **options))
        if options.get("refused"):
            requests.append(Request(case, "GET", key))
            return
        if key in objects:
            old[key] = etag(objects[key])
        objects[key] = body

    def remove(case, keys, quiet):
        requests.append(delete_request(case, keys, quiet))
        for key in keys:
            if key in objects:
                old[key] = etag(objects.pop(key))

    for _ in range(steps):
        kind = rng.choices(["put", "get", "range", "bad range", "if-range", "delete", "bad delete",
                            "checksum", "identity"], [30, 18, 20, 6, 7, 7, 3, 8, 5])[0]
        key = rng.choice(names)
        held = objects.get(key)
        if kind == "put":
            upload = rng.choice(list(UPLOADS))
            special = not key.replace("/", "").isalnum() or "//" in f"/{key}/"
            put(9 if upload != "hash" else 8 if special else 1, key, data(), upload=upload)
        elif kind == "get":
            requests.append(Request(2, "GET", rng.choice([*names, *MISSING])))
        elif kind == "range":
            value = "bytes=" + good_range(rng, len(held) if held is not None else 4096)
            requests.append(Request(3, "GET", key, headers=(("range", value),)))
        elif kind == "bad range":
            requests.append(Request(4, "GET", key, headers=(("range", rng.choice(BAD_RANGES)),)))
        elif kind == "if-range":
            current = etag(held if held is not None else b"")
            condition = rng.choice([current, old.get(key, etag(b"never stored")), current.strip('"')])
            value = "bytes=" + good_range(rng, len(held) if held is not None else 4096)
            requests.append(Request(5, "GET", key, headers=(("range", value),
                                                            ("if-range", condition))))
        elif kind == "delete":
            keys = rng.sample(names, rng.randint(1, 3)) + rng.sample(MISSING, rng.randint(0, 1))
            if rng.random() < 0.4:
                keys.append(keys[0])
            remove(6, keys, quiet=rng.random() < 0.4)
        elif kind == "bad delete":
            requests.append(rng.choice([
                delete_body(7, "<Delete><Object><Key>a</Key>", refused=True),
                delete_request(7, [], refused=True),
                delete_request(7, [f"missing-{i}" for i in range(1001)], refused=True)]))
        elif kind == "checksum":
            body = data(largest=8193)
            wrong = rng.random() < 0.5
            claimed = body + b"x" if wrong else body
            name = rng.choice(["md5", "body hash", *CHECKSUMS])
            if name == "body hash":
                put(10, key, body, fault="wrong body hash", refused=True)
                continue
            header = (("content-md5", base64_text(hashlib.md5(claimed).digest())) if name == "md5"
                      else (f"x-amz-checksum-{name}", checksum(name, claimed)))
            put(10, key, body, headers=(header,), refused=wrong)
        else:
            fault = rng.choice(["unknown key", "wrong secret", "old time"])
            if rng.random() < 0.5:
                requests.append(Request(11, "GET", key, fault=fault, refused=True))
            else:
                put(11, key, b"not allowed", fault=fault, refused=True)
    return requests + [Request(2, "GET", key) for key in names]


# Comparing


def local_name(element):
    return element.tag.rpartition("}")[2]


def child(element, name):
    return next((c.text or "" for c in element if local_name(c) == name), None)


def parse(body):
    try:
        return ElementTree.fromstring(body)
    except ElementTree.ParseError:
        return None


def compared_parts(request, response):
    """Everything that must be the same in both responses. Nothing else is looked at."""
    parts = {"status": response.status}
    if response.status >= 300:
        root = parse(response.body)
        parts["code"] = None if root is None else child(root, "Code")
        parts["content-range"] = response.headers.get("content-range")
    elif request.method == "POST":
        root = parse(response.body)
        entries = [] if root is None else list(root)
        parts["root"] = None if root is None else local_name(root)
        # In any order. A name that is listed twice must be listed twice by both.
        parts["deleted"] = sorted(child(e, "Key") or "" for e in entries
                                  if local_name(e) == "Deleted")
        parts["errors"] = sorted((child(e, "Key") or "", child(e, "Code") or "") for e in entries
                                 if local_name(e) == "Error")
    else:
        for name in ("etag", "content-length", "content-range"):
            parts[name] = response.headers.get(name)
        parts["body"] = response.body
    return parts


def run(requests, ours, reference, every=False):
    """Stops at the first difference, unless `every` is set."""
    differences = []
    for index, request in enumerate(requests):
        mine = compared_parts(request, ours.send(request))
        theirs = compared_parts(request, reference.send(request))
        if theirs["status"] == 416 and theirs["content-range"] is None:
            # S3 leaves it out. We send it, as RFC 9110 recommends in section 15.5.17.
            theirs["content-range"] = mine.get("content-range")
        fields = [name for name in {**mine, **theirs} if mine.get(name) != theirs.get(name)]
        if fields:
            differences.append(Difference(index, request, fields, mine, theirs))
            if not every:
                break
    return differences


def clean(store):
    """Deletes the names that the generator can write, and nothing else."""
    response = store.send(delete_request(0, NAMES, quiet=True))
    root = parse(response.body)
    if response.status != 200 or root is None or len(root):
        raise Inconclusive(f"cannot empty the store: {response.status} {response.body[:500]!r}")


def shown(value):
    if isinstance(value, bytes) and len(value) > 60:
        return f"{len(value)} bytes, SHA-256 {sha256(value)[:16]}"
    return repr(value)


def report(seed, requests, differences, every):
    for difference in differences:
        print(f"\nseed {seed}, request {difference.index}: {difference.request}")
        for name in difference.fields:
            print(f"  {name}: ours {shown(difference.ours.get(name))}, "
                  f"S3 {shown(difference.reference.get(name))}")
    if differences and not every:
        print("\nrequests before it:")
        for index in range(differences[0].index):
            print(f"  {index}: {requests[index]}")


def credentials_from_profile(name):
    path = os.path.expanduser("~/.aws/credentials")
    profiles = configparser.RawConfigParser()
    profiles.read(path)
    if not profiles.has_section(name):
        sys.exit(f"{path} has no profile {name}")
    return Credentials(profiles[name]["aws_access_key_id"], profiles[name]["aws_secret_access_key"])


def main():
    parser = argparse.ArgumentParser(description="Compares our server with S3.")
    parser.add_argument("bucket", help="an S3 bucket that is used for nothing else")
    parser.add_argument("region")
    parser.add_argument("--seed", type=int, default=random.randrange(10**6))
    parser.add_argument("--steps", type=int, default=300)
    parser.add_argument("--every", action="store_true", help="do not stop at the first difference")
    parser.add_argument("--max-requests", type=int, default=1000)
    parser.add_argument("--max-download-mib", type=int, default=500)
    options = parser.parse_args()

    ours = Store(f"http://127.0.0.1:{os.environ['OSTORE_PORT_A']}", options.bucket, options.region,
                 Credentials(os.environ["OSTORE_ACCESS_KEY_ID"],
                             os.environ["OSTORE_SECRET_ACCESS_KEY"]))
    budget = Budget(options.max_requests, options.max_download_mib * 2**20)
    s3 = Store(f"https://s3.{options.region}.amazonaws.com", options.bucket, options.region,
               credentials_from_profile("ostore-test"), budget=budget, retries=3)
    requests = generate(options.seed, options.steps)
    print(f"seed {options.seed}, {len(requests)} requests")
    differences = []
    try:
        clean(ours)
        clean(s3)
        differences = run(requests, ours, s3, options.every)
        clean(s3)
    except (LimitReached, Inconclusive) as problem:
        sys.exit(f"stopped without a result: {type(problem).__name__}: {problem}")
    finally:
        print(f"S3: {budget.used_requests} requests, {budget.used_bytes / 2**20:.1f} MiB "
              f"downloaded, about ${budget.dollars:.4f}")
    report(options.seed, requests, differences, options.every)
    print(f"\n{len(differences)} differences" + ("" if options.every else " (stops at the first)"))
    sys.exit(1 if differences else 0)


if __name__ == "__main__":
    main()
