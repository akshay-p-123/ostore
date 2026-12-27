import unittest

from check_acks import acknowledged, compare
from record import NOTABLE, operation, payload_kind, split_path
from summarize import percentile, summarize


def row(t, op, key="k", client="a", **over):
    base = dict(t=t, ms=100, client=client, op=op, key=key, range=None, status=200, req_bytes=0,
                object_bytes=None, resp_bytes=0, headers=[], attempt=1, error=None)
    return {**base, **over}


class Naming(unittest.TestCase):
    def test_operations(self):
        cases = [
            ("PUT", "/b/k", (), "PutObject"),
            ("PUT", "/b/k?x-id=PutObject", (), "PutObject"),
            ("PUT", "/b/k", ("x-amz-copy-source",), "CopyObject"),
            ("PUT", "/b/k?partNumber=1&uploadId=u", (), "UploadPart"),
            ("PUT", "/b/k?partNumber=1&uploadId=u", ("x-amz-copy-source",), "UploadPartCopy"),
            ("POST", "/b/k?uploads", (), "CreateMultipartUpload"),
            ("POST", "/b/k?uploadId=u", (), "CompleteMultipartUpload"),
            ("DELETE", "/b/k?uploadId=u", (), "AbortMultipartUpload"),
            ("GET", "/b/a/deep/key", (), "GetObject"),
            ("HEAD", "/b/k", (), "HeadObject"),
            ("DELETE", "/b/k", (), "DeleteObject"),
            ("POST", "/b?delete", (), "DeleteObjects"),
            ("POST", "/b/?delete=", (), "DeleteObjects"),
            ("GET", "/b?list-type=2&prefix=x", (), "ListObjectsV2"),
            ("GET", "/b?prefix=x", (), "ListObjects"),
            ("HEAD", "/b", (), "HeadBucket"),
        ]
        for method, path, headers, want in cases:
            self.assertEqual(operation(method, path, set(headers)), want, path)

    def test_unknown_requests_are_flagged(self):
        self.assertTrue(operation("PUT", "/b/k?tagging", set()).startswith("OTHER"))
        self.assertTrue(operation("GET", "/b?versioning", set()).startswith("OTHER"))

    def test_keys_are_decoded(self):
        self.assertEqual(split_path("/b/a%2Fb/c")[:2], ("b", "a/b/c"))

    def test_credentials_are_never_notable(self):
        for name in ("authorization", "x-amz-security-token", "x-amz-content-sha256", "cookie"):
            self.assertIsNone(NOTABLE.match(name))
        self.assertIsNotNone(NOTABLE.match("if-none-match"))

    def test_only_payload_keywords_are_kept(self):
        keyword = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
        self.assertEqual(payload_kind(keyword), keyword)
        self.assertIsNone(payload_kind("e3b0c44298fc1c149afbf4c8996fb924"))
        self.assertIsNone(payload_kind(None))


class Acks(unittest.TestCase):
    def test_reads_producer_output(self):
        lines = ['[log] noise\n', '{"name":"producer_send_success","value":"1"}\n',
                 '{"name":"producer_send_error","value":"2"}\n', '{"name":"tool_data","sent":2}\n']
        self.assertEqual(acknowledged(lines), (["1"], 1))

    def test_finds_missing_and_duplicates(self):
        result = compare(["1", "2", "3"], ["1", "1", "3", "9"])
        self.assertEqual(result, {"missing": ["2"], "duplicated": 1, "unacknowledged_but_read": 1})


class Summary(unittest.TestCase):
    def test_percentile_is_nearest_rank(self):
        self.assertEqual(percentile([4, 1, 3, 2], 50), 2)
        self.assertEqual(percentile([4, 1, 3, 2], 99), 4)
        self.assertEqual(percentile([7], 50), 7)

    def test_figures(self):
        rows = [
            row(0.0, "PutObject", "x", object_bytes=1000),
            row(0.25, "PutObject", "y", object_bytes=3000),
            row(0.3, "PutObject", "z", client="b", object_bytes=500),
            row(0.5, "PutObject", "w", status=500, object_bytes=9999),
            row(1.1, "GetObject", "x", range="bytes=0-16777215", resp_bytes=1000),
            row(2.0, "GetObject", "y", range="bytes=0-99", resp_bytes=100, attempt=2),
            row(3.0, "DeleteObjects", "", deleted_keys=["x", "y"]),
            row(4.0, "DeleteObjects", "", status=503, deleted_keys=["z"]),
        ]
        s = summarize(rows)
        self.assertEqual(s["bytes_in"], 4500)
        self.assertEqual(s["bytes_out"], 1100)
        self.assertEqual(s["put_intervals"], {"a": [0.25]})
        self.assertEqual(s["asked"], [16777216, 100])
        self.assertEqual(s["whole_object"], 1)
        self.assertAlmostEqual(s["ages"][0], 1.0)
        self.assertEqual((s["deleted"], s["retries"]), (2, 1))
        self.assertEqual(s["status"], {("PutObject", 500): 1, ("DeleteObjects", 503): 1})

    def test_age_uses_the_longer_trace(self):
        old = [row(0.0, "PutObject", "x", object_bytes=10)]
        read = [row(60.1, "GetObject", "x", resp_bytes=10)]
        self.assertEqual(summarize(read)["undated"], 1)
        self.assertAlmostEqual(summarize(read, old)["ages"][0], 60.0)


if __name__ == "__main__":
    unittest.main()
