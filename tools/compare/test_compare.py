"""Tests of the comparison itself. Run them with tools/compare/run.sh test, which starts the servers."""

import dataclasses
import os
import socket
import struct
import threading
import unittest

import compare
from compare import Budget, Credentials, Request, Response, Store

STEPS = 300


def local_store(variable, **options):
    key = Credentials(os.environ["OSTORE_ACCESS_KEY_ID"], os.environ["OSTORE_SECRET_ACCESS_KEY"])
    return Store(f"http://127.0.0.1:{os.environ[variable]}", "bucket", "us-east-2", key, **options)


class Damaged:
    """Passes requests on to a store, and changes its responses."""

    def __init__(self, store, change):
        self.store = store
        self.change = change

    def send(self, request):
        return self.change(request, self.store.send(request))


class Canned:
    """Answers with the given statuses in turn, without a network."""

    def __init__(self, *statuses):
        self.statuses = list(statuses)

    def __call__(self, request):
        status = self.statuses.pop(0)
        if isinstance(status, Exception):
            raise status
        return Response(status, {}, b"")


class Listener:
    """Accepts connections, and for each answers as many requests as the next number says. Then it
    resets the connection."""

    def __init__(self, *answers):
        self.socket = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.socket.getsockname()[1]}"
        threading.Thread(target=self.serve, args=(answers,), daemon=True).start()

    def serve(self, answers):
        for count in answers:
            connection, _ = self.socket.accept()
            for _ in range(count):
                connection.recv(65536)
                connection.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            connection.recv(65536)
            connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            connection.close()


class Signing(unittest.TestCase):
    def test_example_from_the_s3_documentation(self):
        # "GET Object" in https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
        signature = compare.signature(
            "GET", "/test.txt", "",
            {"host": "examplebucket.s3.amazonaws.com", "range": "bytes=0-9",
             "x-amz-content-sha256": compare.sha256(b""), "x-amz-date": "20130524T000000Z"},
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1")
        self.assertEqual(signature, "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41")

    def test_checksums_of_the_standard_check_text(self):
        # The published check values of these CRCs, for the text "123456789".
        for kind, want in [("crc32", 0xCBF43926), ("crc32c", 0xE3069283),
                           ("crc64nvme", 0xAE8B14860A799888)]:
            size = 8 if kind == "crc64nvme" else 4
            self.assertEqual(compare.checksum(kind, b"123456789"),
                             compare.base64_text(want.to_bytes(size, "big")), kind)


class Generating(unittest.TestCase):
    def test_same_seed_gives_the_same_requests(self):
        self.assertEqual(compare.generate(7, STEPS), compare.generate(7, STEPS))
        self.assertNotEqual(compare.generate(7, STEPS), compare.generate(8, STEPS))

    def test_every_case_and_upload_format_is_used(self):
        requests = [r for seed in range(3) for r in compare.generate(seed, STEPS)]
        self.assertEqual({r.case for r in requests}, set(range(1, 12)))
        self.assertEqual({r.upload for r in requests if r.method == "PUT"}, set(compare.UPLOADS))

    def test_refused_upload_is_followed_by_a_get_of_the_same_name(self):
        requests = compare.generate(1, STEPS)
        refused = [i for i, r in enumerate(requests) if r.case == 10 and r.refused]
        self.assertTrue(refused)
        for i in refused:
            self.assertEqual((requests[i + 1].method, requests[i + 1].key), ("GET", requests[i].key))


class Limits(unittest.TestCase):
    def store(self, budget, *statuses):
        store = Store("http://unused", "bucket", "us-east-2", Credentials("id", "secret"),
                      budget=budget, retries=2, wait=lambda seconds: None)
        store.exchange = Canned(*statuses)
        return store

    def test_requests_stop_at_the_limit(self):
        store = self.store(Budget(requests=2, bytes=100), 200, 200, 200)
        store.send(Request(2, "GET", "a"))
        store.send(Request(2, "GET", "a"))
        with self.assertRaises(compare.LimitReached):
            store.send(Request(2, "GET", "a"))

    def test_downloads_stop_at_the_limit(self):
        store = self.store(Budget(requests=10, bytes=100))
        store.exchange = lambda request: Response(200, {}, b"x" * 100)
        store.send(Request(2, "GET", "a"))
        with self.assertRaises(compare.LimitReached):
            store.send(Request(2, "GET", "a"))

    def test_503_is_retried_and_counted(self):
        budget = Budget(requests=10, bytes=100)
        self.assertEqual(self.store(budget, 503, 503, 200).send(Request(2, "GET", "a")).status, 200)
        self.assertEqual(budget.used_requests, 3)

    def test_503_every_time_is_not_a_result(self):
        with self.assertRaises(compare.Inconclusive):
            self.store(Budget(requests=10, bytes=100), 503, 503, 503).send(Request(2, "GET", "a"))

    def test_lost_connection_is_retried_and_counted(self):
        budget = Budget(requests=10, bytes=100)
        store = self.store(budget, ConnectionResetError(), 200)
        self.assertEqual(store.send(Request(2, "GET", "a")).status, 200)
        self.assertEqual(budget.used_requests, 2)

    def test_lost_connection_every_time_is_not_a_result(self):
        with self.assertRaises(compare.Inconclusive):
            self.store(Budget(requests=10, bytes=100), *[ConnectionResetError()] * 3).send(
                Request(2, "GET", "a"))


class Connecting(unittest.TestCase):
    def store(self, listener, retries):
        return Store(listener.url, "bucket", "us-east-2", Credentials("id", "secret"),
                     retries=retries, wait=lambda seconds: None)

    def test_connection_is_reused_and_replaced_when_lost(self):
        store = self.store(Listener(2, 1), retries=1)
        for _ in range(3):
            self.assertEqual(store.send(Request(2, "GET", "a")).body, b"ok")

    def test_lost_connection_to_our_server_is_not_hidden(self):
        with self.assertRaises(compare.Inconclusive):
            self.store(Listener(0, 1), retries=0).send(Request(2, "GET", "a"))


class Comparing(unittest.TestCase):
    def setUp(self):
        self.ours = local_store("OSTORE_PORT_A")
        self.reference = local_store("OSTORE_PORT_B")
        for store in (self.ours, self.reference):
            compare.clean(store)

    def differences(self, change=None, seed=1):
        ours = Damaged(self.ours, change) if change else self.ours
        return compare.run(compare.generate(seed, STEPS), ours, self.reference)

    def test_two_copies_of_our_server_agree(self):
        for seed in range(1, 4):
            for store in (self.ours, self.reference):
                compare.clean(store)
            self.assertEqual(self.differences(seed=seed), [], f"seed {seed}")

    def test_range_one_byte_short_is_noticed(self):
        def change(request, response):
            if response.status != 206:
                return response
            return dataclasses.replace(response, body=response.body[:-1])

        [difference] = self.differences(change)
        self.assertEqual(difference.fields, ["body"])

    def test_old_version_after_a_replace_is_noticed(self):
        versions = {}

        def change(request, response):
            if request.method == "PUT" and response.status == 200:
                versions.setdefault(request.key, []).append(request.body)
            old = versions.get(request.key, [])[-2:-1]
            if request.method == "GET" and response.status == 200 and old:
                return dataclasses.replace(response, body=old[0])
            return response

        [difference] = self.differences(change)
        self.assertEqual(difference.fields, ["body"])

    def test_content_range_of_a_416_may_be_missing_from_s3_only(self):
        def without(request, response):
            headers = {k: v for k, v in response.headers.items() if k != "content-range"}
            return dataclasses.replace(response, headers=headers) if response.status == 416 else response

        def wrong(request, response):
            headers = {**response.headers, "content-range": "bytes */1234567"}
            return dataclasses.replace(response, headers=headers) if response.status == 416 else response

        requests = [Request(3, "GET", "a", headers=(("range", "bytes=9-"),))]
        for store in (self.ours, self.reference):
            store.send(Request(1, "PUT", "a", body=b"hello"))
        self.assertEqual(compare.run(requests, self.ours, Damaged(self.reference, without)), [])
        for ours, reference in [(Damaged(self.ours, without), self.reference),
                                (self.ours, Damaged(self.reference, wrong))]:
            [difference] = compare.run(requests, ours, reference)
            self.assertEqual(difference.fields, ["content-range"])

    def test_wrong_etag_is_noticed(self):
        def change(request, response):
            return dataclasses.replace(response, headers={**response.headers, "etag": '"0"'})

        [difference] = self.differences(change)
        self.assertEqual(difference.fields, ["etag"])

    def test_wrong_error_code_is_noticed(self):
        def change(request, response):
            return dataclasses.replace(response,
                                       body=response.body.replace(b"NoSuchKey", b"NoSuchBucket"))

        [difference] = self.differences(change)
        self.assertEqual(difference.fields, ["code"])

    def test_missing_name_in_a_delete_result_is_noticed(self):
        def change(request, response):
            return dataclasses.replace(response, body=response.body.replace(b"<Deleted>", b"<Gone>")
                                       .replace(b"</Deleted>", b"</Gone>"))

        [difference] = self.differences(change)
        self.assertEqual(difference.fields, ["deleted"])


if __name__ == "__main__":
    unittest.main()
