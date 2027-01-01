# Comparing with S3

Sends the same requests to our server and to a real S3 bucket, one at a time, and compares the responses. It can find wrong beliefs about S3 that the server and its other tests share.

When the two differ, S3's documentation decides who is right. Every difference counts, except in what is not compared: dates, request ids, the message and resource of an error, and the order of names in a delete result. One more difference is allowed: we send `Content-Range` with a 416, as RFC 9110 recommends, and S3 does not.

## Setup

You need Docker, Python 3.9 or later, and an S3 bucket that is used for nothing else, because the tool deletes objects in it. Put an access key that can only use this bucket in `~/.aws/credentials`, in a profile named `ostore-test`. It needs `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` on the objects, and `s3:ListBucket` on the bucket. Without the last one, S3 answers 403 instead of 404 for an object that does not exist.

## Use

```
tools/compare/run.sh test                                # test the comparison, without S3
tools/compare/run.sh s3 BUCKET REGION                    # random seed, stop at the first difference
tools/compare/run.sh s3 BUCKET REGION --seed 7 --every   # repeat seed 7, and show every difference
```

A seed always gives the same requests. A run stops without a result after 1,000 requests to S3 or 500 MiB downloaded, unless `--max-requests` or `--max-download-mib` says otherwise. It prints an estimate of what it cost. If S3 answers 503 or the connection is lost, the request is tried again up to three times, and each time is printed.

## Cases

1. PUT of new and existing names, with sizes around the edges of 4 KiB blocks
2. GET of objects that exist, were replaced, were deleted or never existed
3. GET with a range
4. GET with a malformed range, several ranges or another unit
5. GET with a range and `If-Range`
6. Delete lists, with missing and repeated names, with and without `Quiet`
7. Delete lists that must be refused
8. Names with special characters and slashes
9. PUT without a signed hash, and in chunks
10. PUT with right and wrong checksums
11. Requests with an unknown key, a wrong secret or an old time
