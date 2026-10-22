# SeaweedFS 4.48 S3 compatibility (ADR-0008 spike)

Run on: 2026-10-22, AWS SDK for Java 2.57.2, AWS SDK for Go v2 (service/s3 v1.114.4).

| Flow | Used by | Java | Go |
|---|---|---|---|
| Pre-signed PUT with Content-Type | Client upload (Video) | ✅ | ✅ |
| Pre-signed GET | Diagnostics / tools | ✅ | ✅ |
| Multipart with pre-signed parts + complete | Large uploads (Video) | ✅ | ✅ |
| Abort multipart, not listed afterwards | Orphan sweeper (ADR-0007) | ✅ | ✅ |
| HEAD missing object → 404 | Complete-upload check (Video) | ✅ | ✅ |
| Unsigned request → 403 | Auth is enforced | ✅ | ✅ |

Required client settings: path-style addressing; checksum calculation and validation `WHEN_REQUIRED`.

## Checks beyond the basic flows

* Multipart: the downloaded object bytes equal part1 + part2 (not just a successful complete and correct length).
* Abort: the upload is listed before the abort, absent after it, and completing after the abort fails.

## Scope and caveats

* Only the `uploads` bucket was exercised; the `media` bucket uses the same gateway and configuration.
* Pre-signed requests used the SDK presigner defaults.
* S3 clients used checksum `WHEN_REQUIRED`; the SDKs' default CRC checksums were not tested.

Conclusion: SeaweedFS is suitable for phase 1.
