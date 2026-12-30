---
paths:
  - "crates/rs-api/src/chunk_direct*.rs"
  - "crates/rs-delivery/src/api_chunks*.rs"
  - "crates/rs-delivery/src/disk_cache/missing.rs"
  - "crates/rs-endpoint/src/sent_files*.rs"
  - "crates/rs-endpoint/src/upload_fault.rs"
---

# The second way for a chunk (#459)

The storage can stop answering for ONE key, for the upload and for the reading, while
every other key passes. On 31.12.2026 chunk 141 was confirmed 68 s late and given out
only 2 min 14 s after that; every output stood. Asking the same key again, on a new
connection too, does not help.

- **Who does what.** The server names a chunk after 5 s without it
  (`GET /api/chunks/missing`, only chunks an output still needs). The streaming computer
  asks every 2 s and sends the file (`PUT /api/chunks/{id}`). The server never calls the
  streaming computer: that one sits behind NAT.
- **Never while the line is down.** A chunk goes out directly only when it or a LATER chunk
  of the event was uploaded at least 3 s ago (`chunk_the_storage_had`). In an outage of the
  line nothing later got through either, and a second copy would slow the drain down.
- **Not covered:** the whole storage down for uploads. Nothing gets through, so nothing is
  sent directly.
- **Uploaded chunks stay 5 min** in `chunks/sent/` (0.7 GB at 19 Mbit/s), counted from the
  upload. A file in `chunks/` itself is the only copy there is: never sweep that folder.
- **A handed-over chunk beats its hanging fetch.** The fetch may end with an error minutes
  later; `Slot::fail` then leaves an `Available` slot alone, and `wait_fetch` looks at the
  registry before it waits.
- **Where to look:** audit rows `chunk_sent_directly` (`uploaded` = the storage had
  confirmed the chunk). Test hook: `POST /api/v1/_test/s3-hold-next` on the box itself.
