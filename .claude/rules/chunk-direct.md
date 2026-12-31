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
- **Never while the line is down or slow.** The line carries every chunk already once. So a
  chunk goes out directly only 5 s after its upload ended, or, while its upload hangs, after 3
  LATER chunks of the event passed it (`chunk_the_storage_had`; uploads run side by side, one or
  two overtake it on a slow line too). When OBS stops, no later chunks come: then ONE is enough
  for an upload that has hung for 20 s, and a chunk the storage refused for good goes at once.
  After a failed send the chunk rests 5 s, 10 s, ... 80 s.
  The server's list alone proves nothing: it may name a chunk that was not even produced yet.
- **Not covered:** the whole storage down for uploads. Nothing gets through, so nothing is
  sent directly.
- **Uploaded chunks stay 5 min** in `chunks/sent/` (0.7 GB at 19 Mbit/s), counted from the
  upload. A file in `chunks/` itself is the only copy there is: never sweep that folder.
  While the disk is critically full (90 %, the disk monitor's flag) nothing stays.
- **Whoever empties `chunks/` needs `-Recurse`**: without it pwsh asks for a confirmation on
  `sent/`, and the CI deploy hung there with Restreamer stopped (found in review).
- **A handed-over chunk beats its hanging fetch.** The fetch may end with an error minutes
  later; `Slot::fail` then leaves an `Available` slot alone, and `wait_fetch` looks at the
  registry before it waits.
- **Where to look:** audit rows `chunk_sent_directly` (`uploaded` = the storage had
  confirmed the chunk). Test hook: `POST /api/v1/_test/s3-hold-next` on the box itself.
