---
paths:
  - "crates/rs-output-watch/**"
  - "crates/rs-api/src/output_watch*.rs"
  - "crates/rs-core/src/ingest_sound.rs"
  - "scripts/fetch-yt-dlp.sh"
---

# Output watch: what YouTube gives to a viewer (#467)

Every other check stops at the ack of YouTube's ingest. On 17.12.2026 YouTube
took all our chunks and its viewers still missed 65 s of the program. This
watch compares the sound of the live output with the sound we ingested.

- **What runs.** `rs_api::output_watch` (a task of the runtime) looks every 15 s at
  the delivered event. Each `YT_RTMP` endpoint that is not `is_fast` gets one
  `rs_output_watch::watch::Watch`. A fast endpoint jumps to the live edge by design.
- **Which broadcast.** The video id comes from the page the endpoint's control room
  showed last (`control-room-tabs.json`,
  `https://studio.youtube.com/video/<id>/livestreaming`). Another page of Studio keeps
  the broadcast that is watched. None shown since the event began: no verdict, with that
  reason. Told by hand: `PUT /api/v1/output-watch/{endpoint_id}` `{"video":"<11 chars>"}`
  (until that event ends).
- **Where the sound is.** `yt-dlp` (a pinned zipapp in the .deb,
  `scripts/fetch-yt-dlp.sh`, run with the box's `python3`, no JavaScript runtime
  needed) prints `live_status` and the address of the audio-only HLS playlist (format
  234, else 233). Only `is_live` is followed: an ended broadcast answers `was_live`
  with a VOD address. The address expires after about 6 h and carries the box's IP and a
  signature: never log it (`without_url`).
- **Sequence numbers outlive the address** and the playlist keeps an hour, so a jump
  over an address change or an outage is still seen. Only a segment that a new address
  refuses too, or a hole in the numbers, starts the place search over; that is never a jump.
- **But YouTube can count anew within one broadcast.** At Poprad on 30.12.2026 it closed
  the playlist 8 minutes after "Go live" and began one from 0 at a later segment; the
  watch told a skip of 155 s that nobody had missed. `Playlist::goes_on` checks the numbers
  against the segments' times; when they do not fit, the place search starts over.
- **Is a told jump real?** Compare YouTube's sound with the OBS recording of the same time:
  one constant offset over the place means a false alarm.
- **The playlist is 900 KB (10 KB with gzip)**, so `watch.rs` unzips it itself. reqwest's
  `gzip` feature would switch it on for every client of the process, S3 included.
- **No new segment for 30 s**: unknown, "YouTube gives out no new sound".
- **The ingest side.** `InpointState::sound()` copies each audio tag to one listener.
  The ingest thread never waits: a full queue drops the tag and tells the listener how
  many it missed, so the clock of the prints stays right.
- **The verdict** (`tracker.rs`): `Skip` = the output goes on further in our program than
  the time between; `Repeat` = it goes back; `Pause` = something else, then the same
  place. `secs` is the sure part, `between_secs` the unknown sound in between. Checked on
  the real sound of 17.12.: the clean channel has no jump, the bad one its six (65.66 s).
  Re-run it with `cargo run --release --example compare`.
- **The print** (`print.rs`) compares 80 ms of sound with the 80 ms before, 50 times a
  second. Shorter (40 ms, 20 ms apart) it depended on where the 20 ms slots of the two
  streams lay: 10 ms beside, a sound scored 0.16 with itself, and an advert that came
  again 12.6 minutes later was told as a repeat and a skip of 756 s (live, 19.12.). Now
  the same sound scores 0.85-1 and other sound up to 0.39. After a change of the print,
  measure both again before you touch `MATCH`, `LIKE` or `MARGIN`.
- **Where to look.** `GET /api/v1/output-watch` (per output: `unknown` with a reason,
  `behind_secs`, the last 100 jumps), audit rows `output_jump` (Warn, `endpoint` = alias),
  log lines `output watch: <alias>: YouTube left out 12.5 s of our program (#467)`.
- **The output is never looked up ahead of the program.** When the ingest stops, the
  output plays on; its next loop of the same music would look like a repeat of an earlier
  one (found live on 19.12., comparing a music stream with itself).
- **A silent or very even sound** (a still tone, a pause between songs) has no place in
  the program: the state turns to unknown after 30 s, never to a false jump.
- **Tests** use `tests/fixtures/notes-30s-44100-mono.aac`, made-up chords where no
  second sounds like another, cut at ADTS frames and served by wiremock.
