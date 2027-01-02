---
paths:
  - "crates/rs-core/src/notify.rs"
  - "crates/rs-core/src/notify_tests.rs"
  - "crates/rs-core/src/notify_loss_tests.rs"
  - "crates/rs-delivery/src/rescue_audit.rs"
---

# Discord: a lost broadcast and its return, nothing else (#493)

**Owner, 31.12.2026: Discord gets picture or sound lost during an event. No results, no
states, no "is fine again" for what nobody was told about.** Do not wire another audit row
to it. A new condition goes to the dashboard (banner, event list); what the owner has to do
goes to a ticket with `needs-owner-action`.

- **A loss** is a `rescue_activated` row of an output **with a buffer** (`detail.fast` is not
  `true`): its two minutes are used up and its viewers get nothing, or the clip. The delivery
  server knows it, so the box needs no opinion of its own about internet, server or uploads:
  if they matter, the buffer runs out and this row comes.
- **A fast output** (`Control stream Kiko`) has no buffer and stops in every gap of 8 s. From
  October to December 2026 all 14 outages told for SNV's real events were that one, while the
  broadcast played on.
- **One loss, all outputs.** The first output posts, the others join silently, "is back" comes
  when the last of them is back.
- **Every loss must end, or the next one is never told.** Besides `rescue_recovered` an output
  leaves the loss when it is removed, added, respawned (`endpoint_start_chunk_updated`) or its
  source ended for good (`endpoint_source_ended`), and all leave when the delivery ends
  (`delivery_stopped`, `vps_deleted`; not `delivery_started`, which a live delivery writes
  too). These ends are silent, unless another output of the same loss came back. A new way out
  of the outage loop of `rs-delivery` needs one of these rows.
- Events named `E2E-…` say nothing and touch no loss (#311).
- The message goes out from the box, so during an outage of its internet it is late: the rows
  wait on the delivery server until the box reaches it again.
