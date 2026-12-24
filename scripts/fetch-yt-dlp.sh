#!/usr/bin/env bash
# The yt-dlp our .deb ships (#467): it says where YouTube serves the live sound
# of a broadcast. A fixed version with a fixed checksum, never "latest" and
# never self-updating on a box. To move on, take both lines from the
# SHA2-256SUMS file of a newer yt-dlp release.
set -euo pipefail

VERSION=2026.12.12
SHA256=64dc23fcd1838b1c085d20b4e60c63add7d8847f93348f58f28dc91ddf9a07cf

out="${1:?usage: fetch-yt-dlp.sh <file>}"
curl -fsSL --retry 3 -o "$out.part" \
  "https://github.com/yt-dlp/yt-dlp/releases/download/$VERSION/yt-dlp"
echo "$SHA256  $out.part" | sha256sum -c -
mv "$out.part" "$out"
test "$(python3 "$out" --version)" = "$VERSION"
echo "yt-dlp $VERSION -> $out"
