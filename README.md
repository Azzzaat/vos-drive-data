# Vos Drive data pack (Netherlands)

Public, data-only repository hosting the weekly Netherlands data pack for
the Vos Drive Android app. Vos Drive has no server: this pack lets the app
answer speed-camera, speed-limit, fuel/EV-station and parking queries
100% on-device, so the driver's location never leaves the phone for
lookups. The app downloads the pack from this repo's GitHub Releases;
an update check fetches only the small `manifest.json` (no location sent).

## Contents

- `build_datapack.py` — the pack builder (Python 3, standard library only).
- `.github/workflows/datapack.yml` — weekly scheduled build (Mondays
  03:17 UTC) plus manual dispatch; publishes each build as a dated
  GitHub Release and updates the stable `datapack-latest` pointer release
  whose `manifest.json` the app checks.
- Releases: `vosdrive-nl.vdp` (the pack, format VOSDPK01) + `manifest.json`
  (version, build date, size, SHA-256, counts, attribution).

This repository contains **no app source code and no secrets** — only the
open-data pack builder and the built open-data packs.

## Data sources and licences

| dataset | source | licence |
|---|---|---|
| fixed speed cameras, enforcement (average-speed) zones | OpenStreetMap via Overpass | ODbL — © OpenStreetMap contributors |
| speed-limit road segments | OpenStreetMap via Overpass | ODbL — © OpenStreetMap contributors |
| fuel / EV charging stations | OpenStreetMap via Overpass | ODbL — © OpenStreetMap contributors |
| parking areas, tariffs, paid hours | RDW Open Data Parkeren | CC-0 |

The pack is a derivative database of OpenStreetMap data and is therefore
offered under the Open Database License (ODbL) 1.0:
https://opendatacommons.org/licenses/odbl/1-0/
RDW parking data is CC-0 (public domain dedication).
Attribution is also embedded in the pack header and manifest:
"© OpenStreetMap contributors (ODbL) via Overpass; RDW Open Data
Parkeren (CC-0)".

OpenStreetMap data is © OpenStreetMap contributors and available under
the ODbL; see https://www.openstreetmap.org/copyright

## Pack format (summary)

`VOSDPK01` magic, header JSON, then gzip-compressed binary sections
(cameras, zones, stations, segments, parking) with a spatial grid index.
Full format documentation lives with the app project. The manifest
carries `packUrl`, `packBytes`, `sha256` and `builtAt`; the app verifies
the SHA-256 before installing a downloaded pack.
