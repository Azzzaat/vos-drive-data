#!/usr/bin/env python3
"""Build the Vos Drive Netherlands local data pack (no server).

Sources (open data only):
  * OpenStreetMap via Overpass (ODbL, attribution required):
    fixed speed cameras, enforcement (average-speed) relations,
    fuel + EV charging stations, maxspeed-tagged road segments.
  * RDW Open Data Parkeren via Socrata (CC-0): parking areas, names,
    geometry centroids, regulations, time frames, fare parts.

The pack replaces the app's live Overpass/RDW lookups with a weekly
download (GitHub Releases, built by .github/workflows/datapack.yml).
Query semantics deliberately mirror the live code:
  OsmClient.fetchCameras / fetchSpeedLimit / fetchStations,
  SpeedLimit.parseMaxspeed / roadRank / select, RdwClient.fetchAreas.
Documented deviations are listed in docs/DATAPACK.md.

Usage:
  build_datapack.py --out dist            # dist/vosdrive-nl.vdp + manifest.json
  build_datapack.py --out dist --variants # also print segment size variants
  build_datapack.py --refresh             # ignore the raw-response cache

Raw responses are cached (gzipped) under --cache-dir, default
/tmp/vosdrive-datapack/raw -- never in the repo. Overpass requests are
sequential with a pause between them; the speed-segment extract is
chunked by bounding box (36 chunks) and de-duplicated by way id.

Format VOSDPK01 (see docs/DATAPACK.md for the full spec):
  magic "VOSDPK01" | u32le header length | header JSON | section blobs.
  Each section blob is gzip-compressed binary: a spatial grid directory
  (0.02 deg lat x 0.03 deg lon cells, ~2.2 x 2.0 km) followed by records
  sorted by cell. Integers are unsigned LEB128 varints; signed values
  are zigzag varints. Point coordinates are microdegree offsets inside
  their grid cell; segment geometry is delta-encoded at 1e-5 deg
  (~1.1 m) after Douglas-Peucker simplification.
"""
import argparse
import array
import gzip
import hashlib
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

UA = "VosDrive-datapack/0.1 (open-data pack builder; github.com VosLabs)"
OVERPASS = "https://overpass-api.de/api/interpreter"
RDW_BASE = "https://opendata.rdw.nl/resource/"

# Grid covering NL incl. Wadden islands / border ways.
LAT0, LON0 = 50.70, 3.20
LAT1, LON1 = 53.70, 7.30
CELL_LAT, CELL_LON = 0.02, 0.03
GRID_W = math.ceil((LON1 - LON0) / CELL_LON)   # 137
GRID_H = math.ceil((LAT1 - LAT0) / CELL_LAT)   # 150

RDW_DATASETS = {
    "areamanager": "2uc2-nnv3",
    "parkeergebied": "mz4f-59fw",
    "gebied": "adw6-9hsg",
    "geometrie": "nsk3-v9n7",
    "gebied_regeling": "qtex-qwd8",
    "tijdvak": "ixf8-gtwq",
    "tariefdeel": "534e-5vdg",
}
# Only the columns the app uses; cuts the bulk download a lot.
RDW_SELECT = {
    "areamanager": "areamanagerid,areamanagerdesc,startdateareamanagerid,enddateareamanagerid",
    "parkeergebied": "areamanagerid,areaid,usageid",
    "gebied": "areamanagerid,areaid,areadesc,startdatearea,enddatearea",
    "geometrie": "areamanagerid,areaid,startdatearea,enddatearea,areageometryastext",
    "gebied_regeling": "areamanagerid,areaid,regulationid,startdatearearegulation,enddatearearegulation",
    "tijdvak": ("areamanagerid,regulationid,daytimeframe,starttimetimeframe,"
                "endtimetimeframe,claimrightpossible,farecalculationcode,"
                "maxdurationright,startdatetimeframe,enddatetimeframe"),
    "tariefdeel": ("areamanagerid,farecalculationcode,startdurationfarepart,"
                   "amountfarepart,stepsizefarepart,startdatefarepart,enddatefarepart"),
}

stats = {"fetch_seconds": 0.0, "fetch_requests": 0, "raw_bytes": {}}


def log(*a):
    print(*a, flush=True)


# ---------------------------------------------------------------- fetch/cache
class Fetcher:
    def __init__(self, cache_dir, refresh, pause=2.0):
        self.cache_dir = cache_dir
        self.refresh = refresh
        self.pause = pause
        os.makedirs(cache_dir, exist_ok=True)
        self._last = 0.0

    def _cached(self, name, producer):
        path = os.path.join(self.cache_dir, name + ".gz")
        if not self.refresh and os.path.exists(path):
            with gzip.open(path, "rb") as f:
                data = f.read()
            stats["raw_bytes"][name] = len(data)
            return data
        wait = self.pause - (time.time() - self._last)
        if wait > 0:
            time.sleep(wait)
        t0 = time.time()
        data = producer()
        stats["fetch_seconds"] += time.time() - t0
        stats["fetch_requests"] += 1
        stats["raw_bytes"][name] = len(data)
        self._last = time.time()
        with gzip.open(path, "wb", compresslevel=6) as f:
            f.write(data)
        return data

    def overpass(self, name, query, timeout=240):
        def produce():
            body = urllib.parse.urlencode({"data": query}).encode()
            for attempt in range(4):
                req = urllib.request.Request(
                    OVERPASS, data=body, headers={"User-Agent": UA})
                try:
                    with urllib.request.urlopen(req, timeout=timeout) as r:
                        return r.read()
                except urllib.error.HTTPError as e:
                    if e.code in (429, 502, 503, 504) and attempt < 3:
                        wait = 20 * (attempt + 1)
                        log(f"  overpass {name}: HTTP {e.code}, retry in {wait}s")
                        time.sleep(wait)
                        continue
                    raise
            raise RuntimeError("unreachable")
        return json.loads(self._cached(name, produce))

    def rdw(self, name):
        """All rows of one RDW Socrata dataset via $limit/$offset paging.

        The classic Socrata bulk export (api/views/<id>/rows.csv?
        accessType=DOWNLOAD) returns HTTP 410 Gone on opendata.rdw.nl
        (checked 2026-12-31), so paging the resource API is the bulk
        route. Datasets are small (largest: TIJDVAK ~95k rows), so one
        50k page size needs at most 2 requests per dataset. No app
        token is required; RDW_APP_TOKEN is honoured if set.
        """
        ds = RDW_DATASETS[name]

        def produce():
            rows, offset = [], 0
            while True:
                q = urllib.parse.urlencode({
                    "$select": RDW_SELECT[name],
                    "$limit": 50000, "$offset": offset, "$order": ":id"})
                headers = {"User-Agent": UA}
                token = os.environ.get("RDW_APP_TOKEN")
                if token:
                    headers["X-App-Token"] = token
                req = urllib.request.Request(
                    f"{RDW_BASE}{ds}.json?{q}", headers=headers)
                with urllib.request.urlopen(req, timeout=120) as r:
                    page = json.load(r)
                rows.extend(page)
                if len(page) < 50000:
                    break
                offset += 50000
                time.sleep(1.0)
            return json.dumps(rows).encode()

        return json.loads(self._cached("rdw_" + name, produce))


# ------------------------------------------------------------- app semantics
def parse_maxspeed(tag):
    """Mirror SpeedLimit.parseMaxspeed: numeric only, symbolic = unknown."""
    if not tag:
        return -1
    t = str(tag).strip().lower()
    if not t:
        return -1
    if ";" in t:
        t = t.split(";")[0].strip()
    mph = "mph" in t
    num = re.sub(r"[^0-9.]", "", t)
    if not num or num == ".":
        return -1
    try:
        v = float(num)
    except ValueError:
        return -1
    if mph:
        v *= 1.60934
    kmh = round(v)
    return kmh if 5 <= kmh <= 200 else -1


def road_rank(highway):
    """Mirror SpeedLimit.roadRank."""
    return {
        "motorway": 6, "motorway_link": 6,
        "trunk": 5, "trunk_link": 5,
        "primary": 4, "primary_link": 4,
        "secondary": 3, "secondary_link": 3,
        "tertiary": 2, "tertiary_link": 2, "unclassified": 2,
        "residential": 1, "living_street": 1, "service": 1,
    }.get(highway or "", 0)


def parse_direction(tags):
    """Mirror OsmClient.parseDirection."""
    d = tags.get("direction") or tags.get("camera:direction") or ""
    if not d:
        return -1
    num = re.sub(r"[^0-9.]", "", d)
    if num and num != ".":
        try:
            v = float(num)
            return v % 360 if 0 <= v <= 360 else -1
        except ValueError:
            pass
    return {"N": 0, "NE": 45, "E": 90, "SE": 135,
            "S": 180, "SW": 225, "W": 270, "NW": 315}.get(
                d.strip().upper(), -1)


def cell_of(lat, lon):
    col = int((lon - LON0) / CELL_LON)
    row = int((lat - LAT0) / CELL_LAT)
    col = min(max(col, 0), GRID_W - 1)
    row = min(max(row, 0), GRID_H - 1)
    return row * GRID_W + col


# ------------------------------------------------------------------- encoding
class Buf:
    def __init__(self):
        self.b = bytearray()

    def uvar(self, v):
        b = self.b
        while v >= 0x80:
            b.append((v & 0x7F) | 0x80)
            v >>= 7
        b.append(v)

    def svar(self, v):
        self.uvar((v << 1) ^ (v >> 63) if v >= 0 else ((-v << 1) - 1))

    def string(self, s):
        raw = s.encode("utf-8")
        self.uvar(len(raw))
        self.b += raw


def encode_grid_directory(buf, cells_sorted_counts):
    """cells_sorted_counts: list of (cell_id, count) ascending by cell."""
    buf.uvar(len(cells_sorted_counts))
    prev = 0
    for cell, count in cells_sorted_counts:
        buf.uvar(cell - prev)
        buf.uvar(count)
        prev = cell


def encode_point_section(records):
    """records: list of (lat, lon, writer(buf)) -> section bytes.

    Layout: grid directory, then records grouped by cell. Each record
    starts with microdegree offsets inside its cell (lat, lon).
    """
    by_cell = {}
    for lat, lon, writer in records:
        by_cell.setdefault(cell_of(lat, lon), []).append((lat, lon, writer))
    buf = Buf()
    encode_grid_directory(buf, [(c, len(by_cell[c])) for c in sorted(by_cell)])
    for cell in sorted(by_cell):
        row, col = divmod(cell, GRID_W)
        cell_lat, cell_lon = LAT0 + row * CELL_LAT, LON0 + col * CELL_LON
        for lat, lon, writer in by_cell[cell]:
            buf.uvar(max(0, round((lat - cell_lat) * 1e6)))
            buf.uvar(max(0, round((lon - cell_lon) * 1e6)))
            writer(buf)
    return bytes(buf.b)


# ---------------------------------------------------------------- OSM parsing
NL_AREA = 'area["ISO3166-1"="NL"][admin_level=2]->.nl;'



def _bearing(a, b):
    la1, lo1 = math.radians(a[0]), math.radians(a[1])
    la2, lo2 = math.radians(b[0]), math.radians(b[1])
    y = math.sin(lo2 - lo1) * math.cos(la2)
    x = (math.cos(la1) * math.sin(la2)
         - math.sin(la1) * math.cos(la2) * math.cos(lo2 - lo1))
    return (math.degrees(math.atan2(y, x)) + 360) % 360


def _hav_m(a, b):
    la1, lo1 = math.radians(a[0]), math.radians(a[1])
    la2, lo2 = math.radians(b[0]), math.radians(b[1])
    h = (math.sin((la2 - la1) / 2) ** 2
         + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2)
    return 2 * 6371000 * math.asin(math.sqrt(h))


def _dir_compatible(d1, d2):
    if d1 < 0 or d2 < 0:
        return True
    diff = abs((d1 - d2 + 180) % 360 - 180)
    return diff <= 45


def cluster_cameras(cameras, radius_m=30):
    """Merge gantry/lane duplicate nodes into one physical site.

    OSM maps many trajectcontrole gantries as one speed_camera node
    per lane (915 nodes -> ~600 sites at 30 m). Opposite-direction
    cameras at one junction stay separate (direction-incompatible).
    """
    buckets = {}
    out = []
    for c in cameras:
        key = (int(c["lat"] / 0.0005), int(c["lon"] / 0.0005))
        merged = None
        for dk in (-1, 0, 1):
            for dl in (-1, 0, 1):
                for o in buckets.get((key[0] + dk, key[1] + dl), []):
                    if (_hav_m((c["lat"], c["lon"]), (o["lat"], o["lon"]))
                            <= radius_m
                            and _dir_compatible(c["direction"],
                                                o["direction"])):
                        merged = o
                        break
                if merged:
                    break
            if merged:
                break
        if merged is None:
            c = dict(c, merged=1)
            out.append(c)
            buckets.setdefault(key, []).append(c)
        else:
            n = merged["merged"]
            merged["lat"] = (merged["lat"] * n + c["lat"]) / (n + 1)
            merged["lon"] = (merged["lon"] * n + c["lon"]) / (n + 1)
            merged["merged"] = n + 1
            if merged["limit"] < 0:
                merged["limit"] = c["limit"]
            if merged["direction"] < 0:
                merged["direction"] = c["direction"]
            merged["kind"] = (2 if {merged["kind"], c["kind"]} == {0, 1}
                              else max(merged["kind"], c["kind"])
                              if merged["kind"] != 2 else 2)
    return out


def fetch_cameras_zones(fx):
    """All enforcement relations, not only maxspeed.

    Audit 2027-01-01: NL has 545 type=enforcement relations;
    the old query took only enforcement=maxspeed (247), missing
    average_speed trajectcontrole (80, zero overlap with maxspeed
    zones) and traffic_signals red-light cameras (166 relations).
    Camera nodes: 915 speed_camera, only 41% with maxspeed tag and
    38% with direction; relation device members + relation
    maxspeed/from-to bearing fill part of that gap.
    kind: 0 speed, 1 red-light, 2 both, 3 section (average-speed)
    device. confidence: 2 tagged, 1 relation-derived, 0 node-only.
    """
    q = ("[out:json][timeout:180];" + NL_AREA + "("
         + 'node["highway"="speed_camera"](area.nl);'
         'relation["type"="enforcement"](area.nl);'
         ");out body;>;out body;")
    data = fx.overpass("osm_cameras_zones_v2", q)
    cameras, zones = {}, []
    node_pos, node_tags, relations = {}, {}, []
    for e in data.get("elements", []):
        if e["type"] == "node" and "lat" in e:
            node_pos[e["id"]] = (e["lat"], e["lon"])
            node_tags[e["id"]] = e.get("tags") or {}
            if node_tags[e["id"]].get("highway") == "speed_camera":
                cameras[e["id"]] = {
                    "osmId": e["id"], "lat": e["lat"], "lon": e["lon"],
                    "limit": parse_maxspeed(node_tags[e["id"]].get("maxspeed")),
                    "direction": parse_direction(node_tags[e["id"]]),
                    "kind": 0, "confidence": 2}
        elif e["type"] == "relation":
            relations.append(e)
    dropped = 0
    zone_keys = []
    for rel in relations:
        tags = rel.get("tags") or {}
        enf = (tags.get("enforcement") or "").replace(" ", "")
        kinds = set(enf.split(";")) if enf else set()
        frm = to = None
        devices = []
        for m in rel.get("members", []):
            if m.get("type") != "node":
                continue
            pos = node_pos.get(m.get("ref"))
            if pos is None:
                continue
            if m.get("role") == "from":
                frm = pos
            elif m.get("role") == "to":
                to = pos
            elif m.get("role") == "device":
                devices.append(m["ref"])
        rel_limit = parse_maxspeed(tags.get("maxspeed"))
        rel_bearing = _bearing(frm, to) if frm and to else -1
        # Only average_speed relations are trajectcontrole sections
        # (median 2.1 km). maxspeed relations are intersection
        # enforcement (median 34 m) -- treating them as average-speed
        # zones was wrong; their device cameras are kept as cameras.
        is_zone = "average_speed" in kinds
        if is_zone:
            if frm and to:
                # Same-direction duplicates only: opposite carriageways
                # are separate sections with swapped endpoints.
                dup = any(_hav_m(frm, z["from"]) < 150
                          and _hav_m(to, z["to"]) < 150
                          for z in zones)
                if not dup:
                    zones.append({"osmId": rel["id"], "from": frm, "to": to,
                                  "limit": rel_limit})
                elif rel_limit > 0:
                    for z in zones:
                        if z["limit"] < 0 and _hav_m(frm, z["from"]) < 150:
                            z["limit"] = rel_limit
            else:
                dropped += 1
        # Device nodes are physical cameras even when the node itself
        # lacks highway=speed_camera (81 such nodes in the audit).
        if kinds & {"maxspeed", "traffic_signals", "average_speed",
                    "red_light_camera"}:
            kind = (2 if "traffic_signals" in kinds
                    and "maxspeed" in kinds
                    else 1 if kinds & {"traffic_signals", "red_light_camera"}
                    else 3 if kinds == {"average_speed"} else 0)
            for ref in devices:
                pos = node_pos.get(ref)
                if pos is None:
                    continue
                cam = cameras.get(ref)
                if cam is None:
                    cam = {"osmId": ref, "lat": pos[0], "lon": pos[1],
                           "limit": -1, "direction": -1,
                           "kind": kind, "confidence": 1}
                    cameras[ref] = cam
                else:
                    if cam["kind"] != kind:
                        cam["kind"] = (2 if {cam["kind"], kind} <= {0, 1, 2}
                                       and 1 in (cam["kind"], kind)
                                       else cam["kind"])
                if cam["limit"] < 0 and rel_limit > 0:
                    cam["limit"] = rel_limit
                    cam["confidence"] = min(cam["confidence"], 1)
                # Direction from the enforcement section bearing when
                # the device sits near the section start.
                if (cam["direction"] < 0 and rel_bearing >= 0 and frm
                        and _hav_m((cam["lat"], cam["lon"]), frm) < 500):
                    cam["direction"] = rel_bearing
                    cam["confidence"] = min(cam["confidence"], 1)
    raw_count = len(cameras)
    clustered = cluster_cameras(list(cameras.values()))
    meta = {"osmTimestamp": data.get("osm3s", {}).get("timestamp_osm_base"),
            "zonesDroppedNoFromTo": dropped,
            "relationsTotal": len(relations),
            "cameraNodesRaw": raw_count,
            "cameraSitesClustered": len(clustered),
            "camerasLimitKnown": sum(1 for c in clustered
                                     if c["limit"] > 0),
            "camerasDirectionKnown": sum(1 for c in clustered
                                         if c["direction"] >= 0),
            "cameraKinds": {str(k): sum(1 for c in clustered
                                        if c["kind"] == k)
                            for k in range(4)}}
    return clustered, zones, meta


def infer_camera_limits(cameras, segs, radius_m=60):
    """Fill unknown camera limits from the nearest maxspeed segment.

    Only 41% of OSM camera nodes carry maxspeed; the road under the
    camera almost always does. Inferred limits are confidence=0 so
    the app can label them as road-limit-derived, never as tagged.
    """
    grid = {}
    for i in range(len(segs)):
        if segs.limit[i] <= 0:
            continue
        for la_e5, lo_e5 in segs.points(i):
            key = (la_e5 // 100, lo_e5 // 100)  # ~111 m cells
            grid.setdefault(key, []).append(
                (la_e5 / 1e5, lo_e5 / 1e5, int(segs.limit[i]),
                 int(segs.rank[i])))
    filled = 0
    for c in cameras:
        if c["limit"] > 0:
            continue
        best = None
        ck = (int(c["lat"] * 1e5) // 100, int(c["lon"] * 1e5) // 100)
        for dk in (-1, 0, 1):
            for dl in (-1, 0, 1):
                for la, lo, lim, rank in grid.get(
                        (ck[0] + dk, ck[1] + dl), []):
                    d = _hav_m((c["lat"], c["lon"]), (la, lo))
                    if d <= radius_m and (best is None or d < best[0]):
                        best = (d, lim)
        if best:
            c["limit"] = best[1]
            c["confidence"] = 0
            filled += 1
    return filled



POI_SHOP = ("supermarket|convenience|bakery|doityourself|"
            "department_store|mall|car_repair|tyres|electronics|"
            "clothes|shoes|books|chemist|optician|bicycle|car")
POI_AMENITY = ("restaurant|cafe|fast_food|pharmacy|hospital|"
               "clinic|dentist|veterinary|bank|post_office|library|"
               "place_of_worship|school|kindergarten|university|"
               "police|fire_station|townhall|marketplace|cinema|"
               "theatre|nightclub|bar|pub|ice_cream")


def fetch_pois(fx):
    """Named driving-relevant POIs for local search (AH problem:
    geocoders rank globally and Photon hangs; local POI search is
    instant, offline, nearest-first)."""
    q = ("[out:json][timeout:240];" + NL_AREA + "("
         f'node["shop"~"^({POI_SHOP})$"]["name"](area.nl);'
         f'way["shop"~"^({POI_SHOP})$"]["name"](area.nl);'
         f'node["amenity"~"^({POI_AMENITY})$"]["name"](area.nl);'
         f'way["amenity"~"^({POI_AMENITY})$"]["name"](area.nl);'
         'node["tourism"="hotel"]["name"](area.nl);'
         'way["tourism"="hotel"]["name"](area.nl);'
         ");out center;")
    data = fx.overpass("osm_pois", q)
    pois, seen = [], set()
    for e in data.get("elements", []):
        tags = e.get("tags") or {}
        name = (tags.get("name") or "").strip()
        if not name:
            continue
        lat = e.get("lat") or (e.get("center") or {}).get("lat")
        lon = e.get("lon") or (e.get("center") or {}).get("lon")
        if lat is None or lon is None:
            continue
        key = (name.lower(), round(lat, 4), round(lon, 4))
        if key in seen:
            continue
        seen.add(key)
        typ = tags.get("shop") or tags.get("amenity") or tags.get("tourism") or ""
        city = (tags.get("addr:city") or "").strip()
        pois.append({"osmId": e["id"], "lat": lat, "lon": lon,
                     "name": name, "type": typ, "city": city})
    return pois


def fetch_stations(fx):
    # App queries node fuel + way fuel + node charging. The pack also
    # includes way charging_station (573 in NL) -- a documented
    # coverage improvement, same record shape.
    q = ("[out:json][timeout:120];" + NL_AREA + "("
         +          'node["amenity"="fuel"](area.nl);'
         'way["amenity"="fuel"](area.nl);'
         'node["amenity"="charging_station"](area.nl);'
         'way["amenity"="charging_station"](area.nl);'
         ");out center body;")
    data = fx.overpass("osm_stations", q)
    stations, seen = [], set()
    for e in data.get("elements", []):
        key = (e["type"], e["id"])
        if key in seen:
            continue
        seen.add(key)
        tags = e.get("tags") or {}
        if "lat" in e:
            lat, lon = e["lat"], e["lon"]
        elif "center" in e:
            lat, lon = e["center"]["lat"], e["center"]["lon"]
        else:
            continue
        brand = tags.get("brand", "")
        name = tags.get("name", "") or brand
        stations.append({"osmId": e["id"], "lat": lat, "lon": lon,
                         "charging": tags.get("amenity") == "charging_station",
                         "name": name, "brand": brand})
    return stations


class Segments:
    """Flat-array store: pts interleaved latE5/lonE5 ints."""
    def __init__(self):
        self.pts = array.array("i")
        self.off = array.array("i")
        self.n = array.array("i")
        self.rank = bytearray()
        self.limit = bytearray()
        self.osm_id = array.array("q")

    def add(self, osm_id, rank, limit, pts_e5):
        self.off.append(len(self.pts) // 2)
        self.n.append(len(pts_e5))
        for la, lo in pts_e5:
            self.pts.append(la)
            self.pts.append(lo)
        self.rank.append(rank)
        self.limit.append(limit)
        self.osm_id.append(osm_id)

    def __len__(self):
        return len(self.n)

    def points(self, i):
        o, n, p = self.off[i], self.n[i], self.pts
        return [(p[2 * (o + k)], p[2 * (o + k) + 1]) for k in range(n)]


def fetch_segments(fx, chunk_lat=0.5, chunk_lon=0.7):
    """All NL ways with highway + numeric maxspeed, bbox-chunked.

    `convert` strips every tag except highway/maxspeed server-side,
    which roughly halves the JSON. Ways crossing a chunk border are
    returned whole by each chunk and de-duplicated by id.
    """
    segs = Segments()
    seen = set()
    counters = {"waysSeen": 0, "duplicates": 0, "symbolicMaxspeed": 0,
                "tooShort": 0, "rankCounts": {}}
    lat = LAT0
    ci = 0
    while lat < LAT1 - 1e-9:
        lon = LON0
        while lon < LON1 - 1e-9:
            s, w = lat, lon
            n, e = min(lat + chunk_lat, LAT1), min(lon + chunk_lon, LON1)
            q = ("[out:json][timeout:240];" + NL_AREA
                 +                  f'way["highway"]["maxspeed"](area.nl)({s},{w},{n},{e})->.w;'
                 ".w;convert way ::id=id(),highway=t[\"highway\"],"
                 "maxspeed=t[\"maxspeed\"],::geom=geom();out geom;")
            data = fx.overpass(f"osm_segments_{ci:02d}", q)
            ci += 1
            for el in data.get("elements", []):
                counters["waysSeen"] += 1
                wid = el["id"]
                if wid in seen:
                    counters["duplicates"] += 1
                    continue
                seen.add(wid)
                tags = el.get("tags") or {}
                limit = parse_maxspeed(tags.get("maxspeed"))
                if limit < 0:
                    counters["symbolicMaxspeed"] += 1
                    continue
                coords = (el.get("geometry") or {}).get("coordinates") or []
                pts, last = [], None
                for lo, la in coords:
                    p = (round(la * 1e5), round(lo * 1e5))
                    if p != last:
                        pts.append(p)
                        last = p
                if len(pts) < 2:
                    counters["tooShort"] += 1
                    continue
                rank = road_rank(tags.get("highway"))
                counters["rankCounts"][rank] = counters["rankCounts"].get(rank, 0) + 1
                segs.add(wid, rank, limit, pts)
            lon += chunk_lon
        lat += chunk_lat
    counters["chunks"] = ci
    counters["kept"] = len(segs)
    counters["points"] = len(segs.pts) // 2
    return segs, counters


def simplify(segs, eps_m):
    """Douglas-Peucker per segment; returns a new Segments (eps 0 = copy)."""
    if eps_m <= 0:
        return segs
    # Work in metres: latE5 unit = 1.1132 m, lonE5 unit ~0.682 m at 52N.
    kx, ky = 0.682, 1.1132
    out = Segments()
    for i in range(len(segs)):
        pts = segs.points(i)
        if len(pts) <= 2:
            out.add(segs.osm_id[i], segs.rank[i], segs.limit[i], pts)
            continue
        xy = [(lo * kx, la * ky) for la, lo in pts]
        keep = bytearray(len(pts))
        keep[0] = keep[-1] = 1
        stack = [(0, len(pts) - 1)]
        while stack:
            a, b = stack.pop()
            if b <= a + 1:
                continue
            ax, ay = xy[a]
            bx, by = xy[b]
            dx, dy = bx - ax, by - ay
            len2 = dx * dx + dy * dy
            best, best_k = eps_m, -1
            for k in range(a + 1, b):
                px, py = xy[k]
                if len2 == 0:
                    d = math.hypot(px - ax, py - ay)
                else:
                    t = max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / len2))
                    d = math.hypot(px - (ax + t * dx), py - (ay + t * dy))
                if d > best:
                    best, best_k = d, k
            if best_k > 0:
                keep[best_k] = 1
                stack.append((a, best_k))
                stack.append((best_k, b))
        out.add(segs.osm_id[i], segs.rank[i], segs.limit[i],
                [p for p, k in zip(pts, keep) if k])
    return out


def encode_segments(segs, min_rank=0, quant_lat=1, quant_lon=1):
    """Segment table + grid index section.

    Table order: by grid cell of first point, then osm id (small
    first-point deltas). Each record: svar dLatE5, svar dLonE5 (from
    previous record's first point, in quantised units), uvar
    (limit<<3 | rank), uvar pointCount, then svar delta pairs.
    Grid index: directory of cells intersecting segment bounding
    boxes, each cell listing segment ordinals as uvar deltas.
    """
    order = [i for i in range(len(segs)) if segs.rank[i] >= min_rank]

    def first_pt(i):
        o = segs.off[i]
        return segs.pts[2 * o], segs.pts[2 * o + 1]

    order.sort(key=lambda i: (cell_of(first_pt(i)[0] / 1e5,
                                      first_pt(i)[1] / 1e5), segs.osm_id[i]))
    buf = Buf()
    buf.uvar(len(order))
    kept_points = 0
    prev_la = prev_lo = 0
    cell_lists = {}
    for ordinal, i in enumerate(order):
        pts = segs.points(i)
        qpts = []
        last = None
        for la, lo in pts:
            q = (round(la / quant_lat), round(lo / quant_lon))
            if q != last:
                qpts.append(q)
                last = q
        if len(qpts) < 2:
            qpts = qpts + [qpts[0]] if qpts else [(0, 0), (0, 0)]
        buf.svar(qpts[0][0] - prev_la)
        buf.svar(qpts[0][1] - prev_lo)
        prev_la, prev_lo = qpts[0]
        buf.uvar((segs.limit[i] << 3) | segs.rank[i])
        buf.uvar(len(qpts))
        kept_points += len(qpts)
        pla, plo = qpts[0]
        for la, lo in qpts[1:]:
            buf.svar(la - pla)
            buf.svar(lo - plo)
            pla, plo = la, lo
        las = [p[0] for p in pts]
        los = [p[1] for p in pts]
        r0 = min(max(int((min(las) / 1e5 - LAT0) / CELL_LAT), 0), GRID_H - 1)
        r1 = min(max(int((max(las) / 1e5 - LAT0) / CELL_LAT), 0), GRID_H - 1)
        c0 = min(max(int((min(los) / 1e5 - LON0) / CELL_LON), 0), GRID_W - 1)
        c1 = min(max(int((max(los) / 1e5 - LON0) / CELL_LON), 0), GRID_W - 1)
        for r in range(r0, r1 + 1):
            base = r * GRID_W
            for c in range(c0, c1 + 1):
                cell_lists.setdefault(base + c, []).append(ordinal)
    encode_grid_directory(buf, [(c, len(cell_lists[c]))
                                for c in sorted(cell_lists)])
    for cell in sorted(cell_lists):
        prev = 0
        for ordinal in cell_lists[cell]:
            buf.uvar(ordinal - prev)
            prev = ordinal
    return bytes(buf.b), len(order), kept_points


# ---------------------------------------------------------------- RDW parking
DAYS_NL = ["ZONDAG", "MAANDAG", "DINSDAG", "WOENSDAG",
           "DONDERDAG", "VRIJDAG", "ZATERDAG"]  # index = Java Calendar-1


def rdw_current(start, end, today):
    """Mirror RdwClient.current (yyyyMMdd prefix compare, empty = open)."""
    s = re.sub(r"[^0-9]", "", str(start or ""))[:8]
    e = re.sub(r"[^0-9]", "", str(end or ""))[:8]
    return (not s or s <= today) and (not e or e >= today)


def parse_rdw_time(s):
    """Mirror Parking.parseRdwTime."""
    try:
        v = int(str(s).strip())
    except (TypeError, ValueError):
        return -1
    h, m = divmod(v, 100)
    return h * 60 + m if 0 <= h <= 24 and 0 <= m <= 59 else -1


def wkt_centroid(wkt):
    """Centroid like Parking.wktCentroid, plus POINT support.

    The app only parses POLYGON "((", silently dropping the ~693
    POINT-geometry areas; the pack includes them (documented
    improvement). MULTIPOLYGON: first ring, same as the app.
    """
    if not wkt:
        return None
    if wkt.startswith("POINT"):
        m = re.search(r"\(([-\d.]+)\s+([-\d.]+)\)", wkt)
        return (float(m.group(2)), float(m.group(1))) if m else None
    open_i = wkt.find("((")
    close_i = wkt.find("))")
    if open_i < 0 or close_i <= open_i:
        return None
    ring = wkt[open_i + 2:close_i].replace("(", " ").replace(")", " ")
    sum_lat = sum_lon = 0.0
    n = 0
    for pair in ring.split(","):
        xy = pair.split()
        if len(xy) < 2:
            continue
        try:
            sum_lon += float(xy[0])
            sum_lat += float(xy[1])
            n += 1
        except ValueError:
            pass
    return (sum_lat / n, sum_lon / n) if n else None


USAGE_CODES = {"BETAALDP": 0, "PARKEREN": 1, "GARAGEP": 2}


def build_parking(fx, today):
    """Join the 7 RDW tables the way RdwClient.fetchAreas does, for all
    municipalities at once and for all 7 weekdays (the app joins only
    today, per municipality). Validity is evaluated at build date;
    the pack is rebuilt weekly. Frames with identical terms across
    days are merged into a day bitmask. Where an area has several
    current regulations the app keeps whichever row came last; the
    pack merges frames from all of them (counted in stats).
    Fare: lowest-startduration current fare part per
    (manager, farecalculationcode), same headline choice as the app.
    """
    areas = fx.rdw("parkeergebied")
    names = fx.rdw("gebied")
    geoms = fx.rdw("geometrie")
    area_regs = fx.rdw("gebied_regeling")
    frames = fx.rdw("tijdvak")
    fare_parts = fx.rdw("tariefdeel")
    managers = fx.rdw("areamanager")
    counters = {"rows": {"parkeergebied": len(areas), "gebied": len(names),
                         "geometrie": len(geoms),
                         "gebied_regeling": len(area_regs),
                         "tijdvak": len(frames),
                         "tariefdeel": len(fare_parts),
                         "areamanager": len(managers)}}

    manager_name = {}
    for o in managers:
        if rdw_current(o.get("startdateareamanagerid"),
                       o.get("enddateareamanagerid"), today):
            manager_name[str(o["areamanagerid"])] = o.get("areamanagerdesc", "")

    name_by_area = {}
    for o in names:
        if rdw_current(o.get("startdatearea"), o.get("enddatearea"), today):
            name_by_area[(str(o["areamanagerid"]), o["areaid"])] = \
                o.get("areadesc", "")
    pos_by_area = {}
    for o in geoms:
        if not rdw_current(o.get("startdatearea"), o.get("enddatearea"), today):
            continue
        c = wkt_centroid(o.get("areageometryastext"))
        if c:
            pos_by_area[(str(o["areamanagerid"]), o["areaid"])] = c
    regs_by_area = {}
    for o in area_regs:
        if rdw_current(o.get("startdatearearegulation"),
                       o.get("enddatearearegulation"), today):
            regs_by_area.setdefault(
                (str(o["areamanagerid"]), o["areaid"]), set()).add(
                    o["regulationid"])
    fare_by_code = {}
    for o in fare_parts:
        if not rdw_current(o.get("startdatefarepart"),
                           o.get("enddatefarepart"), today):
            continue
        key = (str(o["areamanagerid"]), o.get("farecalculationcode", ""))
        prev = fare_by_code.get(key)
        if prev is None or int(o.get("startdurationfarepart") or 0) < \
                int(prev.get("startdurationfarepart") or 0):
            fare_by_code[key] = o
    frames_by_reg = {}
    for o in frames:
        if o.get("daytimeframe") not in DAYS_NL:
            continue
        if not rdw_current(o.get("startdatetimeframe"),
                           o.get("enddatetimeframe"), today):
            continue
        fare = fare_by_code.get(
            (str(o["areamanagerid"]), o.get("farecalculationcode", "")))
        amount_cents = -1
        step = 0
        if fare is not None:
            try:
                amount_cents = round(float(fare.get("amountfarepart")) * 100)
            except (TypeError, ValueError):
                amount_cents = -1
            step = int(float(fare.get("stepsizefarepart") or 0))
        frame = {
            "day": DAYS_NL.index(o["daytimeframe"]),
            "start": parse_rdw_time(o.get("starttimetimeframe")),
            "end": parse_rdw_time(o.get("endtimetimeframe")),
            "maxDur": int(float(o.get("maxdurationright") or 0)),
            "claimable": o.get("claimrightpossible") != "N",
            "amountCents": amount_cents, "step": step}
        frames_by_reg.setdefault(
            (str(o["areamanagerid"]), o["regulationid"]), []).append(frame)

    out, multi_reg, no_geom, usage_skipped = [], 0, 0, 0
    for o in areas:
        usage = o.get("usageid")
        if usage not in USAGE_CODES:
            usage_skipped += 1
            continue
        key = (str(o["areamanagerid"]), o["areaid"])
        pos = pos_by_area.get(key)
        if pos is None:
            no_geom += 1
            continue
        regs = regs_by_area.get(key, set())
        if len(regs) > 1:
            multi_reg += 1
        merged = {}
        for reg in regs:
            for f in frames_by_reg.get((key[0], reg), []):
                mk = (f["start"], f["end"], f["maxDur"], f["claimable"],
                      f["amountCents"], f["step"])
                merged.setdefault(mk, 0)
                merged[mk] |= 1 << f["day"]
        frame_list = [{"dayMask": mask, "start": k[0], "end": k[1],
                       "maxDur": k[2], "claimable": k[3],
                       "amountCents": k[4], "step": k[5]}
                      for k, mask in sorted(merged.items())]
        out.append({"managerId": key[0],
                    "manager": manager_name.get(key[0], ""),
                    "areaId": o["areaid"], "usage": usage,
                    "name": name_by_area.get(key, o["areaid"]),
                    "lat": pos[0], "lon": pos[1], "frames": frame_list})
    counters.update({"areasKept": len(out), "usageSkipped": usage_skipped,
                     "noCurrentGeometry": no_geom, "multiRegulation": multi_reg,
                     "withFrames": sum(1 for a in out if a["frames"]),
                     "framesTotal": sum(len(a["frames"]) for a in out),
                     "managersCurrent": len(manager_name)})
    return out, counters


# ------------------------------------------------------------------ sections
def string_pool(values):
    pool, index = [], {}
    for v in values:
        if v not in index:
            index[v] = len(pool)
            pool.append(v)
    return pool, index


def encode_pool(buf, pool):
    buf.uvar(len(pool))
    for s in pool:
        buf.string(s)


def section_cameras(cameras):
    def make_writer(c):
        def w(buf):
            buf.uvar(c["limit"] + 1)
            buf.uvar(0 if c["direction"] < 0 else round(c["direction"]) + 1)
            buf.uvar(c["osmId"])
        return w
    return encode_point_section(
        [(c["lat"], c["lon"], make_writer(c)) for c in cameras])


def section_cameras2(cameras):
    """cameras + kind/confidence flags; legacy section kept for old apps."""
    def make_writer(c):
        def w(buf):
            buf.uvar(c["limit"] + 1)
            buf.uvar(0 if c["direction"] < 0 else round(c["direction"]) + 1)
            buf.uvar(c["osmId"])
            buf.uvar((c.get("kind", 0) & 3) | ((c.get("confidence", 2) & 3) << 2))
        return w
    return encode_point_section(
        [(c["lat"], c["lon"], make_writer(c)) for c in cameras])


def section_zones(zones):
    buf = Buf()
    buf.uvar(len(zones))
    for z in zones:
        for lat, lon in (z["from"], z["to"]):
            buf.svar(round((lat - LAT0) * 1e6))
            buf.svar(round((lon - LON0) * 1e6))
        buf.uvar(z["limit"] + 1)
        buf.uvar(z["osmId"])
    return bytes(buf.b)


def section_stations(stations):
    pool, index = string_pool(
        [s["name"] for s in stations] + [s["brand"] for s in stations])
    head = Buf()
    encode_pool(head, pool)

    def make_writer(s):
        def w(buf):
            buf.uvar(1 if s["charging"] else 0)
            buf.uvar(index[s["name"]])
            buf.uvar(index[s["brand"]])
            buf.uvar(s["osmId"])
        return w
    body = encode_point_section(
        [(s["lat"], s["lon"], make_writer(s)) for s in stations])
    return bytes(head.b) + body



def section_pois(pois):
    pool, index = string_pool(
        [p["name"] for p in pois] + [p["type"] for p in pois]
        + [p["city"] for p in pois])
    head = Buf()
    encode_pool(head, pool)

    def make_writer(p):
        def w(buf):
            buf.uvar(index[p["name"]])
            buf.uvar(index[p["type"]])
            buf.uvar(index[p["city"]])
            buf.uvar(p["osmId"])
        return w
    body = encode_point_section(
        [(p["lat"], p["lon"], make_writer(p)) for p in pois])
    return bytes(head.b) + body


def section_parking(areas):
    pool, index = string_pool(
        [a["name"] for a in areas] + [a["manager"] for a in areas])
    head = Buf()
    encode_pool(head, pool)

    def make_writer(a):
        def w(buf):
            buf.string(a["areaId"])
            buf.uvar(index[a["name"]])
            buf.uvar(index[a["manager"]])
            buf.uvar(int(a["managerId"]) if a["managerId"].isdigit() else 0)
            buf.uvar(USAGE_CODES[a["usage"]])
            buf.uvar(len(a["frames"]))
            for f in a["frames"]:
                buf.uvar(f["dayMask"] | (0x80 if f["claimable"] else 0))
                buf.uvar(f["start"] + 1)
                buf.uvar(f["end"] + 1)
                buf.uvar(f["maxDur"])
                buf.uvar(f["amountCents"] + 1)
                buf.uvar(f["step"])
        return w
    body = encode_point_section(
        [(a["lat"], a["lon"], make_writer(a)) for a in areas])
    return bytes(head.b) + body


def gz(data):
    return gzip.compress(data, compresslevel=9, mtime=0)


# ---------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="dist",
                    help="output directory (or .vdp file path)")
    ap.add_argument("--cache-dir", default="/tmp/vosdrive-datapack/raw")
    ap.add_argument("--refresh", action="store_true",
                    help="ignore cached raw responses")
    ap.add_argument("--pause", type=float, default=2.0,
                    help="seconds between Overpass requests")
    ap.add_argument("--min-rank", type=int, default=0,
                    help="minimum road rank for segments (0=all, 2=tertiary+)")
    ap.add_argument("--simplify-m", type=float, default=4.0,
                    help="Douglas-Peucker epsilon for segment geometry")
    ap.add_argument("--mini-out", default="",
                    help="also write bundled cameras+zones mini pack here")
    ap.add_argument("--variants", action="store_true",
                    help="also measure segment size variants")
    args = ap.parse_args()
    t_start = time.time()
    fx = Fetcher(args.cache_dir, args.refresh, args.pause)
    today = datetime.now(timezone.utc).strftime("%Y%m%d")

    log("fetching cameras + zones ...")
    cameras, zones, cam_meta = fetch_cameras_zones(fx)
    log(f"  cameras={len(cameras)} zones={len(zones)} {cam_meta}")
    log("fetching stations ...")
    stations = fetch_stations(fx)
    log(f"  stations={len(stations)} "
        f"(fuel={sum(1 for s in stations if not s['charging'])}, "
        f"charging={sum(1 for s in stations if s['charging'])})")
    log("fetching speed segments (chunked) ...")
    segs, seg_counters = fetch_segments(fx)
    log(f"  {seg_counters}")
    log("fetching POIs ...")
    pois = fetch_pois(fx)
    log(f"  pois={len(pois)}")
    log("fetching RDW parking ...")
    parking, park_counters = build_parking(fx, today)
    log(f"  {park_counters}")

    variant_rows = []
    simplified_cache = {}

    def get_simplified(eps):
        if eps not in simplified_cache:
            t = time.time()
            simplified_cache[eps] = simplify(segs, eps)
            log(f"  simplify eps={eps}m: points "
                f"{len(segs.pts)//2} -> {len(simplified_cache[eps].pts)//2} "
                f"({time.time()-t:.1f}s)")
        return simplified_cache[eps]

    if args.variants:
        for min_rank, eps, qlat, qlon, label in [
                (0, 0, 1, 1, "all ranks, raw geometry"),
                (0, 4, 1, 1, "all ranks, eps 4m"),
                (0, 10, 1, 1, "all ranks, eps 10m"),
                (0, 4, 2, 3, "all ranks, eps 4m, ~2m quantisation"),
                (1, 4, 1, 1, "rank>=1 (excl. other), eps 4m"),
                (2, 0, 1, 1, "rank>=2 tertiary+, raw geometry"),
                (2, 4, 1, 1, "rank>=2 tertiary+, eps 4m"),
                (2, 10, 1, 1, "rank>=2 tertiary+, eps 10m")]:
            s = get_simplified(eps)
            raw, kept, kept_pts = encode_segments(s, min_rank, qlat, qlon)
            variant_rows.append({
                "variant": label, "segments": kept,
                "points": kept_pts,
                "rawBytes": len(raw), "gzipBytes": len(gz(raw))})
            log(f"  variant {label}: segs={kept} raw={len(raw)} "
                f"gz={len(gz(raw))}")

    filled = infer_camera_limits(cameras, segs)
    cam_meta["camerasLimitInferredFromRoad"] = filled
    cam_meta["camerasLimitKnownAfter"] = sum(
        1 for c in cameras if c["limit"] > 0)
    log(f"  camera limits inferred from road: {filled}")
    chosen = get_simplified(args.simplify_m)
    seg_raw, seg_kept, seg_kept_pts = encode_segments(chosen, args.min_rank)
    sections = {
        "cameras": section_cameras(cameras),
        "cameras2": section_cameras2(cameras),
        "zones": section_zones(zones),
        "stations": section_stations(stations),
        "segments": seg_raw,
        "parking": section_parking(parking),
        "pois": section_pois(pois),
    }
    counts = {"cameras": len(cameras), "zones": len(zones),
              "stations": len(stations),
              "fuelStations": sum(1 for s in stations if not s["charging"]),
              "chargingStations": sum(1 for s in stations if s["charging"]),
              "segments": seg_kept, "segmentPoints": seg_kept_pts,
              "parkingAreas": len(parking),
              "pois": len(pois)}
    header = {
        "format": "VOSDPK01", "version": 2, "country": "NL",
        "builtAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "osmTimestamp": cam_meta.get("osmTimestamp"),
        "grid": {"lat0": LAT0, "lon0": LON0, "cellLat": CELL_LAT,
                 "cellLon": CELL_LON, "width": GRID_W, "height": GRID_H},
        "segmentParams": {"minRank": args.min_rank,
                          "simplifyM": args.simplify_m, "quantE5": [1, 1]},
        "counts": counts,
        "attribution": ("© OpenStreetMap contributors (ODbL) via Overpass; "
                        "RDW Open Data Parkeren (CC-0)"),
        "sections": [],
    }
    blobs = []
    for name, raw in sections.items():
        blob = gz(raw)
        blobs.append(blob)
        header["sections"].append({
            "name": name, "rawBytes": len(raw), "gzipBytes": len(blob),
            "sha256Raw": hashlib.sha256(raw).hexdigest()})
    header_json = json.dumps(header, ensure_ascii=False).encode()
    pack = (b"VOSDPK01" + len(header_json).to_bytes(4, "little")
            + header_json + b"".join(blobs))

    if args.out.endswith(".vdp"):
        out_dir, pack_name = os.path.dirname(args.out) or ".", \
            os.path.basename(args.out)
    else:
        out_dir, pack_name = args.out, "vosdrive-nl.vdp"
    os.makedirs(out_dir, exist_ok=True)
    pack_path = os.path.join(out_dir, pack_name)
    with open(pack_path, "wb") as f:
        f.write(pack)
    if args.mini_out:
        mini_sections = {"cameras": sections["cameras"],
                         "cameras2": sections["cameras2"],
                         "zones": sections["zones"]}
        mini_header = dict(header)
        mini_header["sections"] = []
        mini_blobs = []
        for name, raw in mini_sections.items():
            blob = gz(raw)
            mini_blobs.append(blob)
            mini_header["sections"].append({
                "name": name, "rawBytes": len(raw),
                "gzipBytes": len(blob),
                "sha256Raw": hashlib.sha256(raw).hexdigest()})
        mh = json.dumps(mini_header, ensure_ascii=False).encode()
        with open(args.mini_out, "wb") as f:
            f.write(b"VOSDPK01" + len(mh).to_bytes(4, "little") + mh
                    + b"".join(mini_blobs))
        log(f"mini pack: {args.mini_out}")
    manifest = dict(header)
    manifest.update({
        "file": pack_name, "packBytes": len(pack),
        "packSha256": hashlib.sha256(pack).hexdigest(),
        "buildSeconds": round(time.time() - t_start, 1),
        "fetchSeconds": round(stats["fetch_seconds"], 1),
        "fetchRequests": stats["fetch_requests"],
        "rawSourceBytes": stats["raw_bytes"],
        "segmentCounters": seg_counters,
        "parkingCounters": park_counters,
        "cameraMeta": cam_meta,
        "variants": variant_rows,
    })
    with open(os.path.join(out_dir, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=1, ensure_ascii=False)
    log(f"pack: {pack_path} {len(pack)} bytes "
        f"sha256={manifest['packSha256'][:16]}...")
    for s in header["sections"]:
        log(f"  {s['name']}: raw={s['rawBytes']} gz={s['gzipBytes']}")
    log(f"counts={counts}")
    log(f"build {manifest['buildSeconds']}s "
        f"(fetch {manifest['fetchSeconds']}s, "
        f"{stats['fetch_requests']} requests)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
