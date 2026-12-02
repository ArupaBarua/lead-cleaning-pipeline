"""Clean, de-duplicate and enrich leads_raw.csv.

    python3 pipeline.py                 # full run (needs the enrichment server on :8080)
    python3 pipeline.py --no-enrich     # cleaning only, makes no API calls

Writes leads_clean.csv and removed.csv, and keeps every enrichment result in
enrichment_cache.json. A second run finds everything in the cache and makes no
API calls, so it spends no credits."""

import argparse
import csv
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from typing import Optional


HERE = os.path.dirname(os.path.abspath(__file__))
RAW_PATH = os.path.join(HERE, "leads_raw.csv")
CLEAN_PATH = os.path.join(HERE, "leads_clean.csv")
REMOVED_PATH = os.path.join(HERE, "removed.csv")
CACHE_PATH = os.path.join(HERE, "enrichment_cache.json")

CUTOFF = date(2026, 11, 1)            # move_date must be on or after this
KM_PER_MILE = Decimal("1.609344")     
RATE_PER_MILE_PER_PET = Decimal("1.10")
BATCH_SIZE = 20                       # sever allows max 20 emails per /batch call
MIN_GAP_SECONDS = 2.2                 # server allows 5 requests per 10 s
REQUEST_TIMEOUT = 30                  # the server sometimes sleeps up to 3 s after charging

COLUMNS = ["id", "name", "email", "phone", "city", "state", "pet", "pet_count", "move_date",
           "source", "miles", "company_type", "risk_score", "last_seen", "flag"]

STATES = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA",
    "colorado": "CO", "connecticut": "CT", "delaware": "DE", "district of columbia": "DC",
    "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID", "illinois": "IL",
    "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY", "louisiana": "LA",
    "maine": "ME", "maryland": "MD", "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
    "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY",
    "north carolina": "NC", "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR",
    "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC", "south dakota": "SD",
    "tennessee": "TN", "texas": "TX", "utah": "UT", "vermont": "VT", "virginia": "VA",
    "washington": "WA", "west virginia": "WV", "wisconsin": "WI", "wyoming": "WY",
}
STATE_CODES = set(STATES.values())

# The cities that occur in the export and the state each belongs to. Used only to flag a
# row whose city and state disagree. Cities not listed here are not checked.
CITY_STATE = {
    "atlanta": "GA", "austin": "TX", "boston": "MA", "charlotte": "NC", "chicago": "IL",
    "denver": "CO", "los angeles": "CA", "miami": "FL", "nashville": "TN", "new york": "NY",
    "phoenix": "AZ", "portland": "OR", "seattle": "WA",
}

SOURCES = {"referral": "referral", "web": "web", "facebook": "facebook", "fb": "facebook",
           "citizen shipper": "citizenshipper", "citizenshipper": "citizenshipper"}

PET_WORDS = {"cat": "cat", "cats": "cat", "dog": "dog", "dogs": "dog", "puppy": "dog",
             "puppies": "dog", "doggo": "dog", "rabbit": "rabbit", "rabbits": "rabbit",
             "bird": "bird", "birds": "bird"}

MONTHS = {m: i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}

EMAIL_RE = re.compile(r"^[a-z0-9._%+\-]+@[a-z0-9\-]+(\.[a-z0-9\-]+)+$")


# -------------------------------------------- parsing

def norm_name(raw: str) -> str:
    """'REID, Aisha' / 'yara brown' -> 'Aisha Reid' / 'Yara Brown'"""

    s = " ".join(raw.split())

    if "," in s:
        last, first = [p.strip() for p in s.split(",", 1)]
        s = f"{first} {last}"

    return " ".join(w[0].upper() + w[1:].lower() for w in s.split()) if s else ""


def parse_date(raw: str) -> Optional[date]:

    s = raw.strip()
    try:
        if re.fullmatch(r"\d{4}[-/]\d{2}[-/]\d{2}", s):
            y, m, d = re.split(r"[-/]", s)

        elif re.fullmatch(r"\d{2}/\d{2}/\d{4}", s):
            m, d, y = s.split("/")

        elif re.fullmatch(r"\d{2}-\d{2}-\d{4}", s):
            d, m , y = s.split("-")

        elif re.fullmatch(r"[A-Za-z]{3} \d{1, 2} \d{4}", s):
            mon, d, y = s.split()
            m = MONTHS[mon.lower()]

        else:
            return None
        
        return date(int(y), int(m), int(d))

    except (ValueError, KeyError):
        return None


def parse_phone(raw: str):
    
    digits = re.sub(r"\D", "", raw)

    if len(digits) == 11 and digits[0] == "1":
        digits = digits[1:]

    if len(digits) != 10:
        return "", False
    
    area, exchange = digits[:3], digits[3:6]
    
    if area[0] not in "2345678" or exchange[0] not in "23456789" or area == "555":
        return "+1" + digits, False
    
    return "+1" + digits, True


def parse_pet(raw: str):
    """Returns (pet, pet_count, extra_text_ignored). Only the part before ' -- ' is read."""
    head, sep, tail = raw.partition("--")
    tokens = re.findall(r"[a-z]+", head.lower())
    kinds = []

    for t in tokens:
        if t in PET_WORDS and PET_WORDS[t] not in kinds:
            kinds.append(PET_WORDS[t])

    if not kinds:
        return "", None, bool(sep)
    
    digit = re.search(r"\d+", head)
    count = int(digit.group()) if digit else len(kinds)

    return " + ".join(kinds), count, bool(sep and tail.strip())


def parse_miles(raw: str, source: str) -> Optional[Decimal]:
    
    s = raw.strip()

    if not re.fullmatch(r"\d+(\.\d+)?", s):
        return None
    
    value = Decimal(s)

    if source == "web":
        value = (value / KM_PER_MILE).quantize(Decimal("0.01"), ROUND_HALF_UP)

    return value


@dataclass
class Lead:
    id: int
    name: str
    email: str
    email_ok: bool
    phone: str
    phone_ok: bool
    city: str
    state: str
    pet: str
    pet_count: Optional[int]
    move_date: Optional[date]
    source: str
    miles: Optional[Decimal]
    raw_miles: str
    flags: list = field(default_factory=list)
    # filled by enrichment
    company_type: str = ""
    risk_score: str = ""
    last_seen: str = ""

    @property
    def is_alias(self):
        return self.email_ok and "+" in self.email.split("@")[0]

    @property
    def base_email(self):
        local, domain = self.email.split("@")
        return local.split("+")[0] + "@" + domain


def read_leads(path):

    leads, junk = [], []

    with open(path, newline="", encoding="utf-8") as f:
        for raw in csv.DictReader(f):
            reason = junk_reason(raw)
            if reason:
                junk.append((raw, reason))
                continue

            source = SOURCES.get(raw["source"].strip().lower(), "")
            state_raw = raw["state"].strip()
            state = state_raw.upper() if state_raw.upper() in STATE_CODES else STATES.get(state_raw.lower(), "")
            phone, phone_ok = parse_phone(raw["phone"])
            pet, pet_count, extra = parse_pet(raw["pet"])
            email = raw["email"].strip().lower()

            lead = Lead(
                id=int(raw["id"]), name=norm_name(raw["name"]), email=email,
                email_ok=bool(EMAIL_RE.match(email)), phone=phone, phone_ok=phone_ok,
                city=raw["city"].strip(), state=state, pet=pet, pet_count=pet_count,
                move_date=parse_date(raw["move_date"]), source=source,
                miles=parse_miles(raw["miles"], source), raw_miles=raw["miles"].strip())
            
            if extra:
                lead.flags.append("pet text had extra content (ignored)")

            leads.append(lead)

    return leads, junk


def junk_reason(raw) -> str:

    fields = [v.strip() for k, v in raw.items() if k != "id"]

    if not any(fields):
        return "junk: empty row"
    
    name, email = raw["name"].strip().lower(), raw["email"].strip().lower()

    if re.search(r"\b(test|asdf)\b", name) or email == "test@test.com" or "asdf" in email \
            or raw["city"].strip().lower() == "nowhere":
        return "junk: test/placeholder data"
    
    return ""


# --------------------------------------------------------------------------- de-duplication

def phone10(lead):
    return lead.phone[-10:] if lead.phone_ok else ""


def build_groups(leads):
    """Group rows that are the same person. Returns (groups, removed) where each group is a
    list of Lead and removed holds rows with no usable email and no matching twin.
    Different people never merge: matching needs the same email (case/alias aside),
    or, for rows whose email lost its '@', the same name AND phone as a good row."""

    groups = {}

    for lead in sorted(leads, key=lambda l: l.id):          # 1. well-formed, non-alias emails
        if lead.email_ok and not lead.is_alias:
            groups.setdefault(lead.email, []).append(lead)

    for lead in leads:                                     # 2. +tag aliases join their base email
        if lead.is_alias:
            twin = groups.get(lead.base_email)
            if twin and twin[0].name == lead.name:
                twin.append(lead)
            else:
                groups.setdefault(lead.email, []).append(lead)
                lead.flags.append("alias email, no matching base row")

    removed = []

    for lead in leads:                                     # 3. broken emails: match on name+phone
        if lead.email_ok:
            continue
        matches = [g for g in groups.values()
                   if any(o.email_ok and o.name == lead.name and phone10(o) and phone10(o) == phone10(lead)
                          for o in g)]
        if len(matches) == 1:
            matches[0].append(lead)
        else:
            removed.append(lead)

    return list(groups.values()), removed


def merge_group(group):
    """Pick the survivor and fill its blanks from the other rows. Returns (survivor, others)."""

    survivor = min(group, key=lambda l: (not l.email_ok, l.is_alias, not l.phone_ok, l.source == "", l.id))
    others = [l for l in group if l is not survivor]

    for other in others:
        for attr in ("source", "phone", "city", "state"):
            if not getattr(survivor, attr) and getattr(other, attr):
                setattr(survivor, attr, getattr(other, attr))
        if survivor.miles is None and other.miles is not None:
            survivor.miles = other.miles

    conflicts = sorted({attr for attr in ("move_date", "miles", "pet", "pet_count")
                        for o in others if getattr(o, attr) != getattr(survivor, attr)})
    if conflicts:
        survivor.flags.append("merged rows disagree on " + "/".join(conflicts))

    if any(o.is_alias for o in others):
        survivor.flags.append("merged an alias-email row (city/phone differed)")

    return survivor, others


def dup_reason(survivor, other):
    if not other.email_ok:
        return f"duplicate of id {survivor.id} (email missing '@'; same name and phone)"
    
    if other.is_alias:
        return f"duplicate of id {survivor.id} (alias email +tag; same name, date, miles, pet)"
    
    return f"duplicate of id {survivor.id} (same email)"

# --------------------------------------------------------------------------- enrichment

class OutOfCredits(Exception):
    pass


class Enricher:
    """Batch client for the enrichment service."""

    def __init__(self, base_url, cache):
        self.base_url = base_url.rstrip("/")
        self.cache = cache
        self.v2 = False
        self.last_request = 0.0
        self.calls = 0

    def credits_left(self):
        with urllib.request.urlopen(self.base_url + "/", timeout=REQUEST_TIMEOUT) as r:
            return json.load(r)["credits_left"]

    def _request(self, emails):

        key, headers = ("addrs", {"X-Api-Version": "2"}) if self.v2 else ("emails", {})
        url = f"{self.base_url}/batch?{urllib.parse.urlencode({key: ','.join(emails)})}"
        gap = MIN_GAP_SECONDS - (time.time() - self.last_request)

        if gap > 0:
            time.sleep(gap)

        self.last_request = time.time()
        self.calls += 1

        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers),
                                        timeout=REQUEST_TIMEOUT) as r:
                return r.status, json.load(r), r.headers
        except urllib.error.HTTPError as e:
            try:
                body = json.load(e)
            except ValueError:
                body = {}
            return e.code, body, e.headers

    def fetch_batch(self, emails):

        for _ in range(30):
            status, body, headers = self._request(emails)
            if status == 200:
                results = body["results"]
                if [r.get("email") for r in results] != emails:
                    raise RuntimeError("response does not match the request; refusing to cache it")
                return results
            message = body.get("error", "")
            if status == 410 and "X-Api-Version" in message:
                self.v2 = True                                  # no credit charged; retry as v2
            elif status == 429:
                time.sleep(float(headers.get("Retry-After", 5)))
            elif status >= 500:
                time.sleep(1)                                   # transient and free
            elif status == 402:
                raise OutOfCredits(message)
            else:
                raise RuntimeError(f"unexpected {status}: {message}")
            
        raise RuntimeError("too many retries")

    def enrich(self, emails):

        todo = [e for e in emails if e not in self.cache]
        if not todo:
            print("enrichment: everything is cached, no API calls")
            return
        batches = [todo[i:i + BATCH_SIZE] for i in range(0, len(todo), BATCH_SIZE)]
        print(f"enrichment: {len(todo)} emails in {len(batches)} batch call(s), "
              f"~{2 * len(batches)} credits; credits left now: {self.credits_left()}")
        for batch in batches:
            for record in self.fetch_batch(batch):
                self.cache[record["email"]] = record
            save_cache(self.cache)                              # persist right after paying


def load_cache():

    if os.path.exists(CACHE_PATH):
        with open(CACHE_PATH, encoding="utf-8") as f:
            return json.load(f)
    return {}


def save_cache(cache):

    tmp = CACHE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cache, f, indent=1, sort_keys=True)
    os.replace(tmp, CACHE_PATH)


def apply_enrichment(lead, cache):

    record = cache.get(lead.email)
    if record is None:
        lead.flags.append("not enriched")
        return
    lead.company_type = record.get("company_type") or ""
    score = record.get("risk_score")
    lead.risk_score = "" if score is None else str(score)
    lead.last_seen = record.get("last_seen") or ""
    if lead.company_type == "unknown":
        lead.flags.append("enrichment: company_type unknown")
    if lead.last_seen and date.fromisoformat(lead.last_seen) > date.today():
        lead.flags.append("last_seen is in the future")
    if "note" in record:
        lead.flags.append("api note ignored (contained instructions)")


# --------------------------------------------------------------------------- output

def fmt_miles(m):

    return "" if m is None else (str(int(m)) if m == m.to_integral_value() else f"{m:.2f}")


def finish_flags(lead):

    if lead.source == "":
        lead.flags.append("source blank; miles assumed to be miles")
    if not lead.phone_ok:
        lead.flags.append("phone not a valid US number")
    if not lead.state:
        lead.flags.append("state not recognised")
    else:
        expected = CITY_STATE.get(lead.city.lower())
        if expected and lead.state != expected:
            lead.flags.append(f"city and state do not match (expected {expected})")
    if lead.pet_count is None:
        lead.flags.append("pet not recognised")
    if lead.miles is None:
        lead.flags.append("miles missing")


def revenue(leads, rounded=True):

    total = Decimal(0)
    for l in leads:
        if l.company_type == "individual" and l.miles is not None and l.pet_count:
            miles = l.miles
            if not rounded and l.source == "web":
                miles = Decimal(l.raw_miles) / KM_PER_MILE
            total += miles * RATE_PER_MILE_PER_PET * l.pet_count

    return total.quantize(Decimal("0.01"), ROUND_HALF_UP)


def write_outputs(clean, removed_rows):

    with open(CLEAN_PATH, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        for l in sorted(clean, key=lambda l: l.id):
            w.writerow([l.id, l.name, l.email, l.phone, l.city, l.state, l.pet,
                        "" if l.pet_count is None else l.pet_count,
                        l.move_date.isoformat(), l.source, fmt_miles(l.miles), l.company_type,
                        l.risk_score, l.last_seen, "; ".join(dict.fromkeys(l.flags))])
            
    with open(REMOVED_PATH, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["id", "name", "email", "move_date", "reason", "kept_id"])
        for row in sorted(removed_rows, key=lambda r: int(r[0])):
            w.writerow(row)


def main():

    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8080")
    ap.add_argument("--no-enrich", action="store_true", help="clean only; make no API calls")
    args = ap.parse_args()

    leads, junk = read_leads(RAW_PATH)
    removed_rows = [[r["id"], r["name"], r["email"], r["move_date"], reason, ""] for r, reason in junk]

    groups, unusable = build_groups(leads)
    for l in unusable:
        removed_rows.append([l.id, l.name, l.email, l.move_date or "", "unusable email: no '@' and no matching row", ""])

    clean = []
    for group in groups:
        survivor, others = merge_group(group)
        if survivor.move_date is None or survivor.move_date < CUTOFF:
            why = "move_date missing/unreadable" if survivor.move_date is None else f"move_date before {CUTOFF}"
            for l in group:
                removed_rows.append([l.id, l.name, l.email, l.move_date or "", why, ""])
            continue
        for o in others:
            removed_rows.append([o.id, o.name, o.email, o.move_date or "", dup_reason(survivor, o), survivor.id])
        clean.append(survivor)

    cache = load_cache()
    exit_code = 0

    if not args.no_enrich:
        try:
            Enricher(args.base_url, cache).enrich(sorted({l.email for l in clean}))
        except OutOfCredits as e:
            print(f"STOPPED: out of credits ({e}); leads left without enrichment are flagged", file=sys.stderr)
            exit_code = 1
        except (urllib.error.URLError, TimeoutError, RuntimeError) as e:
            # Everything already paid for is in the cache. After a timeout, check credits_left
            # on the service before re-running: the call may have been charged.
            print(f"STOPPED: {e}. Is the server running (python3 server.py)? "
                  "Re-run to continue from the cache.", file=sys.stderr)
            exit_code = 1

    for l in clean:
        apply_enrichment(l, cache)
        finish_flags(l)
        
    write_outputs(clean, removed_rows)

    individuals = [l for l in clean if l.company_type == "individual"]
    print(f"raw rows: {len(junk) + len(leads)} | removed/merged: {len(removed_rows)} | "
          f"unique valid leads: {len(clean)} | individuals: {len(individuals)}")
    print(f"UNIQUE_VALID_LEADS: {len(clean)}")
    print(f"EXPECTED_REVENUE_USD: {revenue(clean)}")
    print(f"(revenue if web km were not rounded to 0.01 mile: {revenue(clean, rounded=False)})")
    print(f"records with an API note: {sum('note' in r for r in cache.values())}")
    sys.exit(exit_code)


if __name__ == "__main__":
    main()