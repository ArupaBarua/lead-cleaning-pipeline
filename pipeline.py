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