
from pathlib import Path
from datetime import date, datetime, timedelta, timezone
from collections import Counter
from html import unescape
import xml.etree.ElementTree as ET
import json
import re

# ==========================================
# BEÁLLÍTÁSOK
# ==========================================

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "docs" / "reports"
CHARTS = REPORTS / "charts"
OUTPUT = ROOT / "docs" / "data" / "dashboard-summary.json"

WEEKS = 12

REGIONS = [
    "Európai Unió",
    "Ukrajna",
    "Balkán",
    "Közel-Kelet",
    "Kelet-Európa / orosz–ukrán térség",
    "Európa – egyéb",
    "Egyéb térségek",
]

TOTAL_PATTERN = re.compile(
    r'<div class="label">\s*Mai események száma\s*</div>'
    r'\s*<div class="big">\s*([\d\s]+)\s*</div>',
    re.IGNORECASE,
)

REGION_PATTERN = re.compile(
    r'<div class="region-summary">\s*'
    r'<h3>(.*?)</h3>\s*<p>\s*'
    r'Azonosított események száma:\s*'
    r'<strong>([\d\s]+)</strong>',
    re.IGNORECASE | re.DOTALL,
)


# ==========================================
# SEGÉDFÜGGVÉNYEK
# ==========================================

def clean_text(value):
    value = unescape(value)
    value = re.sub(r"<[^>]+>", "", value)
    return " ".join(value.split())


def parse_number(value):
    return int(re.sub(r"\s+", "", value))


def date_range(start, end):
    return [
        start + timedelta(days=i)
        for i in range((end - start).days + 1)
    ]


def percentage_change(current, previous):
    if current is None or previous is None:
        return None

    if previous == 0:
        return None

    return round(
        (current - previous) / previous * 100,
        2
    )


# ==========================================
# TÁMADÁSTÍPUSOK KIOLVASÁSA SVG-BŐL
# ==========================================

def read_attack_types(report_date):

    path = CHARTS / f"{report_date}-event-types.svg"

    if not path.exists():
        return None

    try:
        root = ET.parse(path).getroot()

        labels = {}
        values = {}

        for node in root.iter():

            if node.tag.split("}")[-1] != "text":
                continue

            content = clean_text(
                "".join(node.itertext())
            )

            y = node.attrib.get("y")

            if y is None:
                continue

            y = round(float(y), 2)

            if node.attrib.get("text-anchor") == "end":
                labels[y] = content

            elif re.fullmatch(r"[\d\s]+", content):
                values[y] = parse_number(content)

        result = {}

        for y, label in labels.items():

            if y in values and label:
                result[label] = values[y]

        return result if result else None

    except Exception as exc:

        print(f"SVG hiba: {path.name}: {exc}")

        return None


# ==========================================
# NAPI HTML-JELENTÉS FELDOLGOZÁSA
# ==========================================

def read_report(path):

    report_date = path.stem

    try:
        date.fromisoformat(report_date)

        html = path.read_text(
            encoding="utf-8",
            errors="replace"
        )

        total_match = TOTAL_PATTERN.search(html)

        if not total_match:
            print(f"Nincs eseményszám: {path.name}")
            return None

        total = parse_number(total_match.group(1))

        regions = {}

        for name, value in REGION_PATTERN.findall(html):

            name = clean_text(name)

            regions[name] = parse_number(value)

        attack_types = read_attack_types(report_date)

        regions_valid = (
            bool(regions)
            and sum(regions.values()) == total
        )

        types_valid = (
            attack_types is not None
            and sum(attack_types.values()) == total
        )

        warnings = []

        if not regions_valid:
            warnings.append(
                "Hiányos vagy eltérő regionális összesítés"
            )

        if not types_valid:
            warnings.append(
                "Hiányos vagy eltérő támadástípus-összesítés"
            )

        return {
            "date": report_date,
            "total": total,
            "regions": regions,
            "attack_types": attack_types,
            "regions_valid": regions_valid,
            "attack_types_valid": types_valid,
            "warnings": warnings,
            "source": f"reports/{path.name}",
        }

    except Exception as exc:

        print(f"HTML hiba: {path.name}: {exc}")

        return None


# ==========================================
# ÖSSZES NAPI JELENTÉS BEOLVASÁSA
# ==========================================

def load_reports():

    records = {}

    for path in sorted(REPORTS.glob("*.html")):

        if not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}",
            path.stem
        ):
            continue

        record = read_report(path)

        if record is not None:
            records[record["date"]] = record

    return records


# ==========================================
# IDŐSZAKOS ÖSSZESÍTÉS
# ==========================================

def summarize_period(records, start, end):

    days = date_range(start, end)

    available = [
        records[d.isoformat()]
        for d in days
        if d.isoformat() in records
    ]

    missing = [
        d.isoformat()
        for d in days
        if d.isoformat() not in records
    ]

    regional = Counter()
    attack_types = Counter()

    region_days = 0
    type_days = 0

    for record in available:

        if record["regions_valid"]:
            regional.update(record["regions"])
            region_days += 1

        if record["attack_types_valid"]:
            attack_types.update(record["attack_types"])
            type_days += 1

    total = (
        sum(r["total"] for r in available)
        if available else None
    )

    expected = len(days)
    complete = len(available) == expected

    return {
        "start": start.isoformat(),
        "end": end.isoformat(),

        "total": total,

        "complete_total": total if complete else None,

        "regions": dict(regional),
        "attack_types": dict(attack_types),

        "days_expected": expected,
        "days_available": len(available),

        "region_days_available": region_days,
        "attack_type_days_available": type_days,

        "complete": complete,

        "regions_complete": region_days == expected,

        "attack_types_complete": type_days == expected,

        "coverage_pct": round(
            len(available) / expected * 100,
            1
        ),

        "missing_dates": missing,
    }


# ==========================================
# 12 LEZÁRT HÉT ÖSSZESÍTÉSE
# ==========================================

def build_weekly(records, reference_date):

    current_monday = (
        reference_date
        - timedelta(days=reference_date.weekday())
    )

    result = []

    for offset in range(WEEKS, 0, -1):

        start = (
            current_monday
            - timedelta(weeks=offset)
        )

        end = start + timedelta(days=6)

        row = summarize_period(
            records,
            start,
            end
        )

        iso = start.isocalendar()

        row["year"] = iso.year
        row["week"] = iso.week
        row["label"] = f"{iso.year}-W{iso.week:02d}"

        result.append(row)

    for i, row in enumerate(result):

        row["change_pct"] = (
            percentage_change(
                row["complete_total"],
                result[i - 1]["complete_total"]
            )
            if i > 0 else None
        )

    return result


# ==========================================
# DIAGRAMOK ADATSORAI
# ==========================================

def build_series(weekly, region_names, type_names):

    return {

        "labels": [
            row["label"] for row in weekly
        ],

        "global": [
            row["complete_total"]
            for row in weekly
        ],

        "global_observed": [
            row["total"]
            for row in weekly
        ],

        "coverage_pct": [
            row["coverage_pct"]
            for row in weekly
        ],

        "regions": {
            name: [
                row["regions"].get(name, 0)
                if row["regions_complete"]
                else None
                for row in weekly
            ]
            for name in region_names
        },

        "attack_types": {
            name: [
                row["attack_types"].get(name, 0)
                if row["attack_types_complete"]
                else None
                for row in weekly
            ]
            for name in type_names
        },
    }


# ==========================================
# FŐPROGRAM
# ==========================================

def main():

    records = load_reports()

    if not records:
        raise RuntimeError(
            "Nem található feldolgozható napi jelentés."
        )

    dates = sorted(records)

    latest_date = date.fromisoformat(dates[-1])

    today = datetime.now(timezone.utc).date()

    reference_date = min(
        today,
        latest_date + timedelta(days=1)
    )

    weekly = build_weekly(
        records,
        reference_date
    )

    last_30_days = summarize_period(
        records,
        latest_date - timedelta(days=29),
        latest_date
    )

    last_7_days = summarize_period(
        records,
        latest_date - timedelta(days=6),
        latest_date
    )

    region_names = list(REGIONS)

    type_names = set()

    for record in records.values():

        for name in record["regions"]:

            if name not in region_names:
                region_names.append(name)

        if record["attack_types_valid"]:

            type_names.update(
                record["attack_types"].keys()
            )

    type_names = sorted(type_names)

    series = build_series(
        weekly,
        region_names,
        type_names
    )

    latest_week = weekly[-1]

    current_monday = (
        reference_date
        - timedelta(days=reference_date.weekday())
    )

    current_week = (
        summarize_period(
            records,
            current_monday,
            latest_date
        )
        if latest_date >= current_monday
        else None
    )

    output = {

        "schema_version": "1.0",

        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),

        "monitor": "Global Armed Incidents Monitor",

        "source": {
            "reports": "docs/reports/",
            "attack_types": "docs/reports/charts/",
        },

        "methodology": (
            "A napi jelentésekben szereplő deduplikált "
            "incidensszámok összesítése. "
            "Nem függetlenül igazolt támadásszámok. "
            "A hiányzó jelentések nem nulla eseményt jelentenek."
        ),

        "history": {
            "first_date": dates[0],
            "latest_date": dates[-1],
            "report_count": len(records),
            "days_with_region_data": sum(
                r["regions_valid"]
                for r in records.values()
            ),
            "days_with_attack_type_data": sum(
                r["attack_types_valid"]
                for r in records.values()
            ),
        },

        "latest_day": records[dates[-1]],

        "latest_week": latest_week,

        "current_week": current_week,

        "last_7_days": last_7_days,

        "last_30_days": last_30_days,

        "region_names": region_names,

        "attack_type_names": type_names,

        "weekly": weekly,

        "series": series,

        "daily": [
            records[d] for d in dates
        ],
    }

    OUTPUT.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary = OUTPUT.with_suffix(".json.tmp")

    temporary.write_text(
        json.dumps(
            output,
            ensure_ascii=False,
            indent=2,
            allow_nan=False
        ),
        encoding="utf-8"
    )

    temporary.replace(OUTPUT)

    print("=" * 55)
    print("DASHBOARD SUMMARY ELKÉSZÜLT")
    print("=" * 55)

    print(f"Feldolgozott jelentések: {len(records)}")
    print(f"Első adatnap: {dates[0]}")
    print(f"Utolsó adatnap: {dates[-1]}")
    print(f"Régiók száma: {len(region_names)}")
    print(f"Támadástípusok: {len(type_names)}")

    print(
        "Teljes hetek: "
        f"{sum(r['complete'] for r in weekly)}/{WEEKS}"
    )

    print(f"Kimenet: {OUTPUT}")
    print(f"Fájlméret: {OUTPUT.stat().st_size / 1024:.1f} KB")


if __name__ == "__main__":
    main()
