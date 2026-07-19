"""
check_feedback_robustness.py — drie toetsen n.a.v. de beoordelaarsfeedback op v7.
Zie logs/2026-06-11_feedback_robustness.md voor duiding van de uitkomsten.

A. Figuur 2: gevoeligheid van de decompositie naar transactietype.
   Meet hoeveel dieren op tabletten staan met meer dan één transactiewerkwoord
   (waar de voorrangsregel "laatste werkwoord wint" het type bepaalt) en geeft
   onder- en bovengrenzen voor "11% externe aanvoer" en "intern ruim de helft".
B. §4.1: overlevingsgecorrigeerde doorzet. Reproduceert het dagcorpus per
   venster, bepaalt de grootste zijde (i3-dab5) en rekent door wat
   overlevingsfracties van 10/15/20% voor het unieke jaaraantal betekenen.
C. Figuur 4: ruisband onder clustering. (1) Kish-correctie voor zelfde-dag-
   clusters; (2) bootstrap met regeringsjaar als blok; (3) kritische
   dispersiefactor per piek.

Pure Python 3, geen externe afhankelijkheden. Leest alleen; schrijft niets.
Draaien vanuit cdli_data/: python3 check_feedback_robustness.py
"""
import csv, sys, re, random
from collections import Counter, defaultdict
from pathlib import Path

csv.field_size_limit(10**9)

from drehem import config
from drehem.extract import strip_atf_damage  # alleen deze functie

# Gepubliceerde (mei 2026) extractie: de basis van de scriptiecijfers in §3.1
tablets = list(csv.DictReader(open(config.THESIS_EXTRACTED_PUBLISHED, encoding="utf-8")))

RULE = {"transfer": "idab",
        "sub_disbursement": "summary", "running_account": "summary",
        "deficit_account": "summary",
        "expenditure": "bazi",
        "delivery": "mukux", "royal_delivery": "mukux",
        "receipt": "szubati",
        "": "over", "regular_offering": "over", "birth_record": "over"}

def certain(r):
    return int(r["total_animals_certain"] or 0)

# ============================================================ A. FIGUUR 2
print("=" * 72)
print("A. FIGUUR 2 — gevoeligheid decompositie")
print("=" * 72)

totals = Counter()
for r in tablets:
    totals[RULE[r["transaction_type"]]] += certain(r)
corpus_total = sum(totals.values())
print(f"corpus_total = {corpus_total} (gepubliceerd: 1.853.614)")
for k, v in totals.most_common():
    print(f"  {k:8s} {v:>9,} = {v/corpus_total*100:5.2f} %")

translit = {}
with open(config.DATABASE_CSV, encoding="utf-8") as f:
    for row in csv.DictReader(f):
        t = row.get("transliteration") or ""
        if t:
            translit[row["id_text"]] = t

VERB_RE = {
    "delivery":    re.compile(r"mu-kux|mu-\[kux|mu-\[DU"),
    "transfer":    re.compile(r"i3-dab5"),
    "expenditure": re.compile(r"ba-an-zi|ba-zi"),
    "receipt":     re.compile(r"szu ba-ti"),
}

def verb_classes(tid):
    """Welke primaire transactiewerkwoorden komen (na schoonmaak) op het tablet voor?"""
    t = translit.get(tid)
    if t is None:
        return None
    present = set()
    for raw in t.split("\n"):
        line = raw.strip()
        if not line or line.startswith(("$", "@", "&", "#", ">")):
            continue
        cleaned = strip_atf_damage(line)
        for cls, rx in VERB_RE.items():
            if rx.search(cleaned) or (cls == "delivery" and rx.search(line)):
                present.add(cls)
    return present

buckets = defaultdict(int)
amb_detail = defaultdict(int)
for r in tablets:
    a = certain(r)
    if a == 0:
        continue
    cat = RULE[r["transaction_type"]]
    present = verb_classes(r["tablet_id"])
    if present is None:
        continue
    n = len(present)
    if n == 0:
        status = "structureel"   # type via secundaire patronen (sza3-bi-ta, nig2-ka9, ...)
    elif n == 1:
        status = "ondubbelzinnig"
    else:
        status = "meerduidig"
        amb_detail[(cat, frozenset(present))] += a
    buckets[(cat, status)] += a

print(f"\n{'cat':8s} {'ondubbelzinnig':>15s} {'meerduidig':>12s} {'structureel':>12s}")
for cat in ["idab", "summary", "bazi", "mukux", "szubati", "over"]:
    print(f"{cat:8s} {buckets[(cat,'ondubbelzinnig')]:>15,} "
          f"{buckets[(cat,'meerduidig')]:>12,} {buckets[(cat,'structureel')]:>12,}")

tot_amb = sum(v for (c, st), v in buckets.items() if st == "meerduidig")
print(f"\nmeerduidig totaal: {tot_amb:,} = {tot_amb/corpus_total*100:.1f} % van alle dieren")

muk = totals["mukux"]
muk_unamb = buckets[("mukux", "ondubbelzinnig")]
muk_gain = sum(v for (c, s), v in amb_detail.items() if c != "mukux" and "delivery" in s)
print(f"\nClaim '11% externe aanvoer':")
print(f"  toegewezen:  {muk/corpus_total*100:.2f} %")
print(f"  ondergrens:  {muk_unamb/corpus_total*100:.2f} % (alleen ondubbelzinnig)")
print(f"  bovengrens:  {(muk+muk_gain)/corpus_total*100:.2f} % (alle meerduidige met mu-kux erbij)")
print(f"  Liu-extreem: {(muk+totals['szubati'])/corpus_total*100:.2f} % (alle szu-ba-ti zouden mu-kux zijn)")

intern = totals["idab"] + totals["summary"]
idab_amb = buckets[("idab", "meerduidig")]
intern_gain = sum(v for (c, s), v in amb_detail.items()
                  if c not in ("idab", "summary") and "transfer" in s)
print(f"\nClaim 'intern ruim de helft' (idab+summary):")
print(f"  toegewezen: {intern/corpus_total*100:.2f} %")
print(f"  ondergrens: {(intern-idab_amb)/corpus_total*100:.2f} %")
print(f"  bovengrens: {(intern+intern_gain)/corpus_total*100:.2f} %")
print(f"  (summary-deel {totals['summary']/corpus_total*100:.2f} % is structureel herkend)")

print("\nmeerduidige combinaties (top 8, dieren):")
for (c, s), v in sorted(amb_detail.items(), key=lambda kv: -kv[1])[:8]:
    print(f"  toegewezen={c:8s} aanwezig={'+'.join(sorted(s)):38s} {v:>9,}")

# ============================================================ B. DOORZET
print("\n" + "=" * 72)
print("B. §4.1 — overlevingsgecorrigeerde doorzet")
print("=" * 72)

def clean_daily(t, m=500):
    return [x for x in t if x["has_summary_line"] == "0" and x["has_sza3_bi_ta"] == "0"
            and x["total_animals_certain"] and 0 < int(x["total_animals_certain"]) <= m
            and x["ruler"] and x["regnal_year"]]

clean = clean_daily(tablets)
print(f"gefilterd dagcorpus: {len(clean):,} tabletten")

ORDER = {"Šulgi": 0, "Amar-Suen": 1000, "Šū-Suen": 2000, "Ibbi-Suen": 3000}
def yk(r):
    try:
        return ORDER.get(r["ruler"], 9000) + int(r["regnal_year"])
    except ValueError:
        return None

for name, lo, hi, nyr in [("Š.46–AS.9", 46, 1009, 12), ("Š.44–ŠS.3", 44, 2003, 17)]:
    sel = [r for r in clean if (k := yk(r)) is not None and lo <= k <= hi]
    side = Counter()
    for r in sel:
        side[RULE[r["transaction_type"]]] += certain(r)
    tot = sum(side.values())
    mx = max(side["idab"], side["bazi"] + side["szubati"], side["mukux"])
    print(f"\nvenster {name}: {tot:,} dieren = {tot/nyr:,.0f}/jr")
    for k, v in side.most_common():
        print(f"   {k:8s} {v:>8,} ({v/nyr:>7,.0f}/jr)")
    print(f"   grootste zijde: {mx/nyr:,.0f}/jr; ketenfactor totaal/grootste zijde = {tot/mx:.2f}")
    print(f"   uniek per jaar bij overlevering s: ", end="")
    print(" | ".join(f"s={s:.0%}: {mx/nyr/s:,.0f}" for s in (0.10, 0.15, 0.20)))
    print(f"   'uniek < 77.000' vereist s > {mx/nyr/77000*100:.1f} %")

# ============================================================ C. FIGUUR 4
print("\n" + "=" * 72)
print("C. FIGUUR 4 — clustering en ruisband")
print("=" * 72)

DEITIES = [("{d}en-lil2", "Enlil"), ("{d}nin-lil2", "Ninlil"), ("{d}inanna", "Inanna"),
           ("{d}nanna", "Nanna"), ("{d}utu", "Utu"), ("{d}nin-urta", "Ninurta"),
           ("{d}nin-sun2", "Ninsun"), ("{d}nusku", "Nusku")]

dm = defaultdict(Counter)
clusters = defaultdict(Counter)
peryear = defaultdict(lambda: defaultdict(Counter))
uid = 0
for t in clean:
    if not t["divine_recipients"] or not t["month_number"]:
        continue
    try:
        m = int(t["month_number"])
    except ValueError:
        continue
    if not (1 <= m <= 12):
        continue
    y = yk(t)
    day = t["day"].strip() if t["day"] else ""
    for d_ in t["divine_recipients"].split("; "):
        d_ = d_.strip()
        dm[d_][m] += 1
        if day:
            key = (y, m, day)
        else:
            uid += 1
            key = ("solo", uid)
        clusters[d_][key] += 1
        peryear[d_][y][m] += 1

rows = [(atf, nl) for atf, nl in DEITIES if sum(dm[atf].values()) > 0]
HIGHLIGHT = [("Ninurta", 2), ("Enlil", 8), ("Ninlil", 8), ("Enlil", 12), ("Ninlil", 12),
             ("Nanna", 6), ("Nanna", 9), ("Nusku", 6), ("Ninsun", 10),
             ("Enlil", 1), ("Inanna", 10), ("Nanna", 12)]

years = sorted({yk(t) for t in clean if yk(t) is not None})
B = 4000
random.seed(42)
boot = {nl: defaultdict(list) for _, nl in rows}
peryear_mat = {nl: {y: [peryear[atf][y].get(m, 0) for m in range(1, 13)] for y in years}
               for atf, nl in rows}
for _ in range(B):
    sample = [random.choice(years) for _ in years]
    for atf, nl in rows:
        tot = [0] * 12
        for y in sample:
            row = peryear_mat[nl][y]
            for j in range(12):
                tot[j] += row[j]
        N = sum(tot)
        if N == 0:
            continue
        for j in range(12):
            boot[nl][j + 1].append(tot[j] / (N / 12))

def pct(lst, p):
    lst = sorted(lst)
    return lst[int(p / 100 * (len(lst) - 1))]

print(f"{'godheid':8s}{'mnd':>4s}{'ratio':>7s}{'n':>6s}{'n_eff':>7s}{'band':>7s}{'band_eff':>9s}"
      f"{'boot2.5%':>9s}{'boot97.5%':>10s}{'phi_crit':>9s}")
for atf, nl in rows:
    N = sum(dm[atf].values())
    sizes = list(clusters[atf].values())
    n_eff = sum(sizes) ** 2 / sum(s * s for s in sizes)
    for (nm, mo) in HIGHLIGHT:
        if nm != nl:
            continue
        v = dm[atf].get(mo, 0) / (N / 12)
        thr = 1 + 2 * (11.0 / N) ** 0.5
        thr_eff = 1 + 2 * (11.0 / n_eff) ** 0.5
        lo = pct(boot[nl][mo], 2.5)
        hi = pct(boot[nl][mo], 97.5)
        phi_crit = ((v - 1) / 2) ** 2 * N / 11 if v > 1 else float("nan")
        verdict = [w for ok, w in [(v >= thr, "band"), (v >= thr_eff, "band_eff"),
                                   (lo > 1, "boot>1")] if ok]
        print(f"{nl:8s}{mo:>4d}{v:>7.2f}{N:>6d}{n_eff:>7.0f}{thr:>7.2f}{thr_eff:>9.2f}"
              f"{lo:>9.2f}{hi:>10.2f}{phi_crit:>9.1f}  {'+'.join(verdict)}")

print("\nclustergrootte (zelfde dag) per godheid:")
for atf, nl in rows:
    sizes = list(clusters[atf].values())
    N = sum(sizes)
    n_eff = N ** 2 / sum(s * s for s in sizes)
    print(f"  {nl:8s} n={N:>5d}  clusters={len(sizes):>5d}  gem={N/len(sizes):4.2f}"
          f"  max={max(sizes):>3d}  n_eff={n_eff:6.0f}  deff={N/n_eff:4.2f}")

# ============================================================ extra: OIP 115
print("\n" + "=" * 72)
print("OIP 115 — onafhankelijkheid kantoortoets (feedbackpunt 5)")
print("=" * 72)
n = banzi = bazi = 0
for row in csv.DictReader(open(config.DATABASE_CSV, encoding="utf-8")):
    d = row.get("designation") or ""
    if not d.startswith("OIP 115"):
        continue
    t = row.get("transliteration") or ""
    if not t:
        continue
    n += 1
    if "ba-an-zi" in t:
        banzi += 1
    elif "ba-zi" in t:
        bazi += 1
print(f"OIP 115-tabletten met transliteratie: {n}; met ba-an-zi: {banzi}; met ba-zi: {bazi}")
