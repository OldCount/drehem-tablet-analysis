"""
analyse_godheid_dieren.py — vergelijking van twee maatstaven voor figuur 4:

  A. attestaties  : aantal tabletten per maand waarop de godheid voorkomt
                    (de huidige maatstaf in scriptie §3.3)
  B. dieren       : aantal aan de godheid toegeschreven OFFER-dieren per maand
                    (kolom deity_offerings: occasionele/feestoffers, zonder de
                    vaste leveringen sa2-du11/tempeltransfers die in klompen
                    geboekt worden en het maandsignaal vertekenen)

Voor beide maatstaven wordt de verhouding tot het eigen maandgemiddelde
berekend. De ruisband voor de dierenmaatstaf komt uit een permutatietoets op
tabletniveau: de maandlabels van de bijdragende tabletten worden B keer
uniform hertrokken, waarna de 2,5e en 97,5e percentielen van de verhouding
de band vormen. Dat vangt de overdispersie op die ontstaat doordat één
tablet tientallen dieren kan dragen (de analytische 2-sigma-band van het
attestatiemodel is daarvoor te smal).

Gebruik:  python3 analyse_godheid_dieren.py
Leest:    drehem_extracted.csv (gepubliceerde basis, attestaties)
          drehem_extracted_NIEUW.csv (nieuwe kolommen)
Schrijft: rapport_godheid_dieren.md
"""
import csv
import random
from collections import Counter, defaultdict
from pathlib import Path

from drehem import config

HERE = Path(__file__).parent
PUBLISHED = config.THESIS_EXTRACTED_PUBLISHED
NIEUW = config.THESIS_EXTRACTED_CORRECTED
REPORT = config.DOCS_DIR / "rapport_godheid_dieren.md"

DEITIES = [("{d}en-lil2", "Enlil"), ("{d}nin-lil2", "Ninlil"), ("{d}inanna", "Inanna"),
           ("{d}nanna", "Nanna"), ("{d}utu", "Utu"), ("{d}nin-urta", "Ninurta"),
           ("{d}nin-sun2", "Ninsun"), ("{d}nusku", "Nusku")]
PREDICTED = {("Enlil", 1), ("Enlil", 7), ("Enlil", 8), ("Enlil", 12),
             ("Ninlil", 8), ("Ninlil", 12), ("Inanna", 10),
             ("Nanna", 6), ("Nanna", 9), ("Nanna", 12), ("Ninurta", 2)}
# Extra signalen uit §3.3 om opnieuw te toetsen
EXTRA_CELLS = [("Nusku", 6), ("Ninsun", 10)]
B = 2000
random.seed(42)


def load(path):
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def clean_daily(t, m=500):
    """Als fig_style_v3.clean_daily, plus uitsluiting van periodetabletten
    (month_span > 1): hun dieren beslaan meerdere maanden, zodat de
    tabletdatum niets over het seizoen zegt. De gepubliceerde CSV mist de
    kolom; daar geldt de oude definitie."""
    return [x for x in t if x["has_summary_line"] == "0" and x["has_sza3_bi_ta"] == "0"
            and x["total_animals_certain"] and 0 < int(x["total_animals_certain"]) <= m
            and x["ruler"] and x["regnal_year"]
            and int(x.get("month_span") or 1) == 1]


def month_of(row):
    try:
        m = int(row["month_number"])
    except (ValueError, KeyError):
        return 0
    return m if 1 <= m <= 12 else 0


def parse_alloc(s):
    """'3×{d}en-lil2; 2×{d}nin-lil2' → dict."""
    out = {}
    if not s:
        return out
    for part in s.split("; "):
        if "×" not in part:
            continue
        n, _, key = part.partition("×")
        try:
            out[key.strip()] = int(n)
        except ValueError:
            continue
    return out


def attestation_profile(rows, atf):
    per_month = Counter()
    for r in rows:
        m = month_of(r)
        if m and atf in [d.strip() for d in (r["divine_recipients"] or "").split("; ")]:
            per_month[m] += 1
    return per_month


def animal_profile(rows, atf, col="deity_offerings"):
    """[(maand, dieren, tablet_id)] per tablet met toewijzing > 0."""
    contrib = []
    for r in rows:
        m = month_of(r)
        if not m:
            continue
        n = parse_alloc(r.get(col, "")).get(atf, 0)
        if n > 0:
            contrib.append((m, n, r["tablet_id"]))
    return contrib


def provisions_for(rows, atf):
    """Som van vaste leveringen (deity_provisions) voor godheid atf, met
    uitsplitsing per lokale-cultus-epitheton ({d}inanna unu{ki} → Uruk)."""
    per_key = Counter()
    for r in rows:
        for key, n in parse_alloc(r.get("deity_provisions", "")).items():
            if key.split(" ")[0] == atf:
                per_key[key] += n
    return per_key


def ratios(per_month_total):
    total = sum(per_month_total.values())
    if total == 0:
        return {}, 0
    mean = total / 12
    return {m: per_month_total.get(m, 0) / mean for m in range(1, 13)}, total


def permutation_band(contrib):
    """Hertrek maandlabels uniform; gepoolde 2,5/97,5-percentielen van de
    maandverhouding onder de nulhypothese (geen maandvoorkeur)."""
    total = sum(n for _, n, *_ in contrib)
    if total == 0:
        return (0.0, 0.0)
    mean = total / 12
    pool = []
    sizes = [n for _, n, *_ in contrib]
    for _ in range(B):
        per_month = [0.0] * 13
        for n in sizes:
            per_month[random.randint(1, 12)] += n
        pool.extend(v / mean for v in per_month[1:])
    pool.sort()
    lo = pool[int(0.025 * len(pool))]
    hi = pool[int(0.975 * len(pool)) - 1]
    return lo, hi


def verdict(value, hi):
    if value >= hi:
        return "bevestigd"
    if value > 1.0:
        return "zwak"
    return "uitgebleven"


def main():
    pub = clean_daily(load(PUBLISHED))
    new_all = load(NIEUW)
    new = clean_daily(new_all)
    lines = []
    p = lines.append

    p("# Godheden: attestaties versus toegeschreven dieren\n")
    p(f"Gefilterd dagcorpus: gepubliceerd n={len(pub)}, nieuw n={len(new)} tabletten.\n")

    # ── dekking, regimes en kwaliteit ──────────────────────────────────────
    p("## Toegeschreven dieren per godheid (dagcorpus)\n")
    p("Twee regimes: *offers* (occasionele/feestoffers, deity_offerings) en "
      "*vaste leveringen* (sa2-du11 en tempeltransfers, deity_provisions). "
      "Het niga-aandeel is het percentage vetgemest vee binnen de offers.\n")
    p("| Godheid | offers | vaste lev. | niga-aandeel offers | niga-aandeel alle |")
    p("|---|---|---|---|---|")
    for atf, nl in DEITIES:
        off = sum(parse_alloc(r.get("deity_offerings", "")).get(atf, 0) for r in new)
        offn = sum(parse_alloc(r.get("deity_offerings_niga", "")).get(atf, 0) for r in new)
        allc = sum(parse_alloc(r.get("deity_animals_certain", "")).get(atf, 0) for r in new)
        alln = sum(parse_alloc(r.get("deity_animals_niga", "")).get(atf, 0) for r in new)
        prov = sum(provisions_for(new, atf).values())
        op = f"{100*offn/off:.1f}%" if off else "-"
        ap = f"{100*alln/allc:.1f}%" if allc else "-"
        p(f"| {nl} | {off} | {prov} | {op} | {ap} |")
    p("")

    p("## Vaste leveringen per lokale cultus (dagcorpus, top per godheid)\n")
    for atf, nl in DEITIES:
        pk = provisions_for(new, atf)
        if not pk:
            continue
        parts = ", ".join(f"{k.split(' ',1)[1] if ' ' in k else '(generiek)'}: {v}"
                          for k, v in pk.most_common(5))
        p(f"- **{nl}** ({sum(pk.values())}): {parts}")
    p("")

    place_tot = Counter()
    for r in new_all:
        for k, v in parse_alloc(r.get("place_animals", "")).items():
            place_tot[k] += v
    p("## Dieren naar cultusplaatsen (volledig corpus, place_animals)\n")
    for k, v in place_tot.most_common(12):
        p(f"- {k}: {v}")
    p("")

    # ── vergelijkingstabel per voorspelde feestmaand ───────────────────────
    # Robuustheid: grootste-tablet-aandeel in de maand en weglaat-één-toets
    # (LOO): blijft de uitslag staan zonder het grootste bijdragende tablet?
    p("## Sallaberger-cellen onder beide maatstaven (dagcorpus)\n")
    p("| Godheid | maand | attest. gepubliceerd | attest. nieuw | dieren | band (97,5%) | oordeel dieren | top-tabletaandeel | LOO-oordeel |")
    p("|---|---|---|---|---|---|---|---|---|")

    rows_out = []
    for atf, nl in DEITIES:
        att_pub, n_pub = ratios(attestation_profile(pub, atf))
        att_new, n_new = ratios(attestation_profile(new, atf))
        contrib = animal_profile(new, atf)
        per_month = Counter()
        for m, n, _ in contrib:
            per_month[m] += n
        ani, n_ani = ratios(per_month)
        lo, hi = permutation_band(contrib)
        total = sum(n for _, n, _ in contrib)
        cells = sorted([mm for (d, mm) in PREDICTED | set(EXTRA_CELLS) if d == nl])
        for mm in cells:
            a_p = att_pub.get(mm, 0.0)
            a_n = att_new.get(mm, 0.0)
            a_a = ani.get(mm, 0.0)
            month_n = [(n, t) for m, n, t in contrib if m == mm]
            msum = sum(n for n, _ in month_n)
            top_n, top_t = max(month_n, default=(0, ""))
            share = top_n / msum * 100 if msum else 0
            loo = [(m, n) for m, n, t in contrib if t != top_t]
            loo_ratio = (msum - top_n) / ((total - top_n) / 12) if total > top_n else 0
            _, loo_hi = permutation_band(loo)
            extra = " (extra)" if (nl, mm) in EXTRA_CELLS else ""
            p(f"| {nl}{extra} | {mm} | {a_p:.2f} | {a_n:.2f} | {a_a:.2f} | {hi:.2f} "
              f"| {verdict(a_a, hi)} | {share:.0f}% | {verdict(loo_ratio, loo_hi)} |")
        rows_out.append((nl, n_pub, n_new, n_ani, ani, (lo, hi)))

    # ── volledige maandprofielen dierenmaatstaf ────────────────────────────
    p("\n## Volledig maandprofiel, dierenmaatstaf (verhouding tot eigen gemiddelde)\n")
    p("| Godheid (N dieren) | " + " | ".join(
        ["I","II","III","IV","V","VI","VII","VIII","IX","X","XI","XII"]) + " | band |")
    p("|---|" + "---|" * 13)
    for nl, n_pub, n_new, n_ani, ani, (lo, hi) in rows_out:
        cells = " | ".join(f"**{ani.get(m,0):.2f}**" if ani.get(m, 0) >= hi
                           else f"{ani.get(m,0):.2f}" for m in range(1, 13))
        p(f"| {nl} ({n_ani}) | {cells} | [{lo:.2f}; {hi:.2f}] |")

    # collectief dal III–V
    dal = [sum(ani.get(m, 0) for m in (3, 4, 5)) / 3
           for _, _, _, n_ani, ani, _ in rows_out if n_ani > 0]
    p(f"\nCollectief dal III–V (gemiddelde verhouding over godheden, dieren): "
      f"{sum(dal)/len(dal):.2f}")

    # attestatiedrift door jaarnaamfilter
    p("\n## Drift attestaties door jaarnaamfilter (gepubliceerd → nieuw)\n")
    p("| Godheid | n gepubliceerd | n nieuw |")
    p("|---|---|---|")
    for nl, n_pub, n_new, *_ in rows_out:
        p(f"| {nl} | {n_pub} | {n_new} |")

    text = "\n".join(lines)
    REPORT.write_text(text, encoding="utf-8")
    print(text)
    print(f"\n→ {REPORT}")


if __name__ == "__main__":
    main()
