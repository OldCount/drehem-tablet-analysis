#!/usr/bin/env python3
"""
drehem_calendar.py — tijdlijn van de Ur III-rijkskalender met vertaling naar
de andere kalenders en de feesten per moment.

De Ur III-staat gebruikte meerdere kalenders naast elkaar. Drehem (Puzriš-
Dagan) dateerde in de *rijkskalender* (Reichskalender); Nippur, Ur, Umma en
Girsu hadden elk hun eigen maandnamen, genoemd naar plaatselijke feesten.
Omdat elke stad onafhankelijk schrikkelmaanden (iti diri) invoegde, lopen de
maandnummers NIET vast gelijk: de aansluiting verschuift tot ongeveer een
maand en verschilt per jaar. Er was bovendien geen rijksbreed nieuwjaarsfeest.

Daarom verankert dit hulpmiddel alles aan de landbouwkundige jaarkring (de
ene werkelijkheid die alle steden deelden) en aan de rijkskalender, die in
Drehem exact bekend is. De plaatselijke feesten staan bij het seizoen waarin
zij vielen, niet bij een gelijkgesteld maandnummer.

De kalender stond bovendien niet stil. Koningsfeesten zijn aan een regering
gebonden: het feest van de vergoddelijkte Šulgi (maand VII) bestond pas nadat
Šulgi zichzelf rond zijn 21e jaar tot god had verheven. De tool toont per
gekozen jaar of zo'n feest toen al gold.

Bronnen: W. Sallaberger, Der kultische Kalender der Ur III-Zeit (Berlin/New
York 1993), samengevat in sallaberger_1993_analysis.html, en tabel 3 van de
scriptie. De vergoddelijkingsdatum van Šulgi volgt de gangbare datering
(grofweg Šulgi 20–23); onzekere punten zijn als zodanig gemarkeerd.

Gebruik:
    python3 drehem_calendar.py                 tijdlijn-overzicht
    python3 drehem_calendar.py 10              maand X
    python3 drehem_calendar.py ezem-mah        zoek op maandnaam of feest
    python3 drehem_calendar.py S.32.7          datum (koning.jaar.maand[.dag])
    python3 drehem_calendar.py --html          schrijf drehem_calendar.html
"""
import json
import re
import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Rijkskalender (Reichskalender), Drehem. Maandnummer is exact; namen en
# hoofdfeesten volgen scriptie-tabel 3 en Sallaberger 1993. seizoen_kort plaatst
# de maand op de landbouwkundige jaaras; reign markeert koningsgebonden feesten.
# ---------------------------------------------------------------------------
REICH = [
    dict(n=1, numeral="I", atf="masz-da3-gu7", naam="maš-da₃-gu₇", vert="'gazelle-eten'",
         seizoen_kort="lente · oogstbegin",
         seizoen="Begin gersteoogst (Gersteschnitt). Voorjaar.",
         feesten=[]),
    dict(n=2, numeral="II", atf="szesz-da-gu7", naam="šeš-da-gu₇", vert="'broeders-eten'",
         seizoen_kort="lente · oogst",
         seizoen="Oogst gaande; steenvormen (tichelwerk).",
         feesten=[dict(naam="gu₄-si-su", god="Ninurta", reign=None,
                       note="Hoofdfeest van Ninurta; sterkste maandsignaal in het dagcorpus. "
                            "De Nippur-maand gu₄-si-sá draagt dezelfde naam (ook 2e maand).")]),
    dict(n=3, numeral="III", atf="u5-bi2-gu7", naam="u₅-bi₂-gu₇", vert="'vogel(?)-eten'",
         seizoen_kort="lente/zomer · scheren",
         seizoen="Schapenscheren begint (maanden iii–iv).",
         feesten=[]),
    dict(n=4, numeral="IV", atf="ki-siki-{d}nin-a-zu", naam="ki-siki-Ninazu",
         vert="'wolplaats van Ninazu'",
         seizoen_kort="zomer · oogst klaar",
         seizoen="Oogst voltooid; einde schapenscheren.",
         feesten=[dict(naam="(maandnaam noemt Ninazu)", god="Ninazu", reign=None,
                       note="Geen apart hoofdfeest in de rijkskalender; in Umma valt hier "
                            "het Nesag-hoofdfeest ('eerste offers').")]),
    dict(n=5, numeral="V", atf="ezem-{d}nin-a-zu", naam="ezem-Ninazu", vert="'feest van Ninazu'",
         seizoen_kort="zomer · hitte",
         seizoen="Zomerhitte en droogte.",
         feesten=[dict(naam="ezem-Ninazu", god="Ninazu", reign=None,
                       note="Verwant aan voorouder- en dodenverering. Parallel in dit seizoen: "
                            "NE.NE-gar (Nippur), Abum (Ur), Ezem-RI (Umma).")]),
    dict(n=6, numeral="VI", atf="a2-ki-ti", naam="a₂-ki-ti", vert="'akiti'",
         seizoen_kort="zomer/najaar · zaaivoorbereiding",
         seizoen="Voorbereiding ploegen/zaaien (maanden vi–vii).",
         feesten=[dict(naam="akiti-feest", god="", reign=None,
                       note="Het akiti van de rijkskalender. In Ur vielen de twee akiti's "
                            "anders: oogst-akiti in maand i en zaai-akiti in maand vii, met "
                            "bootprocessies naar Ga'eš.")]),
    dict(n=7, numeral="VII", atf="ezem-{d}szul-gi", naam="ezem-Šulgi", vert="'feest van Šulgi'",
         seizoen_kort="najaar · ploegen/zaaien",
         seizoen="Ploegen en zaaien.",
         feesten=[dict(naam="ezem-Šulgi", god="vergoddelijkte Šulgi", reign="szulgi-vergoddelijking",
                       note="Feest van de vergoddelijkte Šulgi. KONINGSFEEST: het bestond pas "
                            "nadat Šulgi zichzelf rond zijn 21e jaar tot god verhief, en bleef "
                            "daarna de hele periode bestaan (de dode koning hield cultus). In "
                            "Ur valt in deze maand het zaai-akiti (a-ki-ti šu-numun). Voor "
                            "Enlil is dit juist een dal in het dagcorpus.")]),
    dict(n=8, numeral="VIII", atf="szu-esz5-sza", naam="šu-eš₅-ša", vert="'šu-eš-ša'",
         seizoen_kort="najaar",
         seizoen="Najaar.",
         feesten=[dict(naam="Tummal-feest", god="Enlil en Ninlil", reign=None,
                       note="Het grootste staatsfeest, een volle maand lang, in Tummal bij "
                            "Nippur. De koning plengt persoonlijk bier (kaš-de₂-a). In Girsu "
                            "valt hier het Bawu-feest ('heilig huwelijk' van Bawu en Ningirsu).")]),
    dict(n=9, numeral="IX", atf="ezem-mah", naam="ezem-maḫ", vert="'groot feest'",
         seizoen_kort="najaar",
         seizoen="Najaar.",
         feesten=[dict(naam="ezem-maḫ", god="Nanna (te Ur)", reign=None,
                       note="Nanna's hoofdfeest te Ur, bevoorraad via het mašdaria-stelsel "
                            "(feestheffingen uit de provincies). LET OP: in de Ur-telling heet "
                            "dit de 'tiende maand'; de offers in het dagcorpus liggen dan ook "
                            "gespreid over rijkskalender ix én x.")]),
    dict(n=10, numeral="X", atf="ezem-an-na", naam="ezem-an-na", vert="'hemelfeest'",
         seizoen_kort="najaar/winter",
         seizoen="Najaar/winter.",
         feesten=[dict(naam="ezem-an-na", god="Inanna van Uruk", reign=None,
                       note="'Hemelfeest', in de eerste plaats voor Inanna van Uruk. In het "
                            "dagcorpus krijgt Nanna hier een sterke offerpiek te Ur (Ningal, "
                            "Dublamah): vermoedelijk loopt het ezem-maḫ door in deze maand "
                            "doordat de Ur-kalender en de rijkskalender niet gelijklopen.")]),
    dict(n=11, numeral="XI", atf="ezem-me-ki-gal2", naam="ezem-me-ki-ŋal₂",
         vert="'feest van de me-ki-ŋal'",
         seizoen_kort="winter · wassend water",
         seizoen="Wassend water.",
         feesten=[dict(naam="(geen rijkshoofdfeest)", god="", reign=None,
                       note="Parallel in dit seizoen: Pa'u'e (Umma), u-sim Bawu (Girsu).")]),
    dict(n=12, numeral="XII", atf="sze-sag11-ku5", naam="še-sag₁₁-ku₅", vert="'gerst-afsnijden'",
         seizoen_kort="winter/lente · gerstoogst nadert",
         seizoen="Vegetatiepiek; gerstoogst nadert.",
         feesten=[dict(naam="rituelen rond de jaarwisseling", god="", reign=None,
                       note="Gerstoogst. Parallel: Dumuzi-bruiloft (Umma), še-il-la (Girsu). "
                            "Dezelfde naam še-sag₁₁-ku₅/še-gur₁₀-ku₅ is in Nippur de 12e en in "
                            "Umma de 1e maand: de stelsels beginnen het jaar op verschillende "
                            "punten. Een schrikkelmaand (iti diri) werd meestal hier ingevoegd.")]),
]

# Maanfeesten: terugkerend binnen ELKE maand, in elke stad. Sallaberger 1.3–1.4.
MAANFEESTEN = [
    dict(dag=1, term="u4-sakar", naam="nieuwe maan (Neulicht)", gewicht="hoog"),
    dict(dag=7, term="e2-u4-7", naam="zevende dag, eerste kwartier", gewicht="lager"),
    dict(dag=15, term="e2-u4-15", naam="volle maan (Vollmond)", gewicht="hoog"),
    dict(dag=28, term="u4-nu-a", naam="donkere maan (Schwarzmond), reinigingsdag",
         gewicht="bijzonder"),
]

# Nippur-kalender (de latere Babylonische standaardkalender). Loopt grofweg
# parallel aan de rijkskalender, met drift tot ±1 maand door onafhankelijke
# schrikkeling. Het Gregoriaanse seizoen staat erbij ter oriëntatie.
NIPPUR = [
    ("I", "bara₂-zà-gar", "≈ maart/april"), ("II", "gu₄-si-sá", "≈ april/mei"),
    ("III", "sig₄-ga", "≈ mei/juni"), ("IV", "šu-numun-a", "≈ juni/juli"),
    ("V", "ne-IZI-ŋar", "≈ juli/augustus"), ("VI", "kin-Inanna", "≈ augustus/september"),
    ("VII", "du₆-kù", "≈ september/oktober"), ("VIII", "apin-du₈-a", "≈ oktober/november"),
    ("IX", "gan-gan-è", "≈ november/december"), ("X", "ab-è", "≈ december/januari"),
    ("XI", "zíz-a", "≈ januari/februari"), ("XII", "še-gur₁₀-ku₅", "≈ februari/maart"),
]

STEDEN = {
    "Nippur": dict(eerste_maand="bara₂-zà-gar", cultus="Religieus centrum; cultus van Enlil.",
                   hoofdfeest="Tummal-feest (8e maand), het grootste staatsfeest."),
    "Ur": dict(eerste_maand="(begin bij oogst-akiti)", cultus="Koninklijke hoofdstad; cultus van Nanna.",
               hoofdfeest="ezem-maḫ (Nanna); twee akiti's (oogst en zaai), bootprocessies naar Ga'eš."),
    "Umma": dict(eerste_maand="še-gur₁₀-ku₅", cultus="Best reconstrueerbare feestkalender; cultus van Šara.",
                 hoofdfeest="Drie parallelle hoofdfeesten in de maanden iv (Nesag), viii en xi."),
    "Girsu": dict(eerste_maand="GANA₂-maš", cultus="Machtige provincie; cultus van Ningirsu en Bawu.",
                  hoofdfeest="Bawu-feest ('heilig huwelijk', rond de 8e maand)."),
}

# Per rijkskalendermaand: landbouwkundige gebeurtenis + plaatselijke feesten in
# DAT seizoen (Sallaberger 3.1). Stadsmaandnummer erbij waar de bron het geeft.
SEIZOEN_PARALLEL = {
    1: ["Umma: še-il-la; veldrituelen nemen toe"],
    2: ["Tichelwerk sig₄-šu-šub valt in Nippur iii en Umma ii (let op de verschuiving)"],
    4: ["Umma: Nesag, het hoofdfeest van de 'eerste offers'"],
    5: ["NE.NE-ŋar (Nippur), Abum (Ur), Ezem-RI (Umma): voorouderverering"],
    6: ["Ur: oogst-akiti (i) en zaai-akiti (vii); Umma: ploegwijding"],
    7: ["Ur: zaai-akiti (a-ki-ti šu-numun)"],
    8: ["Nippur: Tummal-feest; Girsu: Bawu-feest"],
    9: ["Ur: ezem-maḫ (Nanna), in de Ur-telling de 'tiende maand'"],
    11: ["Umma: Pa'u'e; Girsu: u-sim Bawu"],
    12: ["Umma: Dumuzi-bruiloft; Girsu: še-il-la"],
}

# Koningen met regeringslengte (jaren). Het Drehem-vee-archief loopt grofweg
# Šulgi 38 – Ibbi-Suen 2/3.
KONINGEN = [("Šulgi", 48), ("Amar-Suen", 9), ("Šū-Suen", 9), ("Ibbi-Suen", 24)]
SZULGI_VERGODDELIJKING = 21   # gangbare datering, grofweg Š20–23
ARCHIEF_START_JAAR = 38       # vee-archief vanaf ±Šulgi 38/39

PERIODE_NOTITIES = [
    "De rijkskalender werd onder Šulgi ingevoerd en vanaf Amar-Suen werd de "
    "schrikkeling gestandaardiseerd; in het Drehem-vee-archief is hij in gebruik "
    "vanaf ongeveer Šulgi 38/39.",
    "Maanden duurden 29 of 30 dagen (maankalender), samen 354 dagen per jaar. "
    "Schrikkelmaanden (iti diri, meestal een tweede še-sag₁₁-ku₅) hielden de "
    "maankalender bij het zonnejaar; elke stad deed dit zelfstandig.",
    "Er was geen rijksbreed nieuwjaarsfeest. De term zag-mu betekent niet "
    "'nieuwjaar' maar het hoogtepunt van de feestcyclus.",
    "Koningsfeesten zijn aan een regering gebonden. Het feest van de "
    "vergoddelijkte Šulgi (maand VII) bestond pas vanaf zijn vergoddelijking "
    "rond Šulgi 21; vergoddelijkte koningen kregen daarna door de hele periode "
    "cultus.",
    "Gevolg: maand x van de ene stad is niet hetzelfde als maand x van de andere. "
    "Vergelijk via het seizoen, niet via het maandnummer.",
]

RULERS = {
    "s": "Šulgi", "sh": "Šulgi", "szulgi": "Šulgi", "šulgi": "Šulgi", "sulgi": "Šulgi",
    "as": "Amar-Suen", "amarsuen": "Amar-Suen", "amar-suen": "Amar-Suen",
    "ss": "Šū-Suen", "szs": "Šū-Suen", "shusuen": "Šū-Suen", "šu-suen": "Šū-Suen",
    "su-suen": "Šū-Suen", "shu-suen": "Šū-Suen", "shusuena": "Šū-Suen",
    "is": "Ibbi-Suen", "ibbisuen": "Ibbi-Suen", "ibbi-suen": "Ibbi-Suen",
}


# ---------------------------------------------------------------------------
# Regeringsgebonden feesten: geldt dit feest in dit jaar?
# ---------------------------------------------------------------------------
def reign_status(reign_key, ruler, year):
    """Geeft (geldig: bool|None, uitleg). None = onbekend/n.v.t."""
    if reign_key == "szulgi-vergoddelijking":
        if ruler == "Šulgi":
            if year is None:
                return None, ("Feest van de vergoddelijkte Šulgi: geldig vanaf zijn "
                              "vergoddelijking, rond Šulgi 21.")
            if year < SZULGI_VERGODDELIJKING:
                return False, (f"In Šulgi {year} was Šulgi nog niet vergoddelijkt "
                               f"(dat gebeurde rond zijn 21e jaar), dus dit feest "
                               f"bestond toen nog niet.")
            return True, (f"In Šulgi {year} was Šulgi al vergoddelijkt (sinds ±Š21), "
                          f"dus het feest gold.")
        if ruler in ("Amar-Suen", "Šū-Suen", "Ibbi-Suen"):
            return True, ("De vergoddelijkte Šulgi kreeg ook na zijn dood cultus, dus "
                          "het feest gold in deze regering.")
    return None, ""


def reign_notes(ruler, year, month):
    notes = []
    if ruler == "Šulgi" and year is not None and year < ARCHIEF_START_JAAR:
        notes.append(("archief", f"Het Drehem-vee-archief begint pas rond Šulgi 38/39; "
                      f"voor Šulgi {year} zijn er nog geen Drehem-veeteksten in deze "
                      f"kalender, al was de rijkskalender mogelijk al wel in gebruik."))
    m = REICH[month - 1]
    for f in m["feesten"]:
        if f.get("reign"):
            geldig, uitleg = reign_status(f["reign"], ruler, year)
            if uitleg:
                tag = "feest geldt" if geldig else ("feest vervalt" if geldig is False else "feest")
                notes.append((tag, uitleg))
    return notes


# ---------------------------------------------------------------------------
# Opzoeken
# ---------------------------------------------------------------------------
def _norm(s):
    return (s or "").lower().replace("₂", "2").replace("₃", "3").replace("₄", "4")\
        .replace("₅", "5").replace("₇", "7").replace("₁", "1").replace("₀", "0")\
        .replace("ŋ", "g").replace("š", "sz").replace("ḫ", "h")


def find_month(query):
    q = _norm(query.strip())
    roman = {"i": 1, "ii": 2, "iii": 3, "iv": 4, "v": 5, "vi": 6, "vii": 7,
             "viii": 8, "ix": 9, "x": 10, "xi": 11, "xii": 12}
    if q.isdigit() and 1 <= int(q) <= 12:
        return REICH[int(q) - 1], f"maandnummer {int(q)}"
    if q in roman:
        return REICH[roman[q] - 1], f"Romeins cijfer {query}"
    for m in REICH:
        if q == _norm(m["atf"]) or q == _norm(m["naam"]) or (q and q in _norm(m["atf"])) \
                or (q and q in _norm(m["naam"])):
            return m, f"maandnaam {m['naam']}"
    for m in REICH:
        for f in m["feesten"]:
            if q and q in _norm(f["naam"]):
                return m, f"feest {f['naam']}"
    return None, ""


def parse_date(query):
    s = query.strip()
    m = re.match(r"^([A-Za-zŠšĪ-]+)[.\s]*(\d+)[.](\d+)(?:[.](\d+))?$", s) or \
        re.match(r"^([A-Za-zŠš-]+)\s+(\d+)\s+(\d+)(?:\s+(\d+))?$", s)
    if not m:
        return None
    rk = _norm(m.group(1)).replace("sz", "s")
    ruler = RULERS.get(_norm(m.group(1)), RULERS.get(rk, m.group(1)))
    return dict(ruler=ruler, year=int(m.group(2)), month=int(m.group(3)),
                day=int(m.group(4)) if m.group(4) else None)


# ---------------------------------------------------------------------------
# Tekstuitvoer
# ---------------------------------------------------------------------------
def fmt_month(m, day=None, date=None):
    L = []
    if date:
        head = f"{date['ruler']} {date['year']}, maand {m['numeral']}" + \
               (f", dag {day}" if day else "") + f"  →  {m['naam']} {m['vert']}"
    else:
        head = f"Rijkskalender maand {m['numeral']} ({m['n']}): {m['naam']}  {m['vert']}"
    L.append(head); L.append("-" * len(head))
    L.append(f"Seizoen:  {m['seizoen_kort']}  ({m['seizoen']})")
    if m["feesten"]:
        L.append("Feesten (rijkskalender / Drehem):")
        for f in m["feesten"]:
            god = f" — {f['god']}" if f["god"] else ""
            L.append(f"  • {f['naam']}{god}")
            L.append(f"      {f['note']}")
    if date:
        rn = reign_notes(date["ruler"], date["year"], m["n"])
        for tag, txt in rn:
            L.append(f"  [{tag}] {txt}")
    par = SEIZOEN_PARALLEL.get(m["n"], [])
    if par:
        L.append("Andere kalenders in ditzelfde seizoen:")
        for p in par:
            L.append(f"  • {p}")
    nip = NIPPUR[m["n"] - 1]
    L.append(f"Nippur (ruwe parallel): maand {nip[0]} {nip[1]}  ({nip[2]}); "
             f"aansluiting schuift ±1 maand per jaar.")
    if day:
        near = min(MAANFEESTEN, key=lambda x: abs(x["dag"] - day))
        L.append(f"Maanfeest nabij dag {day}: {near['term']} (dag {near['dag']}, "
                 f"{near['naam']}).")
    return "\n".join(L)


def overview():
    L = ["DREHEM-KALENDER — tijdlijn van de rijkskalender", "=" * 50, "",
         f"{'':4}{'maand':<16}{'seizoen':<34}feest"]
    for m in REICH:
        feest = "; ".join(f["naam"] for f in m["feesten"]
                          if f["naam"] and not f["naam"].startswith("(")) or "—"
        L.append(f"{m['numeral']:>4} {m['naam']:<16}{m['seizoen_kort']:<34}{feest}")
    L += ["", "Maanfeesten (elke maand, elke stad):"]
    for f in MAANFEESTEN:
        L.append(f"   dag {f['dag']:>2}: {f['term']:<9} {f['naam']}")
    L += ["", "Zo te lezen:"]
    for note in PERIODE_NOTITIES:
        L.append(f"   - {note}")
    L += ["", "Voorbeelden:  drehem calendar 7   |   ezem-mah   |   S.32.7   |   AS.5.10.15"]
    return "\n".join(L)


# ---------------------------------------------------------------------------
# HTML
# ---------------------------------------------------------------------------
def build_html():
    data = dict(reich=REICH, maanfeesten=MAANFEESTEN, nippur=NIPPUR, steden=STEDEN,
                parallel=SEIZOEN_PARALLEL, periode=PERIODE_NOTITIES, koningen=KONINGEN,
                szulgi_vergod=SZULGI_VERGODDELIJKING, archief_start=ARCHIEF_START_JAAR)
    return HTML_TEMPLATE.replace("/*DATA*/", json.dumps(data, ensure_ascii=False))


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="nl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Drehem-kalender</title>
<style>
:root{--bg:#faf8f4;--ink:#2b2b2b;--mut:#6b6b6b;--line:#e2ddd3;--card:#fff;
--blue:#0072B2;--orange:#E69F00;--green:#009E73;--accent:#9c7a3c;--bad:#c0392b;}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);
font-family:"Palatino Linotype",Palatino,"Book Antiqua",Georgia,serif;line-height:1.5}
header{padding:20px 26px 12px;border-bottom:1px solid var(--line)}
h1{margin:0 0 4px;font-size:25px}
.sub{color:var(--mut);font-size:14px;max-width:820px}
.main{padding:18px 26px 40px}
/* tijdlijn */
.tl-wrap{overflow-x:auto;padding-bottom:6px}
.timeline{display:grid;grid-template-columns:repeat(12,minmax(96px,1fr));gap:0;min-width:760px;
border:1px solid var(--line);border-radius:10px;overflow:hidden;background:var(--card)}
.tl-m{padding:9px 8px 10px;border-right:1px solid var(--line);cursor:pointer;position:relative;
transition:.12s;text-align:center}
.tl-m:last-child{border-right:none}
.tl-m:hover{background:#fbf7ef}
.tl-m.sel{background:#f3ead8;box-shadow:inset 0 -3px 0 var(--accent)}
.tl-num{font-size:11px;color:var(--mut);letter-spacing:.5px}
.tl-nm{font-size:14.5px;font-weight:600;margin:2px 0 3px;min-height:38px;display:flex;
align-items:center;justify-content:center}
.tl-season{font-size:10.5px;color:#7a6f5c;min-height:26px}
.tl-feast{margin-top:5px;font-size:11px;color:var(--blue);min-height:28px}
.tl-king{position:absolute;top:5px;right:6px;font-size:10px;color:var(--accent)}
.seasonband{height:7px;border-radius:5px;margin:9px 0 2px;background:linear-gradient(90deg,
#8fbf72 0%,#cdd98a 16%,#e8c46f 33%,#e0a15e 50%,#cdb07a 66%,#8db8d8 83%,#8fbf72 100%)}
.bandlabels{display:flex;justify-content:space-between;font-size:11px;color:var(--mut);margin-bottom:14px}
/* picker + panel */
.flex{display:flex;gap:22px;flex-wrap:wrap;margin-top:18px}
.col{flex:1;min-width:320px}
.picker{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:14px 16px}
.picker h3{margin:0 0 8px;font-size:15px}
.pf{display:flex;gap:8px;flex-wrap:wrap;align-items:flex-end}
.pf label{font-size:12px;color:var(--mut);display:flex;flex-direction:column;gap:3px}
.pf select,.pf input{padding:7px 9px;border:1px solid var(--line);border-radius:7px;
font-family:inherit;font-size:14px;background:#fff}
.pf input{width:64px}
.hint{font-size:12px;color:var(--mut);margin-top:8px}
.panel{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px 18px;min-height:240px}
.panel h2{margin:0 0 2px;font-size:20px}
.panel .vert{color:var(--mut);font-size:14px;margin-bottom:10px}
.row{margin:8px 0;padding:9px 11px;border-left:3px solid var(--line);background:#fbf9f5;border-radius:0 6px 6px 0}
.row.feast{border-left-color:var(--orange)}
.row.par{border-left-color:var(--green)}
.row.moon{border-left-color:var(--blue)}
.row.nip{border-left-color:var(--accent)}
.row.reign{border-left-color:var(--accent);background:#f6efe1}
.row.reignbad{border-left-color:var(--bad);background:#fbecea}
.row .t{font-weight:600;font-size:14px}
.row .t small{font-weight:400;color:var(--mut);font-style:italic}
.row .d{font-size:13px;color:#444;margin-top:2px}
.tag{display:inline-block;font-size:11px;color:var(--mut);text-transform:uppercase;letter-spacing:.6px}
.crosstab{width:100%;border-collapse:collapse;font-size:13px;margin-top:6px}
.crosstab td,.crosstab th{border:1px solid var(--line);padding:5px 8px;text-align:left}
.crosstab th{background:#f1ece2}
details{margin-top:16px}summary{cursor:pointer;font-weight:600;font-size:14px}
.k{font-size:12.5px;margin:6px 0;color:#444}
.moons{display:flex;gap:6px;margin-top:8px;flex-wrap:wrap}
.moon{flex:1;min-width:74px;text-align:center;background:#fbf9f5;border:1px solid var(--line);
border-radius:7px;padding:6px 4px;font-size:12px}
.moon .ic{font-size:18px}.moon .dd{font-weight:600}
</style></head><body>
<header>
<h1>Drehem-kalender</h1>
<div class="sub">Tijdlijn van de twaalf rijkskalendermaanden (Drehem). Klik een maand, of kies hieronder
een datum, om te zien welk seizoen het was, welke feesten er vielen en welke maand het in de andere
kalenders was. De maandnummers liepen niet vast gelijk tussen de steden, dus de vergelijking gaat via
het seizoen.</div>
</header>
<div class="main">
  <div class="seasonband"></div>
  <div class="bandlabels"><span>lente · oogst</span><span>zomer</span><span>najaar · zaai/feesten</span><span>winter</span></div>
  <div class="tl-wrap"><div class="timeline" id="timeline"></div></div>

  <div class="flex">
    <div class="col">
      <div class="picker">
        <h3>Kies een datum</h3>
        <div class="pf">
          <label>koning<select id="king"></select></label>
          <label>jaar<input id="year" type="number" min="1" value="32"></label>
          <label>maand<select id="month"></select></label>
          <label>dag<input id="day" type="number" min="1" max="30" placeholder="–"></label>
        </div>
        <div class="hint">Voorbeeld: Šulgi 32, maand VII — toont of het feest van de vergoddelijkte
        Šulgi toen al bestond.</div>
        <div class="moons" id="moons"></div>
      </div>
      <details open><summary>Andere kalenders (jaar begint op een ander punt)</summary>
        <table class="crosstab" id="niptab"></table>
        <div id="steden"></div>
      </details>
      <details><summary>Hoe deze kalender verloopt (en verandert)</summary>
        <div id="periode"></div>
      </details>
    </div>
    <div class="col"><div class="panel" id="panel"></div></div>
  </div>
</div>
<script>
const D = /*DATA*/;
const ROMAN=["I","II","III","IV","V","VI","VII","VIII","IX","X","XI","XII"];
const tl=document.getElementById('timeline');
D.reich.forEach((m,i)=>{
  const feest=m.feesten.map(f=>f.naam).filter(x=>x&&!x.startsWith('(')).join('; ')||'';
  const king=m.feesten.some(f=>f.reign)?'♛':'';
  const el=document.createElement('div');el.className='tl-m';el.dataset.i=i;
  el.innerHTML=`<div class="tl-king">${king}</div><div class="tl-num">maand ${m.numeral}</div>
    <div class="tl-nm">${m.naam}</div><div class="tl-season">${m.seizoen_kort}</div>
    <div class="tl-feast">${feest}</div>`;
  el.onclick=()=>{document.getElementById('month').value=i+1;render();};
  tl.appendChild(el);
});
const kingSel=document.getElementById('king');
D.koningen.forEach(k=>{const o=document.createElement('option');o.value=k[0];o.textContent=`${k[0]} (1–${k[1]})`;kingSel.appendChild(o);});
const monthSel=document.getElementById('month');
D.reich.forEach((m,i)=>{const o=document.createElement('option');o.value=i+1;o.textContent=`${m.numeral} — ${m.naam}`;monthSel.appendChild(o);});
monthSel.value=7;
const moonsBox=document.getElementById('moons');
D.maanfeesten.forEach(f=>{const ic={1:'🌑',7:'🌓',15:'🌕',28:'🌑'}[f.dag]||'·';
  const el=document.createElement('div');el.className='moon';
  el.innerHTML=`<div class="ic">${ic}</div><div class="dd">dag ${f.dag}</div><div>${f.term}</div>`;moonsBox.appendChild(el);});
const nt=document.getElementById('niptab');
nt.innerHTML='<tr><th>nr</th><th>Drehem (rijks)</th><th>Nippur</th><th>seizoen</th></tr>'+
  D.reich.map((m,i)=>`<tr><td>${m.numeral}</td><td>${m.naam}</td><td>${D.nippur[i][1]}</td><td>${D.nippur[i][2]}</td></tr>`).join('');
document.getElementById('steden').innerHTML='<div class="k" style="margin-top:8px"><b>De steden beginnen het jaar op een ander punt:</b></div>'+
  Object.entries(D.steden).map(([s,d])=>`<div class="k"><b>${s}</b> — eerste maand ${d.eerste_maand}. ${d.hoofdfeest}</div>`).join('');
document.getElementById('periode').innerHTML=D.periode.map(p=>`<div class="k">• ${p}</div>`).join('');

function reignFor(reignKey, ruler, year){
  if(reignKey==='szulgi-vergoddelijking'){
    if(ruler==='Šulgi'){
      if(year===''||year==null) return [null,'Feest van de vergoddelijkte Šulgi: geldig vanaf zijn vergoddelijking, rond Šulgi 21.'];
      if(+year < D.szulgi_vergod) return [false,`In Šulgi ${year} was Šulgi nog niet vergoddelijkt (dat gebeurde rond zijn 21e jaar), dus dit feest bestond toen nog niet.`];
      return [true,`In Šulgi ${year} was Šulgi al vergoddelijkt (sinds ±Š21), dus het feest gold.`];
    }
    if(['Amar-Suen','Šū-Suen','Ibbi-Suen'].includes(ruler))
      return [true,'De vergoddelijkte Šulgi kreeg ook na zijn dood cultus, dus het feest gold in deze regering.'];
  }
  return [null,''];
}
function render(){
  const i=+monthSel.value-1, m=D.reich[i];
  const ruler=kingSel.value, year=document.getElementById('year').value, day=document.getElementById('day').value;
  document.querySelectorAll('.tl-m').forEach(e=>e.classList.toggle('sel',+e.dataset.i===i));
  let h=`<span class="tag">${ruler} ${year||'?'} · maand ${m.numeral}${day?', dag '+day:''}</span>
    <h2>${m.naam}</h2><div class="vert">${m.vert} · rijkskalender maand ${m.n}</div>
    <div class="row"><div class="t">Seizoen</div><div class="d">${m.seizoen_kort}. ${m.seizoen}</div></div>`;
  m.feesten.forEach(f=>{
    h+=`<div class="row feast"><div class="t">${f.naam}${f.god?` <small>— ${f.god}</small>`:''}</div><div class="d">${f.note}</div></div>`;
    if(f.reign){const [ok,txt]=reignFor(f.reign,ruler,year);
      if(txt) h+=`<div class="row ${ok===false?'reignbad':'reign'}"><div class="t">${ok===false?'Dit feest bestond toen nog niet':'Gold dit feest in '+ruler+' '+(year||'?')+'?'}</div><div class="d">${txt}</div></div>`;}
  });
  if(ruler==='Šulgi'&&year&&+year<D.archief_start)
    h+=`<div class="row reign"><div class="t">Vóór het Drehem-archief</div><div class="d">Het Drehem-vee-archief begint pas rond Šulgi 38/39; voor Šulgi ${year} zijn er nog geen Drehem-veeteksten in deze kalender.</div></div>`;
  (D.parallel[m.n]||[]).forEach(p=>{h+=`<div class="row par"><div class="t">Andere kalender, zelfde seizoen</div><div class="d">${p}</div></div>`;});
  const nip=D.nippur[i];
  h+=`<div class="row nip"><div class="t">Welke maand elders?</div><div class="d">Nippur (ruwe parallel): maand ${nip[0]} <b>${nip[1]}</b> (${nip[2]}). Umma en Ur begonnen het jaar op een ander punt, dus daar valt ditzelfde seizoen onder een ander maandnummer. De aansluiting schuift ±1 maand en verschilt per jaar door zelfstandige schrikkeling.</div></div>`;
  if(day){const near=D.maanfeesten.reduce((a,b)=>Math.abs(b.dag-day)<Math.abs(a.dag-day)?b:a);
    h+=`<div class="row moon"><div class="t">Dag ${day} — maanfeest nabij</div><div class="d">${near.term} (dag ${near.dag}, ${near.naam}).</div></div>`;}
  document.getElementById('panel').innerHTML=h;
}
['king','year','month','day'].forEach(id=>document.getElementById(id).addEventListener('input',render));
render();
</script></body></html>"""


def main(argv=None):
    args = sys.argv[1:] if argv is None else list(argv)
    if args and args[0] in ("--html", "-html", "html"):
        from drehem import config
        out = config.WEB_DIR / "drehem_calendar.html"
        out.write_text(build_html(), encoding="utf-8")
        print(f"geschreven → {out}")
        return
    if not args:
        print(overview()); return
    query = " ".join(args)
    date = parse_date(query)
    if date:
        if not 1 <= date["month"] <= 12:
            print(f"maand {date['month']} valt buiten 1–12 (schrikkelmaand? gebruik 12)")
            return
        print(fmt_month(REICH[date["month"] - 1], day=date.get("day"), date=date))
        return
    m, reason = find_month(query)
    if m:
        print(f"[{reason}]\n"); print(fmt_month(m))
    else:
        print(f"Niets gevonden voor '{query}'.\n"); print(overview())


if __name__ == "__main__":
    main()
