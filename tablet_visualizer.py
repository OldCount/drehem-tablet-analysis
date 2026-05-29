#!/usr/bin/env python3
"""Generate annotation data for the tablet visualization tool.

Produces a JSON file mapping each token in a transliteration to its semantic
role as identified by the extraction algorithm. Used by tablet_vis.html.

Usage:
    python tablet_visualizer.py                  # serve on port 8585
    python tablet_visualizer.py --tablet 100214  # export single tablet JSON
"""

import csv
import json
import re
import argparse
from http.server import HTTPServer, SimpleHTTPRequestHandler
from pathlib import Path

from drehem_extract import (
    extract_tablet, extract_content_lines, detect_issues,
    strip_atf_damage, parse_numeral, compute_extraction_score,
    ANIMAL_TERMS, MEASURE_TERMS, NON_ANIMAL_LINE_MARKERS,
    NUMERAL_PATTERN, OFFICIALS_TO_OFFICE, MONTH_NAMES,
    _extract_edge_total,
)

BASE_DIR = Path(__file__).parent
DATABASE = BASE_DIR / "drehem_database.csv"
EXTRACTED = BASE_DIR / "drehem_extracted.csv"

# ---------------------------------------------------------------------------
# Sumerian-English-Dutch translation dictionary
# ---------------------------------------------------------------------------

TRANSLATIONS = {
    # Animals
    "udu": ("sheep", "schaap"),
    "masz2": ("goat", "geit"),
    "sila4": ("lamb", "lam"),
    "gu4": ("ox", "os"),
    "ab2": ("cow", "koe"),
    "amar": ("calf", "kalf"),
    "masz-da3": ("gazelle", "gazelle"),
    "masz-da3-nita2": ("male gazelle", "mannelijke gazelle"),
    "u8": ("ewe", "ooi"),
    "ud5": ("nanny goat", "geit"),
    "masz2-gal": ("he-goat", "mannetjesbok"),
    "sza-lim": ("healthy animal", "gezond dier"),
    "udu-nita2": ("ram", "ram"),
    "udu-nita": ("ram", "ram"),
    "gukkal": ("fat-tailed sheep", "vetstaartschaap"),
    "dara3": ("ibex", "steenbok"),
    "dara3-masz": ("ibex", "steenbok"),
    "am": ("wild bull", "wilde stier"),
    "am-si": ("elephant", "olifant"),
    "pirig": ("lion", "leeuw"),
    "pirig-tur": ("young lion", "jonge leeuw"),
    "ur-mah": ("lion", "leeuw"),
    "ur-bar-ra": ("wolf", "wolf"),
    "uz": ("goose", "gans"),
    "kunga2": ("equid", "ezel/paard"),
    "kunga2-nita2": ("male equid", "mannelijke ezel"),
    "|U8+HUL2|": ("sheep (composite)", "schaap (samengesteld)"),
    "kun-gid2": ("fat-tailed sheep", "vetstaartschaap"),
    "dusu2-nita2": ("male donkey", "mannelijke ezel"),
    "dusu2-munus": ("female donkey", "vrouwelijke ezel"),
    "dusu2": ("donkey", "ezel"),
    "dur3": ("young male donkey", "jonge mannelijke ezel"),
    "eme6": ("female donkey", "vrouwelijke ezel"),
    # Birds
    "buru4{muszen}": ("sparrow", "mus"),
    "buru5{muszen}": ("sparrow", "mus"),
    "buru5{muszen}-gi": ("bird", "vogel"),
    "muszen": ("bird", "vogel"),
    "tu-gur4{muszen}": ("dove", "duif"),
    "ir7{muszen}": ("pigeon", "duif"),
    "uz-tur": ("duckling", "eendje"),
    # Qualifiers
    "niga": ("fattened", "vetgemest"),
    "u2": ("grass-fed", "grasgevoerd"),
    "a-lum": ("breeding male", "fokdier"),
    "bar-gal": ("large breed", "groot ras"),
    "bar-su-ga": ("fleece restored", "vacht hersteld"),
    "nita2": ("male", "mannelijk"),
    "nita": ("male", "mannelijk"),
    "munus": ("female", "vrouwelijk"),
    "gal": ("large", "groot"),
    "tur": ("small/young", "klein/jong"),
    "ba-usz2": ("dead", "dood"),
    "ba-ug7": ("dead", "dood"),
    "usz2": ("dead", "dood"),
    "saga": ("fine/good quality", "fijn/goede kwaliteit"),
    # Transaction types
    "mu-kux(du)": ("delivery (incoming)", "levering (inkomend)"),
    "mu-kux": ("delivery (incoming)", "levering (inkomend)"),
    "ba-zi": ("expenditure (outgoing)", "uitgave (uitgaand)"),
    "i3-dab5": ("transfer (took over)", "overdracht (overgenomen)"),
    "szu": ("hand", "hand"),
    "ba-ti": ("received", "ontvangen"),
    "szu ba-ti": ("to accept / to receive", "accepteren / ontvangen"),
    "zi-ga": ("expenditure (outgoing)", "uitgave (uitgaand)"),
    "lulim-munus": ("female red deer/stag", "vrouwelijk edelhert/hinde"),
    "diri": ("extra / surplus", "extra / overschot"),
    "nig2-diri": ("extra / surplus", "extra / overschot"),
    "e2-u4-1(u)-5(disz)": ("house of the 15th day (full moon)", "huis van de 15e dag (volle maan)"),
    "e2 u4-sakar": ("house of the crescent moon", "huis van de wassende maan"),
    "e2-u4-sakar": ("house of the crescent moon", "huis van de wassende maan"),
    # Role markers
    "ki": ("place / from", "plaats / van"),
    "giri3": ("via (intermediary)", "via (tussenpersoon)"),
    "maszkim": ("commissioner", "commissaris"),
    "kiszib3": ("seal / sealed by", "zegel / verzegeld door"),
    # Structural
    "szu-nigin": ("grand total", "eindtotaal"),
    "szunigin": ("grand total", "eindtotaal"),
    "sza3-bi-ta": ("from among them", "daarvan"),
    "sa2-du11": ("regular offering", "reguliere offergave"),
    "nig2-dab5": ("provisions", "provisie"),
    "iti": ("month", "maand"),
    "mu": ("year / for (name)", "jaar / voor (naam)"),
    "u4": ("day", "dag"),
    "-kam": ("(ordinal)", "(rangtelwoord)"),
    "-ta": ("from", "van"),
    "-sze3": ("to / for", "naar / voor"),
    # Measures / non-animal
    "barig": ("volume (barig)", "volume (barig)"),
    "ban2": ("volume (ban)", "volume (ban)"),
    "sila3": ("volume (sila)", "volume (sila)"),
    "gin2": ("weight (shekel)", "gewicht (sikkel)"),
    "gur": ("volume (gur)", "volume (gur)"),
    "sze": ("barley", "gerst"),
    "zid2": ("flour", "meel"),
    "zi3": ("flour", "meel"),
    "dabin": ("semolina", "griesmeel"),
    "kasz": ("beer", "bier"),
    "ma-na": ("mina (weight)", "mina (gewicht)"),
    "gu2": ("talent (weight)", "talent (gewicht)"),
    "ku3-babbar": ("silver", "zilver"),
    "ku3-sig17": ("gold", "goud"),
    "tug2": ("textile", "textiel"),
    "siki": ("wool", "wol"),
    "sa": ("bundle", "bundel"),
    "gi": ("reed", "riet"),
    "ninda": ("bread", "brood"),
    "gurusz": ("worker (male)", "arbeider (man)"),
    "geme2": ("worker (female)", "arbeidster (vrouw)"),
    "erin2": ("troops/workers", "troepen/arbeiders"),
    "dumu": ("child/son", "kind/zoon"),
    # Titles
    "dub-sar": ("scribe", "schrijver"),
    "sanga": ("temple administrator", "tempeladministrateur"),
    "muhaldim": ("cook", "kok"),
    "ra2-gaba": ("rider/messenger", "ruiter/boodschapper"),
    "kuruszda": ("fattener", "vetmester"),
    "nu-banda3": ("overseer", "opzichter"),
    "ugula": ("foreman", "voorman"),
    "szagina": ("general", "generaal"),
    "sza3-tam": ("administrator", "beheerder"),
    "sipa": ("shepherd", "herder"),
    "unu3": ("cowherd", "koeherder"),
    "nagar": ("carpenter", "timmerman"),
    "aga3-us2": ("soldier", "soldaat"),
    "lu2-kin-gi4-a": ("messenger", "boodschapper"),
    "deliverer": ("deliverer", "leveraar"),
    "commissioner": ("commissioner", "commissaris"),
    "receiver": ("receiver", "ontvanger"),
    "intermediary": ("intermediary", "tussenpersoon"),
    "sealer": ("sealer", "bezegelaar"),
    "source": ("source", "bron"),
    # Common non-animal terms
    "ensi2": ("governor", "gouverneur"),
    "sukkal": ("minister", "minister"),
    "szagina": ("general", "generaal"),
    "lugal": ("king", "koning"),
    "e2": ("house/temple", "geen vertaling"),
    "dingir": ("god", "god"),
    "en": ("lord/priest", "heer/priester"),
    "a-ba": ("father", "vader"),
    "ama": ("mother", "moeder"),
    "szesz": ("brother", "broer"),
    "balag": ("harp/drum", "harp/trommel"),
    "ma2": ("boat", "boot"),
    "siskur2": ("offering/ritual", "ritueel/offergave"),
    "a-sza3-ga": ("field/meadow", "veld/weide"),
    "nu2-a": ("lying down/mating", "liggend/parend"),
    "kaskal": ("journey/expedition", "reis/expeditie"),
    "sza3": ("in/at (location)", "in/bij (locatie)"),
    "bala": ("bala-tax/rotating obligation", "bala-belasting/roterende verplichting"),
    "u3-tu-da": ("offspring/newborn", "nageslacht/pasgeboren"),
    "e2-udu": ("sheephouse", "schapenhuis"),
    "e2-udu-sag": ("sheephouse", "schapenhuis"),
    "e2-udu-ka": ("sheephouse", "schapenhuis"),
    "tummal": ("Tummal (sacred site)", "Tummal (heilige plaats)"),
    "la2": ("minus", "min"),
    "dub-la2-mah": ("Dublamah (great binding place)", "Dublamah (grote bindplaats)"),
    "e2-uz-ga": ("royal warehouse", "koninklijk magazijn"),
    "uzu": ("meat", "vlees"),
    "uzu-a": ("cooked meat", "gekookt vlees"),
    "ka-izi": ("roasting (mouth of fire)", "roosteren (mond van vuur)"),
    "ka-izi-sze3": ("for roasting", "om te roosteren"),
}

# Dutch month translations
MONTH_TRANSLATIONS_NL = {
    1: "maand 1", 2: "maand 2", 3: "maand 3", 4: "maand 4",
    5: "maand 5", 6: "maand 6", 7: "maand 7", 8: "maand 8",
    9: "maand 9", 10: "maand 10", 11: "maand 11", 12: "maand 12",
}

TRANSACTION_KEYWORDS = {
    "mu-kux(du)": "delivery",
    "mu-kux(du)-ra-ta": "delivery",
    "mu-kux(du)-ra": "delivery",
    "mu-kux": "delivery",
    "ba-zi": "expenditure",
    "i3-dab5": "transfer",
    "szu ba-ti": "to accept",
    "zi-ga": "expenditure",
}

ROLE_KEYWORDS = {
    "ki": "source_marker",
    "-ta": "source_suffix",
    "giri3": "intermediary_marker",
    "maszkim": "commissioner_marker",
    "kiszib3": "sealer_marker",
    "sza3": "location_marker",
    "-sze3": "destination_suffix",
}

STRUCTURAL_KEYWORDS = {
    "szu-nigin": "summary",
    "szunigin": "summary",
    "sza3-bi-ta": "subsection_marker",
    "sa2-du11": "regular_offering",
    "nig2-dab5": "provisions",
    "iti": "month_marker",
    "u4": "day_marker",
    "u3-tu-da": "offspring/newborn",
    "bala": "bala-tax",
}
# Note: "mu" removed — it's only structural at the START of year-name lines.
# In other positions it means "for" (dative) or is part of person names.

TEMPLE_NAMES = {
    "dub-la2-mah": "Dublamah (great binding place)",
}

DESTINATION_TERMS = {
    "e2-muhaldim": "kitchen",
    "e2-kiszib3-ba": "warehouse",
    "e2-gal": "palace",
    "e2-gal-la": "palace",
    "e2-uz-ga": "royal warehouse",
    "e2-udu": "sheephouse",
    "e2-udu-sag": "sheephouse",
    "e2-udu-ka": "sheephouse",
    "e2-udu-niga": "fattening-house",
    "aga3-us2-e-ne": "soldiers",
    "kas4-ke4-ne": "runners",
    "du6-ku3": "sacred-site",
    "du6-ku3-ga": "sacred-site",
    "e2-u4-1(u)-5(disz)": "15th-day-house",
    "e2 u4-sakar": "crescent-moon-house",
    "e2-u4-sakar": "crescent-moon-house",
}

DEITY_PREFIX = "{d}"

# Theophoric prefixes: personal names starting with these + {d}DN are NOT deities
# e.g. ur-{d}namma, lu2-{d}nanna, puzur4-{d}en-lil2
THEOPHORIC_PREFIXES = (
    "ur-", "lu2-", "geme2-", "arad2-", "szu-",
    "puzur4-", "nu-ur2-", "dingir-", "a-hu-", "dan-",
    "igi-", "ib-ni-", "a-ba-", "ku3-", "kal-",
    "ma-num2-ki-",
)

# Deified king stems: names starting with {d} that are kings, not gods
# e.g. {d}szul-gi-iri-mu, {d}amar-{d}suen, {d}szu-{d}suen
DEIFIED_KING_STEMS = (
    "{d}szul-gi", "{d}amar-", "{d}szu-{d}suen",
    "{d}nanna-ma-an-si", "{d}suen-",
    "{d}ur-{d}namma",
)

# Known deities (mirrors KNOWN_DEITIES from drehem_extract.py)
KNOWN_DEITIES_VIS = {
    "{d}en-lil2", "{d}nin-lil2", "{d}nanna", "{d}inanna",
    "{d}utu", "{d}nusku", "{d}nin-urta", "{d}nin-gir2-su",
    "{d}ba-ba6", "{d}szara2", "{d}nin-sun2", "{d}nin-gal",
    "{d}da-gan", "{d}nin-tin-ug5-ga", "{d}nansze",
    "{d}iszkur", "{d}nin-a-zu", "{d}nin-hur-sag",
    "{d}be-la-at-suh-ner", "{d}be-la-at-dar-ra-ba-an",
    "an-nu-ni-tum", "{d}ul-ma-szi-tum", "{d}na-na-a",
    "{d}ha-ia3", "{d}me-ki-gal2",
    "{d}al-la-tum", "{d}szu-zi-an-na",
    "{d}nin-isin2-na", "{d}nin-isin2{si}-na",
    "{d}pa-bil3-sag",
    "{d}isztar", "{d}nin-e2-gal",
    "{d}szara2-kam",
}


def _is_theophoric_name(token: str) -> bool:
    """Check if a {d}-containing token is a theophoric personal name, not a standalone deity.

    Returns True if the token is a personal name (should NOT be classified as deity).
    Mirrors _is_standalone_deity() logic from drehem_extract.py.
    """
    t = token.lower().replace("[", "").replace("]", "").replace("#", "").replace("?", "")

    # 1) Theophoric prefix: ur-{d}namma, lu2-{d}nanna, puzur4-{d}en-lil2
    for prefix in THEOPHORIC_PREFIXES:
        if t.startswith(prefix) and DEITY_PREFIX in t[len(prefix):]:
            return True

    # 2) Deified king stems: {d}szul-gi-iri-mu, {d}amar-{d}suen, {d}szu-{d}suen
    for stem in DEIFIED_KING_STEMS:
        if t.startswith(stem):
            return True

    # 3) "en {d}DN" pattern (high priest/priestess title, not a deity)
    if t.startswith("en ") and DEITY_PREFIX in t:
        return True

    # 4) Token has {d} but also has a hyphenated element BEFORE {d} that isn't
    #    a known temple/festival prefix (e2-, ezem-, sza3-)
    d_idx = t.find(DEITY_PREFIX)
    if d_idx > 0:
        before = t[:d_idx]
        # Temple/festival contexts are legitimate deity references
        if before.endswith(("e2-", "ezem-", "sza3-")):
            return False
        # Anything else hyphenated before {d} is likely theophoric
        if before.endswith("-"):
            return True

    return False


ALL_OFFICIALS = set(k.lower() for k in OFFICIALS_TO_OFFICE)

QUALIFIERS = {
    "niga": "fattened", "u2": "grass-fed", "a-lum": "breeding male",
    "bar-gal": "large breed", "bar-su-ga": "fleece restored",
    "nita2": "male", "munus": "female", "nita": "male",
    "masz2": "billy goat", "sila4": "lamb", "gal": "large",
    "tur": "small/young", "amar": "calf/young",
    "ba-usz2": "dead", "ba-ug7": "dead", "usz2": "dead",
    "saga": "fine/good quality",
}

# Role explanation patterns for the "why" drill-down
ROLE_EXPLANATIONS = {
    "source": "ki {name}-ta → 'from the place of {name}'",
    "receiver": "{transaction_keyword} → '{name} took over / received'",
    "intermediary": "giri3 {name} → 'via {name}'",
    "commissioner": "maszkim {name} → 'commissioner: {name}'",
    "sealer": "kiszib3 {name} → 'sealed by {name}'",
}


def get_translation(token_clean, role):
    """Look up English and Dutch translations for a token."""
    en, nl = "", ""
    if token_clean in TRANSLATIONS:
        en, nl = TRANSLATIONS[token_clean]
    elif role == "numeral":
        val = parse_numeral(token_clean)
        en, nl = str(val), str(val)
    elif role == "deity":
        # Strip {d} prefix for deity name
        name = token_clean.replace("{d}", "").replace("{", "").replace("}", "")
        en = f"god {name}"
        nl = f"god {name}"
    elif role == "damage":
        en, nl = "damaged/illegible", "beschadigd/onleesbaar"
    return en, nl


def _normalize_mukux(token: str) -> str:
    """Normalize mu-kux variants to canonical lowercase form."""
    token = token.replace("ku\u2093", "kux")
    return re.sub(r"mu-kux?\(du\)", "mu-kux(du)", token, flags=re.IGNORECASE)


def _matches_transaction_keyword(token_clean: str, tokens: list[str], idx: int) -> bool:
    """Return True if token at idx starts a transaction keyword match.

    Uses exact token equality (not substring), which prevents false positives
    such as 'ba-ti' inside 'ba-ba-ti' matching the second word of 'szu ba-ti'.
    """
    from drehem_extract import strip_atf_damage as _sad
    tc = _normalize_mukux(token_clean)
    for kw in TRANSACTION_KEYWORDS:
        parts = kw.split()
        first = parts[0]
        if tc == first or token_clean == first:
            if len(parts) == 1:
                return True
            match = True
            for j, part in enumerate(parts[1:], start=1):
                if idx + j >= len(tokens):
                    match = False
                    break
                if _sad(tokens[idx + j]).lower() != part:
                    match = False
                    break
            if match:
                return True
    return False


def _get_transaction_keyword(token_clean: str, tokens: list[str], idx: int) -> str | None:
    """Return the matched transaction keyword string, or None."""
    from drehem_extract import strip_atf_damage as _sad
    tc = _normalize_mukux(token_clean)
    for kw in TRANSACTION_KEYWORDS:
        parts = kw.split()
        first = parts[0]
        if tc != first and token_clean != first:
            continue
        if len(parts) == 1:
            return kw
        match = True
        for j, part in enumerate(parts[1:], start=1):
            if idx + j >= len(tokens) or _sad(tokens[idx + j]).lower() != part:
                match = False
                break
        if match:
            return kw
    return None


_oracc_dict = None

def _load_oracc_dict():
    global _oracc_dict
    if _oracc_dict is not None:
        return _oracc_dict
    path = BASE_DIR / "oracc_name_dictionary.json"
    if path.exists():
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
            _oracc_dict = {k.replace("ku\u2093", "kux"): v for k, v in raw.items()}
    else:
        _oracc_dict = {}
    return _oracc_dict


def _oracc_lookup(token: str) -> dict | None:
    """Check if token is a known name in the ORACC dictionary."""
    d = _load_oracc_dict()
    if not d:
        return None
    # Try exact match first
    if token in d:
        return d[token]
    # Try stripping case suffixes
    for suf in ("-ta", "-sze3", "-ra", "-ke4", "-ka", "-kam", "-me"):
        if token.endswith(suf) and token[:-len(suf)] in d:
            return d[token[:-len(suf)]]
    return None


_oracc_glossary = None

def _load_oracc_glossary():
    global _oracc_glossary
    if _oracc_glossary is not None:
        return _oracc_glossary
    path = BASE_DIR / "oracc_glossary.json"
    _oracc_glossary = {}
    if path.exists():
        with open(path, "r", encoding="utf-8") as f:
            glossary_data = json.load(f)
            # Flatten the forms so any text token maps directly to its parent meaning/pos
            for entry in glossary_data:
                meaning = entry.get("meaning", "")
                pos = entry.get("pos", "")
                for form in entry.get("forms", []):
                    atf = form.get("atf", "").lower().replace("ku\u2093", "kux")
                    if atf and atf not in _oracc_glossary:
                        _oracc_glossary[atf] = {"meaning": meaning, "pos": pos}
    return _oracc_glossary


def annotate_tablet(tablet_id, transliteration, date_of_origin=""):
    """Produce token-level annotations for visualization."""
    result = extract_tablet(tablet_id, transliteration, date_of_origin)
    issues = detect_issues(tablet_id, transliteration, result)
    confidence = compute_extraction_score(result, True)
    edge_total = _extract_edge_total(transliteration)

    # Build person name lookup
    person_names = set()
    person_roles = {}
    for p in result.persons:
        n = p.name.lower().strip()
        person_names.add(n)
        r_en, r_nl = get_translation(p.role, "text")
        role_en = r_en or p.role
        role_nl = r_nl or r_en or p.role
        
        detail_en = role_en
        detail_nl = role_nl
        if p.title:
            t_en, t_nl = get_translation(p.title, "text")
            detail_en += f" ({t_en or p.title})"
            detail_nl += f" ({t_nl or t_en or p.title})"
        
        person_roles[n] = {"en": detail_en, "nl": detail_nl}

    # Build animal line index: exact match on cleaned raw text → animal indices
    from collections import defaultdict
    animal_line_map = defaultdict(list)
    for idx, a in enumerate(result.animals):
        raw_clean = strip_atf_damage(a.raw).strip().lower()
        animal_line_map[raw_clean].append(idx)

    annotated_lines = []
    content_line_idx = 0
    current_section = "obverse"
    in_seal = False

    for raw_line in transliteration.split("\n"):
        line = raw_line.strip()
        if not line:
            continue

        # Track sections
        if line.startswith("@"):
            section_lower = line.lower()
            if "obverse" in section_lower:
                current_section = "obverse"
            elif "reverse" in section_lower:
                current_section = "reverse"
            elif "left" in section_lower:
                current_section = "left_edge"
            elif "seal" in section_lower:
                current_section = "seal"
                in_seal = True
            elif in_seal:
                in_seal = False
                current_section = section_lower.replace("@", "")
            if line.startswith("@") and not re.match(r"^\d", line):
                annotated_lines.append({
                    "type": "structural", "section": current_section,
                    "raw": line,
                    "tokens": [{"text": line, "role": "section_header", "en": "", "nl": ""}],
                })
                continue

        if line.startswith(("#", "&")):
            annotated_lines.append({
                "type": "metadata", "section": current_section,
                "raw": line,
                "tokens": [{"text": line, "role": "metadata", "en": "", "nl": ""}],
            })
            continue

        if line.startswith("$"):
            role = "damage_note" if any(k in line.lower() for k in ["broken", "missing", "traces"]) else "ruling"
            annotated_lines.append({
                "type": "structural", "section": current_section,
                "raw": line,
                "tokens": [{"text": line, "role": role, "en": "broken/missing" if role == "damage_note" else "", "nl": "gebroken/ontbrekend" if role == "damage_note" else ""}],
            })
            continue

        # Content lines
        if not re.match(r"^\d+[\.']", line) and not re.match(r"^\.\s+", line):
            continue

        line_num = ""
        content = line
        m = re.match(r"^(\d+[\.'])\s*", line)
        if m:
            line_num = m.group(1)
            content = line[m.end():]
        elif re.match(r"^\.\s+", line):
            content = re.sub(r"^\.\s+", "", line)

        cleaned = strip_atf_damage(content)
        cleaned_lower = cleaned.lower()
        tokens_raw = content.split()
        annotated_tokens = []

        # Determine what extraction this line contributes to
        line_links = []  # list of {"target": "animals.0", ...} extraction links

        # Check if this line matches an animal entry (exact match only)
        if cleaned_lower in animal_line_map:
            for aidx in animal_line_map[cleaned_lower]:
                line_links.append({"target": "animals", "index": aidx})

        # Check if this line contains a person
        for pn in person_names:
            if pn in cleaned_lower:
                line_links.append({"target": "persons", "name": pn, "role": person_roles.get(pn, "")})

        # Check if this line has transaction keyword
        for tk in TRANSACTION_KEYWORDS:
            if tk in cleaned_lower:
                line_links.append({"target": "transaction", "value": TRANSACTION_KEYWORDS[tk]})

        if line_num:
            annotated_tokens.append({"text": line_num, "role": "line_number", "en": "", "nl": ""})

        i = 0
        _prev_tx_continuation = None  # track multi-token keyword continuation
        while i < len(tokens_raw):
            token = tokens_raw[i]
            token_clean = strip_atf_damage(token).lower()
            role = "unknown"
            detail = ""

            # Explicitly separate -ta and -sze3 suffixes so they render alongside structural lines correctly
            suf = ""
            if token_clean.endswith("-ta") and token_clean != "-ta": suf = "-ta"
            elif token_clean.endswith("-sze3") and token_clean != "-sze3": suf = "-sze3"
            
            if suf and _normalize_mukux(token_clean) not in TRANSACTION_KEYWORDS:
                prefix = token_clean[:-len(suf)]
                if (prefix in person_names or prefix in ALL_OFFICIALS or prefix in STRUCTURAL_KEYWORDS or
                    prefix in DESTINATION_TERMS or _oracc_lookup(prefix) or len(prefix) > 3):
                    # Find the suffix split point in the *cleaned* token, then
                    # produce clean prefix and suffix fragments (stripping any
                    # leftover damage markers like square brackets from either side).
                    last_hyphen = token.rfind("-")
                    if last_hyphen != -1:
                        raw_prefix = token[:last_hyphen]
                        raw_suffix = token[last_hyphen:]
                        # Strip any dangling brackets from each fragment
                        # e.g. "puzur4-{d}en-[lil2" → "puzur4-{d}en-[lil2]"
                        # e.g. "-ta]" → "-ta"
                        # But we want to preserve the brackets in the prefix for display,
                        # just close any dangling open bracket so it doesn't look broken.
                        # Actually: we remove stray ] from suffix and stray [ from prefix end
                        raw_suffix = raw_suffix.rstrip("]")
                        # If the prefix ends with an unclosed '[', close it for display
                        if raw_prefix.count("[") > raw_prefix.count("]"):
                            raw_prefix = raw_prefix + "]"
                        tokens_raw[i] = raw_prefix
                        tokens_raw.insert(i + 1, raw_suffix)
                        token = tokens_raw[i]
                        token_clean = strip_atf_damage(token).lower()

            # Check if this token is part of a multi-token transaction keyword
            if _prev_tx_continuation and token_clean == _prev_tx_continuation[0]:
                role = "transaction"
                detail = _prev_tx_continuation[1]
                _prev_tx_continuation = None
                en, nl = get_translation(token_clean, role)
                if not en and detail:
                    en = detail
                annotated_tokens.append({
                    "text": token, "role": role, "detail": detail,
                    "en": en, "nl": nl,
                })
                i += 1
                continue
            _prev_tx_continuation = None

            if NUMERAL_PATTERN.match(token_clean):
                val = parse_numeral(token_clean)
                role = "numeral"
                detail = str(val)

            elif token_clean == "la2":
                role = "numeral"
                detail = "minus"

            elif token_clean in ANIMAL_TERMS:
                role = "animal"
                detail = ANIMAL_TERMS[token_clean]

            elif token_clean in QUALIFIERS:
                role = "qualifier"
                detail = QUALIFIERS[token_clean]

            elif _matches_transaction_keyword(_normalize_mukux(token_clean), tokens_raw, i):
                matched_tx = _get_transaction_keyword(_normalize_mukux(token_clean), tokens_raw, i)
                if matched_tx:
                    role = "transaction"
                    detail = TRANSACTION_KEYWORDS[matched_tx]
                    parts = matched_tx.split()
                    if len(parts) > 1:
                        _prev_tx_continuation = (parts[1], detail)
                else:
                    role = "text"

            elif token_clean in STRUCTURAL_KEYWORDS:
                role = "structural_keyword"
                detail = STRUCTURAL_KEYWORDS[token_clean]

            elif token_clean == "mu" and i == 0:
                # "mu" is only a year marker at line start in year-name lines.
                # Year names: "mu ma2-dara3-abzu...", "mu {d}szu-{d}suen...", "mu us2-sa ..."
                # NOT: "mu aga3-us2-e-ne-sze3" (= for the soldiers, dative)
                # Heuristic: year-name lines are long or contain known patterns
                rest = cleaned_lower[3:] if len(cleaned_lower) > 3 else ""
                is_year_line = (
                    rest.startswith("us2-sa") or
                    rest.startswith("ma2-") or
                    rest.startswith("{d}") or
                    rest.startswith("en-") or
                    rest.startswith("si-") or
                    rest.startswith("ha-") or
                    rest.startswith("a-ra2") or
                    "-ki " in rest or
                    "ba-hul" in rest or
                    "ba-ab-du8" in rest or
                    len(cleaned_lower.split()) >= 5
                )
                if is_year_line:
                    role = "structural_keyword"
                    detail = "year_marker"
                else:
                    role = "text"

            elif token_clean in MONTH_NAMES:
                role = "month"
                detail = f"month {MONTH_NAMES[token_clean]}"

            elif token_clean in TEMPLE_NAMES:
                role = "structural_keyword"
                detail = f"temple: {TEMPLE_NAMES[token_clean]}"

            elif token_clean in person_names and token_clean not in TEMPLE_NAMES:
                role = "person"
                detail = person_roles.get(token_clean, {}).get("en", "")
            elif any(token_clean.startswith(pn + "-") or token_clean.startswith(pn) for pn in person_names if len(pn) > 3 and token_clean.startswith(pn)):
                matched_pn = next(pn for pn in person_names if token_clean.startswith(pn) and len(pn) > 3)
                role = "person"
                detail = person_roles.get(matched_pn, {}).get("en", "") + f" ({matched_pn})"
            elif any(pn in cleaned_lower and token_clean in pn.split("-") for pn in person_names):
                # If token is part of a multi-part person name that exists on this line, tag it as person_part
                matched_pn = next(pn for pn in person_names if pn in cleaned_lower and token_clean in pn.split("-"))
                role = "person_part"
                detail = f"part of {matched_pn}"

            elif token_clean in ALL_OFFICIALS:
                role = "person"
                code, label = OFFICIALS_TO_OFFICE[token_clean]
                detail = f"official ({label})"
            elif any(token_clean.startswith(o + "-") for o in ALL_OFFICIALS if len(o) > 3 and token_clean.startswith(o)):
                matched_o = next(o for o in ALL_OFFICIALS if token_clean.startswith(o) and len(o) > 3)
                code, label = OFFICIALS_TO_OFFICE[matched_o]
                role = "person"
                detail = f"official ({label}, {matched_o})"


            elif token_clean in STRUCTURAL_KEYWORDS:
                role = "structural_keyword"
                detail = STRUCTURAL_KEYWORDS[token_clean]

            elif DEITY_PREFIX in token:
                # Step 1: ORACC dictionary says it's a personal name
                oracc = _oracc_lookup(token_clean)
                if oracc and oracc.get("pos") == "PN":
                    role = "person"
                    detail = oracc.get("canonical", token_clean)
                # Step 2: Year-name context (mu {d}szu-{d}suen ...)
                elif cleaned_lower.startswith("mu ") and any(
                    t.get("role") == "structural_keyword" and t.get("detail") == "year_marker"
                    for t in annotated_tokens
                ):
                    role = "year_text"
                    detail = "year name element"
                # Step 3: Theophoric personal name (ur-{d}namma, {d}szul-gi-iri-mu, etc.)
                elif _is_theophoric_name(token_clean):
                    role = "person"
                    detail = "theophoric personal name"
                # Step 4: Known deity from the authoritative list
                elif token_clean.lower() in KNOWN_DEITIES_VIS or any(
                    token_clean.lower().startswith(d) for d in KNOWN_DEITIES_VIS
                ):
                    role = "deity"
                    detail = "divine name"
                # Step 5: Unknown {d}-prefixed token — classify as deity if it starts
                # with {d} directly (bare divine name), person otherwise
                elif token_clean.lower().startswith(DEITY_PREFIX):
                    # Starts with {d} but not in known list and not theophoric —
                    # likely a lesser-known deity or divine element
                    role = "deity"
                    detail = "divine name (unverified)"
                else:
                    # Contains {d} but doesn't start with it and isn't theophoric —
                    # likely a compound personal name we missed
                    role = "person"
                    detail = "possible theophoric name"

            elif token_clean in MEASURE_TERMS:
                if token_clean == "ga" and any(a.animal in cleaned_lower for a in result.animals):
                    # "ga" on an animal line is a qualifier (suckling), not a measure (dairy)
                    role = "qualifier"
                    detail = "suckling"
                else:
                    role = "measure"
                    detail = "non-animal commodity"

            elif token_clean in ("ki", "giri3", "maszkim", "kiszib3", "sza3", "-ta", "-sze3"):
                role = "role_marker"
                detail = ROLE_KEYWORDS.get(token_clean, "")

            elif token_clean in ("dub-sar", "sukkal", "sanga", "muhaldim",
                                 "ra2-gaba", "kuruszda", "ensi2", "nu-banda3",
                                 "ugula", "szagina", "szar2-ra-ab-du",
                                 "sza3-tam", "sipa", "unu3", "nagar",
                                 "aga3-us2", "lu2-kin-gi4-a"):
                role = "title"
                detail = token_clean

            elif "szu-nigin" in token_clean or "szunigin" in token_clean:
                role = "summary_marker"
                detail = "grand total"

            elif token_clean in DESTINATION_TERMS:
                role = "structural_keyword"
                detail = f"destination: {DESTINATION_TERMS[token_clean]}"

            elif "{ki}" in token_clean:
                role = "structural_keyword"
                city = token_clean.replace("{ki}", "")
                detail = f"place: {city}"

            elif token in ("x", "...") or token.startswith("[") or token.endswith("]") or token == "[...]":
                role = "damage"
                detail = "broken/illegible"

            if role == "unknown":
                # First check the ORACC glossary for common Sumerian words — these
                # should never be overridden by PN/DN lookups from the name dictionary.
                # Words like e2 ("house"), lugal ("king"), ki ("place") have rare PN
                # attestations that create false positives.
                glossary_lookup = _load_oracc_glossary()
                if token_clean in glossary_lookup:
                    entry = glossary_lookup[token_clean]
                    role = "glossary_term"
                    detail = entry.get("meaning", "known term")
                elif token_clean in TRANSLATIONS:
                    # Known Sumerian vocabulary from our translation table
                    role = "glossary_term"
                    en_t, _ = TRANSLATIONS[token_clean]
                    detail = en_t
                else:
                    # ORACC dictionary fallback: recognize personal/geographic/divine names
                    oracc = _oracc_lookup(token_clean)
                    if oracc and oracc.get("pos") == "PN":
                        role = "person"
                        detail = oracc.get("canonical", token_clean)
                    elif oracc and oracc.get("pos") == "DN":
                        role = "deity"
                        detail = oracc.get("canonical", token_clean)
                    elif oracc and oracc.get("pos") in ("GN", "SN"):
                        role = "structural_keyword"
                        detail = f"place: {oracc.get('canonical', token_clean)}"
                    else:
                        role = "text"

            en, nl = get_translation(token_clean, role)
            
            # Special override for persons to include their translated roles
            if role == "person":
                for pn in person_names:
                    if pn in token_clean:
                        pr = person_roles.get(pn, {})
                        if pr:
                            if "part of" in detail:
                                en = f"part of {pn} ({pr.get('en', '')})"
                                nl = f"deel van {pn} ({pr.get('nl', '')})"
                            else:
                                en = pr.get("en", en)
                                nl = pr.get("nl", nl)
                        break

            # For roles with detail, use detail as English if no dict entry
            if not en and detail:
                en = detail

            # Detect ATF damage markers on the raw token
            token_damaged = bool(
                "[" in token or "]" in token or "#" in token or "?" in token
            )

            annotated_tokens.append({
                "text": token,
                "role": role,
                "detail": detail,
                "en": en,
                "nl": nl,
                "damaged": token_damaged,
            })
            i += 1

        line_type = "content"
        if any(k in cleaned_lower for k in ("szu-nigin", "szunigin")):
            line_type = "summary"
        elif "iti " in cleaned_lower:
            line_type = "date"
        elif cleaned_lower.startswith("mu ") or cleaned_lower.startswith("mu-"):
            # Only mark as year if it's an actual year-name line (check if mu token was tagged structural)
            if any(t.get("role") == "structural_keyword" and t.get("detail") == "year_marker" for t in annotated_tokens):
                line_type = "year"
        elif any(k in cleaned_lower for k in TRANSACTION_KEYWORDS):
            line_type = "transaction"
        elif any(k in cleaned_lower for k in ("ki ", "giri3 ", "maszkim ", "kiszib3 ")):
            line_type = "person_role"

        annotated_lines.append({
            "type": line_type,
            "section": current_section,
            "raw": line,
            "tokens": annotated_tokens,
            "links": line_links,
            "line_idx": content_line_idx,
        })
        content_line_idx += 1

    # Build extraction summary
    animals_summary = []
    for a in result.animals:
        # Look up English + Dutch translation for the animal
        animal_lower = a.animal.lower().strip()
        anim_en, anim_nl = "", ""
        if animal_lower in TRANSLATIONS:
            anim_en, anim_nl = TRANSLATIONS[animal_lower]
        animals_summary.append({
            "count": a.count,
            "animal": a.animal,
            "qualifiers": a.qualifiers,
            "raw": a.raw,
            "damaged": a.damaged,
            "en": anim_en,
            "nl": anim_nl,
        })

    persons_summary = []
    for p in result.persons:
        office = ""
        bureau_code = ""
        pn = p.name.strip().lower()
        if pn in OFFICIALS_TO_OFFICE:
            bureau_code, office = OFFICIALS_TO_OFFICE[pn]
        elif p.normalized_name:
            # Try normalized name variants (e.g., du11-ga → du-ga)
            nn = p.normalized_name.strip().lower()
            for key in OFFICIALS_TO_OFFICE:
                if nn == key.replace("-", ""):
                    bureau_code, office = OFFICIALS_TO_OFFICE[key]
                    break
        # Build explanation of why this role was assigned
        explanation = ROLE_EXPLANATIONS.get(p.role, "").replace("{name}", p.name)
        if p.role == "receiver":
            explanation = explanation.replace("{transaction_keyword}", result.transaction_type or "?")
        persons_summary.append({
            "name": p.name,
            "role": p.role,
            "title": p.title,
            "normalized": p.normalized_name,
            "office": office,
            "bureau": bureau_code,
            "explanation": explanation,
        })

    divine_recips = []
    for d in result.divine_recipients:
        d_clean = d.replace("{d}", "").replace("{", "").replace("}", "")
        en, nl = get_translation(d_clean, "deity")
        divine_recips.append({
            "name": d,
            "en": en or f"god {d_clean}",
            "nl": nl or f"god {d_clean}",
        })
        
    summary = _build_plain_summary(result, animals_summary, persons_summary,
                                     divine_recips, edge_total)

    return {
        "tablet_id": tablet_id,
        "lines": annotated_lines,
        "extraction": {
            "transaction_type": result.transaction_type,
            "total_animals": result.total_animals,
            "edge_total": edge_total,
            "animals": animals_summary,
            "persons": persons_summary,
            "month": result.month,
            "month_number": getattr(result, 'month_number', None),
            "day": result.day,
            "year": result.year,
            "has_summary_line": result.has_summary_line,
            "confidence": confidence,
            "preservation": result.damage.preservation if result.damage else None,
            "divine_recipients": result.divine_recipients,
            "divine_recipients_translated": divine_recips,
            "destination": result.destination,
        },
        "summary": summary,
        "issues": issues,
    }


def _build_plain_summary(result, animals_summary, persons_summary,
                         divine_recips, edge_total):
    """Generate a plain-language English + Dutch summary of the tablet."""
    tx = result.transaction_type or "unknown transaction"
    tx_map = {
        "delivery": "records a delivery of",
        "expenditure": "records an expenditure of",
        "to accept": "records the acceptance of",
        "transfer": "records a transfer of",
        "royal_delivery": "records a royal delivery of",
        "sub_disbursement": "records a sub-disbursement of",
        "regular_offering": "records regular offerings of",
        "birth_record": "records the birth of",
    }
    tx_map_nl = {
        "delivery": "beschrijft een levering van",
        "expenditure": "beschrijft een uitgave van",
        "to accept": "beschrijft de acceptatie van",
        "transfer": "beschrijft een overdracht van",
        "royal_delivery": "beschrijft een koninklijke levering van",
        "sub_disbursement": "beschrijft een sub-uitgifte van",
        "regular_offering": "beschrijft reguliere offergaven van",
        "birth_record": "beschrijft de geboorte van",
    }
    tx_en = tx_map.get(tx, f"records a {tx} involving")
    tx_nl = tx_map_nl.get(tx, f"beschrijft een {tx} van")

    # Animal description
    animal_parts_en = []
    animal_parts_nl = []
    for a in animals_summary:
        name_en = a.get("en") or a["animal"]
        name_nl = a.get("nl") or a["animal"]
        q = ", ".join(a.get("qualifiers", []))
        animal_parts_en.append(f"{a['count']} {name_en}" + (f" ({q})" if q else ""))
        animal_parts_nl.append(f"{a['count']} {name_nl}" + (f" ({q})" if q else ""))

    if animal_parts_en:
        animals_en = ", ".join(animal_parts_en[:5])
        animals_nl = ", ".join(animal_parts_nl[:5])
        if len(animal_parts_en) > 5:
            animals_en += f" and {len(animal_parts_en) - 5} more entries"
            animals_nl += f" en {len(animal_parts_nl) - 5} meer"
    else:
        animals_en = "animals (details unclear)"
        animals_nl = "dieren (details onduidelijk)"

    # Persons
    source = next((p for p in persons_summary if p["role"] == "source"), None)
    receiver = next((p for p in persons_summary if p["role"] == "receiver"), None)
    intermediary = next((p for p in persons_summary if p["role"] == "intermediary"), None)
    deliverer = next((p for p in persons_summary if p["role"] == "deliverer"), None)

    def pname(p):
        if not p:
            return None
        n = p.get("normalized") or p["name"]
        t = p.get("title")
        o = p.get("office")
        parts = [n]
        if t:
            parts.append(f"({t})")
        if o:
            parts.append(f"[{o}]")
        return " ".join(parts)

    # Build sentences
    en_parts = [f"This tablet {tx_en} {animals_en}."]
    nl_parts = [f"Dit tablet {tx_nl} {animals_nl}."]

    if source:
        en_parts.append(f"From {pname(source)}.")
        nl_parts.append(f"Van {pname(source)}.")
    if deliverer:
        en_parts.append(f"Delivered by {pname(deliverer)}.")
        nl_parts.append(f"Geleverd door {pname(deliverer)}.")
    if receiver:
        en_parts.append(f"Received by {pname(receiver)}.")
        nl_parts.append(f"Ontvangen door {pname(receiver)}.")
    if intermediary:
        en_parts.append(f"Via {pname(intermediary)}.")
        nl_parts.append(f"Via {pname(intermediary)}.")
    if divine_recips:
        gods = ", ".join(d.get("en", d["name"]) for d in divine_recips)
        en_parts.append(f"For {gods}.")
        nl_parts.append(f"Voor {gods}.")
    if result.destination:
        dest_en = result.destination
        en_parts.append(f"Destination: {dest_en}.")
        nl_parts.append(f"Bestemming: {dest_en}.")
    if result.month:
        en_parts.append(f"Dated month {result.month}" +
                        (f", day {result.day}" if result.day else "") + ".")
        nl_parts.append(f"Gedateerd maand {result.month}" +
                        (f", dag {result.day}" if result.day else "") + ".")

    return {"en": " ".join(en_parts), "nl": " ".join(nl_parts)}


def load_database():
    tablets = {}
    with open(DATABASE, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("transliteration", "").strip():
                tablets[row["id_text"]] = row
    return tablets


def build_tablet_index():
    index = []
    with open(EXTRACTED, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("has_transliteration") == "1":
                index.append({
                    "id": row["tablet_id"],
                    "designation": row.get("designation", ""),
                    "date": row.get("date_of_origin", ""),
                    "tx": row.get("transaction_type", ""),
                    "animals": int(row.get("total_animals", 0)),
                    "confidence": row.get("extraction_score", ""),
                })
    return index


class VisualizerHandler(SimpleHTTPRequestHandler):
    tablets = None
    tablet_index = None
    _corpus_stats = None
    _timeline = None
    _animals_timeline = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(BASE_DIR), **kwargs)

    def do_GET(self):
        if self.path == "/api/index":
            self.send_json(self.tablet_index)
        elif self.path.startswith("/api/tablet/"):
            tid = self.path.split("/")[-1]
            if tid in self.tablets:
                row = self.tablets[tid]
                data = annotate_tablet(
                    tid, row["transliteration"], row.get("dates_referenced", "")
                )
                data["designation"] = row.get("designation", "")
                data["date_of_origin"] = row.get("dates_referenced", "")
                self.send_json(data)
            else:
                self.send_error(404, f"Tablet {tid} not found")
        elif self.path.startswith("/api/random"):
            import random
            tid = random.choice(list(self.tablets.keys()))
            row = self.tablets[tid]
            data = annotate_tablet(
                tid, row["transliteration"], row.get("dates_referenced", "")
            )
            data["designation"] = row.get("designation", "")
            data["date_of_origin"] = row.get("dates_referenced", "")
            self.send_json(data)
        elif self.path == "/api/stats":
            self.send_json(self._corpus_stats)
        elif self.path == "/api/timeline":
            self.send_json(self._timeline)
        elif self.path.startswith("/api/animals_timeline"):
            from urllib.parse import urlparse, parse_qs
            qs = parse_qs(urlparse(self.path).query)
            flow = (qs.get("flow") or [None])[0]
            excl_raw = (qs.get("exclude") or [""])[0]
            exclude = [t for t in excl_raw.split(",") if t] if excl_raw else None
            # Skip the recompute if no filters are set — return the cached default.
            if not flow and not exclude:
                self.send_json(self._animals_timeline)
            else:
                self.send_json(aggregate_animals_timeline(flow=flow, exclude=exclude))
        elif self.path.startswith("/api/recipients_timeline"):
            from urllib.parse import urlparse, parse_qs
            qs = parse_qs(urlparse(self.path).query)
            lens = (qs.get("lens") or ["deity"])[0]
            flow = (qs.get("flow") or [None])[0]
            excl_raw = (qs.get("exclude") or [""])[0]
            exclude = [t for t in excl_raw.split(",") if t] if excl_raw else None
            self.send_json(aggregate_recipients_timeline(lens=lens, flow=flow, exclude=exclude))
        elif self.path.startswith("/api/animals_cell"):
            from urllib.parse import urlparse, parse_qs
            qs = parse_qs(urlparse(self.path).query)
            animal = (qs.get("animal") or [""])[0]
            period = (qs.get("period") or [""])[0]
            gran   = (qs.get("granularity") or ["year"])[0]
            flow = (qs.get("flow") or [None])[0]
            excl_raw = (qs.get("exclude") or [""])[0]
            exclude = [t for t in excl_raw.split(",") if t] if excl_raw else None
            self.send_json(get_animals_cell(animal, period, gran,
                                            flow=flow, exclude=exclude))
        else:
            super().do_GET()

    def send_json(self, data):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", len(body))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


def compute_corpus_stats(index):
    from collections import Counter
    tx_counts = Counter()
    conf_counts = Counter()
    total_animals = 0
    for t in index:
        tx_counts[t["tx"] or "unknown"] += 1
        conf_counts[t["confidence"] or "none"] += 1
        total_animals += t["animals"]
    return {
        "total_tablets": len(index),
        "total_animals": total_animals,
        "by_transaction": dict(tx_counts.most_common()),
        "by_confidence": dict(conf_counts),
    }


# ---------------------------------------------------------------------------
# Timeline / officials activity
# ---------------------------------------------------------------------------

# Reign sequence for the corpus span. The y-axis "absolute year" is computed
# as ruler_offset[ruler] + regnal_year. Šulgi data here only covers his last
# years (42–48) since Puzriš-Dagan was founded in Š.39.
RULER_ORDER = [
    ("Šulgi",      "Š",  48),    # 48-year reign
    ("Amar-Suen",  "AS",  9),    # 9 years
    ("Šū-Suen",    "ŠS",  9),    # 9 years
    ("Ibbi-Suen",  "IS", 24),    # 24 years (corpus only reaches IS.02)
]


def _ruler_index(ruler: str) -> int:
    for i, (name, _abbr, _len) in enumerate(RULER_ORDER):
        if name == ruler:
            return i
    return -1


def _period_label(ruler: str, year: int) -> str:
    for name, abbr, _len in RULER_ORDER:
        if name == ruler:
            return f"{abbr}.{year:02d}"
    return f"{ruler}.{year}"


def _split_persons(field: str) -> list[str]:
    if not field:
        return []
    return [n.strip() for n in field.split(";") if n.strip()]


# ---------------------------------------------------------------------------
# Tenure overrides for officials whose role changed mid-corpus.
#
# The OFFICIALS_TO_OFFICE map in drehem_extract.py is one office per name.
# A few officials had distinct, well-attested careers in two bureaus and
# really should be split. The override key is the ATF name; the value is
# an ordered list of phases. Each phase declares the inclusive
# (ruler, regnal_year, month) cut-off and the role the official held
# during that span. Phases are evaluated in order; the first phase whose
# end-date is on or after the tablet's date wins.
#
# A None component matches any value ("up to AS.09 month 7" inclusive →
# any earlier ruler / earlier year, plus AS.09 months 1–7).
#
# Reference (Tsouparopoulou 2013, Sigrist 1992):
#   Intaea served the Shepherds–LuNingirsu family AS.03–AS.09.07 before
#   being promoted to Chief Official from AS.09.08 through IS.02.
# ---------------------------------------------------------------------------

# (ruler_abbr or None, year or None, month or None)
TENURE_PHASES = {
    "in-ta-e3-a": [
        # Up to and including AS.09 month 7 → Shepherds-LuNingirsu
        {"end": ("AS", 9, 7),  "office": "S", "sub_office": "Shepherds-LuNingirsu"},
        # Anything later → Chief Official
        {"end": (None, None, None), "office": "C", "sub_office": "Chief Official"},
    ],
}

_RULER_ABBR = {"Šulgi": "Š", "Amar-Suen": "AS", "Šū-Suen": "ŠS", "Ibbi-Suen": "IS"}
_RULER_RANK = {abbr: i for i, abbr in enumerate(["Š", "AS", "ŠS", "IS"])}


def _date_le(a, b):
    """Compare two (ruler_abbr, year, month) tuples; None on b means infinity."""
    if b == (None, None, None):
        return True
    if b[0] is None:
        return True
    ar = _RULER_RANK.get(a[0], -1)
    br = _RULER_RANK.get(b[0], -1)
    if ar != br:
        return ar < br
    ay = a[1] or 0
    by = b[1] or 0
    if ay != by:
        return ay <= by
    am = a[2] or 0
    bm = b[2] or 99
    return am <= bm


def _resolved_role(name, ruler_abbr, year, month, default_office, default_sub):
    """Apply TENURE_PHASES override and return (office, sub_office)."""
    phases = TENURE_PHASES.get(name)
    if not phases:
        return default_office, default_sub
    here = (ruler_abbr, year or 0, month or 0)
    for ph in phases:
        if _date_le(here, ph["end"]):
            return ph["office"], ph["sub_office"]
    return default_office, default_sub


def compute_timeline_data():
    """Build per-official activity grid + transaction edges.

    For each known official (member of OFFICIALS_TO_OFFICE):
        – tablets per regnal-year period
        – total tablets
        – outgoing edges (this official → receiver) and incoming
          (source → this official) when both ends are recognised officials.

    Officials listed in TENURE_PHASES are split into one synthetic entry
    per phase (e.g. Intaea S → C), each tracked independently with its
    own date range and edges.
    """
    from collections import defaultdict, Counter

    OFFICE_LABELS = {
        "C": "Chief Official",
        "D": "Disbursal Office",
        "S": "Shepherds Office",
        "X": "Dead Animals Office",
    }

    # ORACC name normalization — used to provide a "standardized name" view
    # (e.g. "ab-ba-sa6-ga" → "Abbasaga"). Falls back to the raw ATF token
    # when the official is not in the dictionary.
    try:
        from build_name_dictionary import normalize_name as _norm
    except Exception:
        _norm = None

    def _canon(name: str) -> str:
        if _norm is None:
            return name
        try:
            r = _norm(name)
        except Exception:
            return name
        if r and r.get("canonical"):
            return r["canonical"]
        return name

    def _new_record(synthetic_key, atf_name, office, sub_office, phase_label=None):
        return {
            # `name` is the unique key that edges and click-handlers reference.
            # When an official has split tenure it becomes synthetic
            # (e.g. "in-ta-e3-a#S"); otherwise it is identical to atf_name.
            "name": synthetic_key,
            "atf_name": atf_name,
            "normalized_name": _canon(atf_name),
            "office": office,
            "office_label": OFFICE_LABELS.get(office, office),
            "sub_office": sub_office,
            "phase": phase_label,
            "by_period": Counter(),
            "first_period": None,
            "last_period": None,
            "first_year_idx": None,
            "last_year_idx": None,
            "total_tablets": 0,
            "as_source": 0,
            "as_receiver": 0,
            "as_intermediary": 0,
        }

    # `officials` maps a synthetic key (the ATF name plus an optional phase
    # suffix when the career spans multiple offices) to one record. This is
    # the dictionary the timeline renders. We also keep a reverse index
    # `phase_keys[name]` so the per-tablet date resolver can pick the right
    # bucket without re-scanning.
    officials = {}
    phase_keys = {}   # ATF name -> list of synthetic keys, in phase order

    for name, (office, sub) in OFFICIALS_TO_OFFICE.items():
        if name in TENURE_PHASES:
            keys = []
            for ph in TENURE_PHASES[name]:
                key = f"{name}#{ph['office']}"  # e.g. in-ta-e3-a#S
                officials[key] = _new_record(
                    synthetic_key=key,
                    atf_name=name,
                    office=ph["office"],
                    sub_office=ph["sub_office"],
                    phase_label=ph["office"],
                )
                keys.append(key)
            phase_keys[name] = keys
        else:
            officials[name] = _new_record(name, name, office, sub)
            phase_keys[name] = [name]

    edges = Counter()   # (source, receiver) -> tablet count
    periods_seen = set()

    def _resolve_key(name, ruler_abbr, year, month):
        """Pick the right phase key for a given ATF name and tablet date."""
        keys = phase_keys.get(name)
        if not keys:
            return None
        if len(keys) == 1:
            return keys[0]
        # Multi-phase: walk the override list, find the first phase that contains the date.
        here = (ruler_abbr, year or 0, month or 0)
        for ph, key in zip(TENURE_PHASES[name], keys):
            if _date_le(here, ph["end"]):
                return key
        return keys[-1]

    with open(EXTRACTED, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            ruler = row.get("ruler", "")
            r_idx = _ruler_index(ruler)
            if r_idx < 0:
                continue
            try:
                year = int(row.get("regnal_year") or 0)
            except ValueError:
                year = 0
            if year <= 0:
                continue
            try:
                month = int(row.get("month_number") or 0)
            except ValueError:
                month = 0
            ruler_abbr = _RULER_ABBR.get(ruler, ruler)

            label = _period_label(ruler, year)
            # year_idx must order tablets across reigns. A flat sum collides
            # when a tablet is dated past its reign's nominal length
            # (e.g. AS.10 vs ŠS.01 — Amar-Suen ruled 9 years, but a few
            # tablets carry an AS.10 date). A (ruler_idx, year) tuple keeps
            # AS.10 between AS.09 and ŠS.01 where it belongs.
            year_idx = (r_idx, year)
            periods_seen.add((year_idx, label))

            sources = _split_persons(row.get("source", ""))
            receivers = _split_persons(row.get("receiver", ""))
            intermediaries = _split_persons(row.get("intermediary", ""))

            # Resolve each name to a *phase key* — for officials with split
            # tenures (e.g. Intaea), this routes the tablet to whichever
            # bureau they served in at the time of the tablet.
            src_keys = [k for s in sources if (k := _resolve_key(s, ruler_abbr, year, month))]
            rcv_keys = [k for r in receivers if (k := _resolve_key(r, ruler_abbr, year, month))]
            int_keys = [k for m in intermediaries if (k := _resolve_key(m, ruler_abbr, year, month))]

            present = set()
            for k in src_keys:
                present.add(k); officials[k]["as_source"] += 1
            for k in rcv_keys:
                present.add(k); officials[k]["as_receiver"] += 1
            for k in int_keys:
                present.add(k); officials[k]["as_intermediary"] += 1

            for k in present:
                o = officials[k]
                o["by_period"][label] += 1
                o["total_tablets"] += 1
                if o["first_year_idx"] is None or year_idx < o["first_year_idx"]:
                    o["first_year_idx"] = year_idx
                    o["first_period"] = label
                if o["last_year_idx"] is None or year_idx > o["last_year_idx"]:
                    o["last_year_idx"] = year_idx
                    o["last_period"] = label

            # Network edges: source → receiver pairs of known officials,
            # using the resolved phase keys so a Shepherd-era Intaea is
            # distinct from a Chief-era Intaea in the network.
            for s in src_keys:
                for r in rcv_keys:
                    if r != s:
                        edges[(s, r)] += 1

    periods = [label for _idx, label in sorted(periods_seen)]

    # Convert Counters to dicts and drop officials with zero activity
    out_officials = []
    for o in officials.values():
        if o["total_tablets"] == 0:
            continue
        o["by_period"] = dict(o["by_period"])
        # Year-idx tuples (r_idx, year) don't survive JSON round-trips
        # cleanly; the front-end only uses these for span-band sizing,
        # so we collapse them to a single integer for transport.
        if o["first_year_idx"] is not None:
            r_idx0, y0 = o["first_year_idx"]
            o["first_year_idx"] = r_idx0 * 100 + y0
            r_idx1, y1 = o["last_year_idx"]
            o["last_year_idx"] = r_idx1 * 100 + y1
        out_officials.append(o)

    # Sort officials: by office then by first-active period
    office_rank = {"C": 0, "D": 1, "S": 2, "X": 3}
    out_officials.sort(key=lambda o: (
        office_rank.get(o["office"], 99),
        o["sub_office"],
        o["first_year_idx"] if o["first_year_idx"] is not None else 99999,
        o["name"],
    ))

    out_edges = [
        {"source": s, "target": t, "count": c}
        for (s, t), c in edges.most_common()
    ]

    return {
        "periods": periods,
        "officials": out_officials,
        "edges": out_edges,
        "office_labels": OFFICE_LABELS,
    }


# ---------------------------------------------------------------------------
# Animals timeline / livestock breakdown
# ---------------------------------------------------------------------------

# Coarse category grouping for the stacked-area view. Each animal term in
# animals_detail is matched against its prefix (before the first hyphen
# or space) and routed to one of these buckets. Anything not listed falls
# under "other". Categories are intentionally coarse — fine-grained
# species/qualifier distinctions surface in the drill-down.
ANIMAL_CATEGORIES = {
    "sheep_adult":  {"label": "Sheep (adult)",  "color": "#22c55e",
                     "members": {"udu", "u8"}},
    "sheep_young":  {"label": "Sheep (young)",  "color": "#86efac",
                     "members": {"sila4", "kir11"}},
    "goat_adult":   {"label": "Goats (adult)",  "color": "#0ea5e9",
                     "members": {"masz2", "ud5"}},
    "goat_young":   {"label": "Goats (young)",  "color": "#7dd3fc",
                     "members": {"masz", "masz-da3"}},
    "cattle_adult": {"label": "Cattle (adult)", "color": "#a855f7",
                     "members": {"gu4", "ab2"}},
    "cattle_young": {"label": "Cattle (young)", "color": "#d8b4fe",
                     "members": {"amar"}},
    "equids":       {"label": "Equids",         "color": "#f59e0b",
                     "members": {"ansze", "anše", "{ansze}kunga2"}},
    "other":        {"label": "Other",          "color": "#94a3b8",
                     "members": set()},
}


def _animal_base(animal_term: str) -> str:
    """Strip qualifiers and curly-brace determinatives to a base species token.

    'udu-niga'        → 'udu'
    'udu'             → 'udu'
    'masz2-gal-niga'  → 'masz2'
    'amar masz-da3'   → 'amar'
    '{ansze}kunga2'   → '{ansze}kunga2'  (preserve composite)
    """
    if not animal_term:
        return ""
    # Whole-token composite? keep verbatim for equids etc.
    if animal_term.startswith("{") and "}" in animal_term:
        return animal_term
    # Otherwise take the part before the first hyphen or space.
    head = re.split(r"[-\s]", animal_term, 1)[0]
    return head


def _animal_category(base: str) -> str:
    for key, meta in ANIMAL_CATEGORIES.items():
        if base in meta["members"]:
            return key
    return "other"


# Pattern matches `count×animal-qualifier` entries.
# count is either an integer or `[imp:N]` (deterministic imputation).
_ANIMAL_ENTRY_RE = re.compile(r"(\[imp:(\d+)\]|(\d+))\s*[×x]\s*([^,]+)")

# Cached cell-level contributions populated by _build_animal_contrib_cache().
# Keyed by animal_base -> period_label -> [{tablet, count, animal, tx}].
# Each contrib record now carries the tablet's transaction_type so the
# aggregator can filter by flow (intake / disbursal / internal transfer)
# without re-reading the CSV.
ANIMAL_CONTRIB_YEAR = {}
ANIMAL_CONTRIB_MONTH = {}
# Recipient (deity / destination / destination category) caches — same
# shape as the animal caches, so the same aggregator can be reused.
DEITY_CONTRIB_YEAR = {}
DEITY_CONTRIB_MONTH = {}
DEST_CONTRIB_YEAR = {}
DEST_CONTRIB_MONTH = {}
DESTCAT_CONTRIB_YEAR = {}
DESTCAT_CONTRIB_MONTH = {}
# tablet_id -> (period_y, period_m_or_None, tx) — used for tablets-per-period
# counts under filters (a tablet counts iff it has any matching contrib).
TABLET_PERIOD_TX = {}
# Sorted period labels — populated alongside the contrib cache.
PERIODS_YEAR = []
PERIODS_MONTH = []
# Per-period transaction-type tally — kept un-filtered (corpus-wide) for the
# transaction breakdown panel; not affected by flow/exclude.
BY_PERIOD_TX = {}


def _parse_animals_detail(detail: str):
    """Yield (count, animal_term) tuples from an animals_detail cell."""
    for m in _ANIMAL_ENTRY_RE.finditer(detail or ""):
        if m.group(2):
            count = int(m.group(2))
        else:
            count = int(m.group(3))
        animal = m.group(4).strip()
        if animal:
            yield count, animal


# Map normalized transaction_type labels (as produced by the extractor) to
# coarse Drehem flow direction. Adjust here if the philological reading
# changes — sub_disbursement is the most defensible flip case (sza3-bi-ta
# is technically out-flow but already accounted for in its parent expenditure,
# so counting it as 'internal' avoids double-counting).
TX_FLOW_GROUPS = {
    "delivery":         "in",        # mu-kux(DU): intake from external supplier
    "royal_delivery":   "in",        # mu-DU lugal: royal/court delivery
    "birth_record":     "in",        # animal joins the herd (no Sumerian flow term)
    "expenditure":      "out",       # ba-zi / ba-an-zi: disbursement from account
    "regular_offering": "out",       # sa2-du11 / dingir gub-ba: fixed cultic outflow
    "transfer":         "internal",  # i3-dab5: inter-office transfer
    "receipt":          "internal",  # szu ba-ti: physical-custody receipt
    "running_account":  "internal",  # nig2-ka9: ledger summary, no flow movement
    "deficit_account":  "internal",  # la2-i3: deficit ledger
    "sub_disbursement": "internal",  # sza3-bi-ta: subline of an expenditure already counted
}


def _tx_flow(tx: str) -> str:
    """Classify a transaction_type label into 'in' / 'out' / 'internal' / 'other'."""
    return TX_FLOW_GROUPS.get((tx or "").lower(), "other")


def _flow_match(tx: str, flow_filter: str) -> bool:
    """Return True iff a record's tx matches the requested flow filter.

    `flow_filter` is one of: None, "all", "in", "out", "internal", "external".
    "external" is shorthand for in+out (the 'honest' Drehem flow, with internal
    transfers excluded so animals are not double-counted as they shuffle
    between bureaus).
    """
    if not flow_filter or flow_filter == "all":
        return True
    f = _tx_flow(tx)
    if flow_filter == "external":
        return f in ("in", "out")
    return f == flow_filter


def _build_animal_contrib_cache():
    """Read EXTRACTED once; populate the module-level contrib caches.

    Done at startup. Subsequent /api/animals_timeline requests aggregate
    from these caches with whatever filter parameters the client passed,
    avoiding a re-read of the CSV.
    """
    from collections import Counter, defaultdict

    contrib_year = defaultdict(lambda: defaultdict(list))
    contrib_month = defaultdict(lambda: defaultdict(list))
    # Recipient lenses: deity (multi-valued, split on '; '), destination
    # (single string), destination_category (single label). Each tablet's
    # contribution to a recipient is the SUM of its animal counts — the
    # whole shipment goes to the named recipient(s).
    deity_year = defaultdict(lambda: defaultdict(list))
    deity_month = defaultdict(lambda: defaultdict(list))
    dest_year = defaultdict(lambda: defaultdict(list))
    dest_month = defaultdict(lambda: defaultdict(list))
    destcat_year = defaultdict(lambda: defaultdict(list))
    destcat_month = defaultdict(lambda: defaultdict(list))
    tx_by_period_y = defaultdict(Counter)
    tablet_period_tx = {}
    period_idx_year = {}
    period_idx_month = {}

    with open(EXTRACTED, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            ruler = row.get("ruler", "")
            r_idx = _ruler_index(ruler)
            if r_idx < 0:
                continue
            try:
                year = int(row.get("regnal_year") or 0)
            except ValueError:
                year = 0
            if year <= 0:
                continue
            try:
                month = int(row.get("month_number") or 0)
            except ValueError:
                month = 0

            label_y = _period_label(ruler, year)
            label_m = f"{label_y}.{month:02d}" if 1 <= month <= 13 else None
            period_idx_year[label_y] = (r_idx, year)
            if label_m is not None:
                period_idx_month[label_m] = (r_idx, year, month)

            entries = list(_parse_animals_detail(row.get("animals_detail", "")))
            if not entries:
                continue

            tx = row.get("transaction_type") or "unknown"
            tablet_period_tx[row["tablet_id"]] = (label_y, label_m, tx)
            tx_by_period_y[label_y][tx] += 1

            for count, animal in entries:
                base = _animal_base(animal)
                rec = {"tablet": row["tablet_id"], "count": count,
                       "animal": animal, "tx": tx}
                contrib_year[base][label_y].append(rec)
                if label_m:
                    contrib_month[base][label_m].append(rec)

            # ─── Recipient lenses (deity / destination / destcat) ─────────
            tablet_total = sum(c for c, _ in entries)
            if tablet_total <= 0:
                continue
            rec_full = {"tablet": row["tablet_id"], "count": tablet_total,
                        "animal": "", "tx": tx}
            deities_raw = (row.get("divine_recipients") or "").strip()
            if deities_raw:
                # Sumerologists list co-recipients with "; "; we split so a
                # joint Enlil+Ninlil offering counts toward each individually.
                for d in (s.strip() for s in deities_raw.split(";")):
                    if d:
                        deity_year[d][label_y].append(rec_full)
                        if label_m:
                            deity_month[d][label_m].append(rec_full)
            dest_raw = (row.get("destination") or "").strip()
            if dest_raw:
                dest_year[dest_raw][label_y].append(rec_full)
                if label_m:
                    dest_month[dest_raw][label_m].append(rec_full)
            destcat_raw = (row.get("destination_category") or "").strip()
            if destcat_raw:
                destcat_year[destcat_raw][label_y].append(rec_full)
                if label_m:
                    destcat_month[destcat_raw][label_m].append(rec_full)

    global ANIMAL_CONTRIB_YEAR, ANIMAL_CONTRIB_MONTH, TABLET_PERIOD_TX
    global PERIODS_YEAR, PERIODS_MONTH, BY_PERIOD_TX
    global DEITY_CONTRIB_YEAR, DEITY_CONTRIB_MONTH
    global DEST_CONTRIB_YEAR, DEST_CONTRIB_MONTH
    global DESTCAT_CONTRIB_YEAR, DESTCAT_CONTRIB_MONTH
    ANIMAL_CONTRIB_YEAR = {a: dict(d) for a, d in contrib_year.items()}
    ANIMAL_CONTRIB_MONTH = {a: dict(d) for a, d in contrib_month.items()}
    DEITY_CONTRIB_YEAR = {k: dict(d) for k, d in deity_year.items()}
    DEITY_CONTRIB_MONTH = {k: dict(d) for k, d in deity_month.items()}
    DEST_CONTRIB_YEAR = {k: dict(d) for k, d in dest_year.items()}
    DEST_CONTRIB_MONTH = {k: dict(d) for k, d in dest_month.items()}
    DESTCAT_CONTRIB_YEAR = {k: dict(d) for k, d in destcat_year.items()}
    DESTCAT_CONTRIB_MONTH = {k: dict(d) for k, d in destcat_month.items()}
    TABLET_PERIOD_TX = tablet_period_tx
    PERIODS_YEAR = sorted(period_idx_year.keys(), key=lambda p: period_idx_year[p])
    PERIODS_MONTH = sorted(period_idx_month.keys(), key=lambda p: period_idx_month[p])
    BY_PERIOD_TX = {k: dict(v) for k, v in tx_by_period_y.items()}


def _aggregate_dim(year_cache, month_cache, category_fn,
                    flow=None, exclude=None, min_tablets=2,
                    extra_payload=None):
    """Generic per-period aggregator. Used by both the animals timeline
    (lens=animal) and the recipients timeline (lens=deity/dest/destcat).

    `year_cache` / `month_cache` — {dim_key: {period_label: [contrib]}}.
    `category_fn(dim_key)` — string used by the front-end for row coloring.
    `min_tablets` — drop dim entries with fewer matching tablets (after
        filters). Defaults to 2 for animals; recipients pass 1 because
        even single-tablet deities are interesting.
    """
    from collections import Counter

    exclude_set = set(exclude or ())

    # ─── Per-tablet matching: which tablets pass the filter? ───────────────
    tablets_by_period_y = Counter()
    tablets_by_period_m = Counter()
    for tid, (py, pm, tx) in TABLET_PERIOD_TX.items():
        if tid in exclude_set:
            continue
        if not _flow_match(tx, flow):
            continue
        tablets_by_period_y[py] += 1
        if pm:
            tablets_by_period_m[pm] += 1

    # ─── Per-animal aggregates ─────────────────────────────────────────────
    def _summarize(contribs_by_period):
        out_count, out_tabs, out_max, total_c, total_t = {}, {}, {}, 0, 0
        for period, contribs in contribs_by_period.items():
            kept = [c for c in contribs
                    if c["tablet"] not in exclude_set
                    and _flow_match(c["tx"], flow)]
            if not kept:
                continue
            psum = sum(c["count"] for c in kept)
            total_c += psum
            total_t += len(kept)
            out_count[period] = psum
            out_tabs[period] = len(kept)
            out_max[period] = max(c["count"] for c in kept)
        return out_count, out_tabs, out_max, total_c, total_t

    rows_out = []
    by_period_total_y = Counter()
    by_period_total_m = Counter()
    for key, year_buckets in year_cache.items():
        cy, ty, mxy, tc, tt = _summarize(year_buckets)
        cm, tm, mxm, _, _ = _summarize(month_cache.get(key, {}))
        if tt < min_tablets:
            continue
        for p, v in cy.items():
            by_period_total_y[p] += v
        for p, v in cm.items():
            by_period_total_m[p] += v
        all_kept = []
        for contribs in year_buckets.values():
            for c in contribs:
                if c["tablet"] in exclude_set:
                    continue
                if not _flow_match(c["tx"], flow):
                    continue
                all_kept.append(c)
        all_kept.sort(key=lambda c: -c["count"])
        rows_out.append({
            "name": key,
            "category": category_fn(key),
            "label": key,
            "by_period":         cy,
            "by_period_tablets": ty,
            "by_period_max":     mxy,
            "by_month":          cm,
            "by_month_tablets":  tm,
            "by_month_max":      mxm,
            "top_contributors":  all_kept[:8],
            "total_count":       tc,
            "total_tablets":     tt,
        })
    rows_out.sort(key=lambda a: (-a["total_tablets"], -a["total_count"]))

    payload = {
        "periods":          PERIODS_YEAR,
        "periods_month":    PERIODS_MONTH,
        "by_period_total":  dict(by_period_total_y),
        "by_month_total":   dict(by_period_total_m),
        "by_period_tx":     BY_PERIOD_TX,
        "tablets_by_period": dict(tablets_by_period_y),
        "tablets_by_month":  dict(tablets_by_period_m),
        "filter":            {"flow": flow or "all", "exclude": sorted(exclude_set)},
    }
    if extra_payload:
        payload.update(extra_payload)
    return rows_out, payload


def aggregate_animals_timeline(flow=None, exclude=None):
    """Aggregate the cached per-animal contribs under the given filters.

    `flow` — one of None / "all" / "in" / "out" / "internal" / "external".
    `exclude` — iterable of tablet IDs to drop from all aggregates.
    Returns the same shape as the legacy compute_animals_timeline().
    """
    rows, base = _aggregate_dim(
        ANIMAL_CONTRIB_YEAR, ANIMAL_CONTRIB_MONTH, _animal_category,
        flow=flow, exclude=exclude, min_tablets=2,
    )
    by_period_total_y = base["by_period_total"]
    sheep_to_tablet_y = {}
    for p, n_tab in base["tablets_by_period"].items():
        if n_tab > 0:
            sheep_to_tablet_y[p] = round(by_period_total_y[p] / n_tab, 1)
    base.update({
        "animals":          rows,
        "categories":       {k: {"label": v["label"], "color": v["color"]}
                             for k, v in ANIMAL_CATEGORIES.items()},
        "sheep_to_tablet":  sheep_to_tablet_y,
    })
    return base


# Lens classifiers — coarse colouring categories per recipient row so the
# front-end can colour the timeline by something meaningful even when the
# axis is not an animal taxonomy.
def _deity_category(name: str) -> str:
    """Group a divine recipient string by major cult center / pantheon
    branch. Quick substring heuristic — the order matters because some
    deity names share fragments (e.g. 'nanna' is a substring of 'inanna',
    so Inanna must be checked first)."""
    s = (name or "").lower()
    if "inanna" in s or "na-na-a" in s or "an-nu-ni-tum" in s:
        return "uruk"          # Inanna and her circle
    if "en-lil2" in s or "nin-lil2" in s or "nin-urta" in s or "nusku" in s:
        return "nippur"        # Enlil family — Nippur
    if "nanna" in s or "nin-gal" in s or "{d}suen" in s or "su'en" in s:
        return "ur"            # Nanna/Suen — Ur
    if "szara2" in s or "geszti" in s:
        return "umma"          # Šara — Umma
    if "utu" in s or "szerida" in s:
        return "larsa"         # Utu — Larsa/Sippar
    return "other"


# Front-end colours for the deity grouping (uses the existing category-color CSS variables).
DEITY_CATEGORIES = {
    "nippur": {"label": "Nippur (Enlil)",   "color": "#22c55e"},
    "ur":     {"label": "Ur (Nanna/Suen)",  "color": "#0ea5e9"},
    "uruk":   {"label": "Uruk (Inanna)",    "color": "#a855f7"},
    "umma":   {"label": "Umma (Šara)",      "color": "#f59e0b"},
    "larsa":  {"label": "Larsa (Utu)",      "color": "#fb923c"},
    "other":  {"label": "Other / minor",    "color": "#94a3b8"},
}

# Destination-category visual identity (mirrors the values already tagged
# by the extractor's DESTINATION_CATEGORIES table).
DESTCAT_COLORS = {
    "kitchen":         "#f59e0b",
    "city":            "#22c55e",
    "palace":          "#a855f7",
    "soldiers":        "#ef4444",
    "warehouse":       "#0ea5e9",
    "sacred-site":     "#facc15",
    "runners":         "#fb923c",
    "prebend-holders": "#86efac",
    "bala-obligation": "#7dd3fc",
    "guards":          "#fecaca",
    "dogs":            "#94a3b8",
    "fattening-house": "#86efac",
    "e-uzga":          "#d8b4fe",
    "sheephouse":      "#86efac",
    "other":           "#94a3b8",
}


def aggregate_recipients_timeline(lens="deity", flow=None, exclude=None):
    """Aggregate per-recipient flows. `lens` selects the dimension:
    'deity' / 'destination' / 'destcat'. Returns the same envelope as
    aggregate_animals_timeline (with the rows under key "rows" instead
    of "animals" — the front-end picks the right key)."""
    if lens == "destination":
        ycache, mcache = DEST_CONTRIB_YEAR, DEST_CONTRIB_MONTH
        # Categorise destinations by the extractor-assigned destination_category
        # (best-effort: rebuild from a quick lookup over destcat cache).
        dest_to_cat = {}
        for cat, buckets in DESTCAT_CONTRIB_YEAR.items():
            for period, recs in buckets.items():
                for r in recs:
                    dest_to_cat.setdefault(r["tablet"], cat)
        # We don't have a direct dest -> cat map here; fall back to a heuristic
        # category function based on the destination string itself.
        def cat_fn(dest):
            d = dest.lower()
            if "muhaldim" in d or "kitchen" in d:    return "kitchen"
            if "e2-gal" in d or "palace" in d:       return "palace"
            if "{ki}" in d or "nibru" in d or "uri5" in d: return "city"
            if "aga3-us2" in d or "soldier" in d:    return "soldiers"
            if "kiszib3" in d or "warehouse" in d:   return "warehouse"
            if "kas4" in d or "runner" in d:         return "runners"
            if "tum-ma-al" in d:                     return "sacred-site"
            return "other"
        categories_out = {k: {"label": k.replace("-", " ").title(), "color": v}
                          for k, v in DESTCAT_COLORS.items()}
        min_tab = 1
    elif lens == "destcat":
        ycache, mcache = DESTCAT_CONTRIB_YEAR, DESTCAT_CONTRIB_MONTH
        cat_fn = lambda x: x  # category IS the row
        categories_out = {k: {"label": k.replace("-", " ").title(), "color": v}
                          for k, v in DESTCAT_COLORS.items()}
        min_tab = 1
    else:  # default: 'deity'
        lens = "deity"
        ycache, mcache = DEITY_CONTRIB_YEAR, DEITY_CONTRIB_MONTH
        cat_fn = _deity_category
        categories_out = DEITY_CATEGORIES
        min_tab = 1

    rows, base = _aggregate_dim(
        ycache, mcache, cat_fn,
        flow=flow, exclude=exclude, min_tablets=min_tab,
    )
    base.update({
        "rows":       rows,
        "lens":       lens,
        "categories": categories_out,
    })
    return base


def compute_animals_timeline():
    """Startup entry: build the cache, return the unfiltered aggregation."""
    _build_animal_contrib_cache()
    return aggregate_animals_timeline()


def get_animals_cell(animal: str, period: str, granularity: str = "year",
                     limit: int = 100, flow=None, exclude=None):
    """Drill-down: return tablets that contributed to one (animal, period) cell.

    Honours the same flow / exclude filters as the timeline aggregator so
    the drill-down agrees with the chart.
    """
    src = ANIMAL_CONTRIB_MONTH if granularity == "month" else ANIMAL_CONTRIB_YEAR
    cell_all = src.get(animal, {}).get(period, [])
    exclude_set = set(exclude or ())
    cell = [c for c in cell_all
            if c["tablet"] not in exclude_set and _flow_match(c["tx"], flow)]
    if not cell:
        return {"animal": animal, "period": period, "granularity": granularity,
                "total_count": 0, "total_tablets": 0, "tablets": []}
    sorted_cell = sorted(cell, key=lambda c: -c["count"])[:limit]
    total_count = sum(c["count"] for c in cell)
    return {
        "animal": animal,
        "period": period,
        "granularity": granularity,
        "total_count": total_count,
        "total_tablets": len(cell),
        "tablets": sorted_cell,
    }


def serve(port=8585):
    print("Loading tablets...")
    VisualizerHandler.tablets = load_database()
    VisualizerHandler.tablet_index = build_tablet_index()
    VisualizerHandler._corpus_stats = compute_corpus_stats(VisualizerHandler.tablet_index)
    VisualizerHandler._timeline = compute_timeline_data()
    VisualizerHandler._animals_timeline = compute_animals_timeline()
    print(f"Loaded {len(VisualizerHandler.tablets)} tablets, "
          f"{len(VisualizerHandler._timeline['officials'])} active officials, "
          f"{len(VisualizerHandler._animals_timeline['animals'])} animal terms")

    server = HTTPServer(("", port), VisualizerHandler)
    print(f"\nTablet Visualizer running on http://localhost:{port}/tablet_vis.html")
    print("Press Ctrl+C to stop.\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down.")
        server.server_close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tablet extraction visualizer")
    parser.add_argument("--tablet", help="Export single tablet annotation as JSON")
    parser.add_argument("--port", type=int, default=8585)
    args = parser.parse_args()

    if args.tablet:
        tablets = load_database()
        if args.tablet in tablets:
            row = tablets[args.tablet]
            data = annotate_tablet(
                args.tablet, row["transliteration"], row.get("dates_referenced", "")
            )
            print(json.dumps(data, indent=2, ensure_ascii=False))
        else:
            print(f"Tablet {args.tablet} not found")
    else:
        serve(args.port)
