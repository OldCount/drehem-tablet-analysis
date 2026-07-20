# Reproductie van de scriptiecijfers

Deze map maakt elk kerncijfer uit de scriptie zelf nareken­baar. Elk script
leest alleen de bevroren scriptiedata in `data/thesis/` (zie de README daar)
en sluit met een controle af: code 0 betekent dat alle gecontroleerde
getallen met de scriptie kloppen.

**Draaien** (vereist `pip install -e .` vanuit de repowortel):

```
python tel_regels.py                # paragraaf 2.2  — vaste regels van het script
python kerncijfers.py               # paragraaf 3.1, 3.2 — figuur 2, kantoren, samenstelling
python seizoen_en_robuustheid.py    # paragraaf 3.3  — permutatietoets + robuustheid (vereist numpy)
```

`data/thesis/extracted_corrected_2026-06.csv` is de ša₃-bi-ta-gecorrigeerde
uitvoer waarop het volledige corpus (figuur 2 en de cijfers van §3.1) berust;
het gefilterde dagcorpus (§3.2–3.6) is ongevoelig voor die correctie en geeft
op beide bestanden dezelfde uitkomst.

## Wat verifieert wat

| Scriptie | Bewering | Script | Verwachte uitvoer |
|----------|----------|--------|-------------------|
| §2.2 | 428 vaste lijstregels (53 ambtenaren 4/26/17/6, 85 diertermen, 31 kwalificaties, 9 cijferwaarden, 14 maanden, 51 godennamen) | `tel_regels.py` | totaal 428; per kantoor C4/D26/S17/X6 |
| §3.1, figuur 2 | corpustotaal 1.564.165; i₃-dab₅ 32 / ba-zi 23 / samenvattend 17 / mu-kuₓ 12 / šu ba-ti 8 / overig 7 % | `kerncijfers.py` | exacte aantallen + percentages |
| §3.1 | zuivere kantooroverdracht ≈ 20 % | `kerncijfers.py` | 19,9 % (afgerond 20) |
| §3.2 | 61,5 % schapen, 23,5 % geiten, 9,5 % runderen; kleinvee : rund = 8,9 : 1 | `kerncijfers.py` | exact |
| §3.3, figuur 4b | feestcellen Ninurta II 2,09 / Inanna X 1,85 / Enlil XII 1,98 / Ninlil XII 2,08 boven de permutatieband | `seizoen_en_robuustheid.py` | vier cellen ✓ |
| §3.3, robuustheidsvoetnoot | de vier cellen blijven significant onder een conditionele nul (maandkansen ∝ tabletverdeling) | `seizoen_en_robuustheid.py` | uniform én conditioneel ✓ |

## Bestaande scripts elders in de repo

Een aantal cijfers wordt al door bestaande scripts gereproduceerd:

| Scriptie | Script | Wat het doet |
|----------|--------|--------------|
| §3.1 marges (aanvoer 10–26 %, intern 45–67 %) | `../analysis/check_feedback_robustness.py` | onder-/bovengrenzen bij tabletten met meer dan één transactieformule |
| §3.1 dubbeltellingsfactor (rond 1,7 gepaard; corpusbreed 1,15 à 1,20 als ondergrens) | `../analysis/verify_double_counting_factor.py` | gepaarde tabletten en het aandeel aantoonbare herboekingen (15,9 % → 1,19) |
| §2.3 betrouwbaarheid extractie | `pytest tests/test_gold_standard.py` | toetst de extractie tegen handmatig gecontroleerde tabletten (`tests/data/ground_truth.json`) |
| figuren 2–7 | `../figures/figv3_figuur2..7_*.py` | tekenen elke figuur en drukken hun eigen controlewaarden af |

De extractie zelf, met alle hierboven getelde regels, staat in
`src/drehem/extract.py`.
