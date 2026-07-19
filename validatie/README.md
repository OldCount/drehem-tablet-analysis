# Validatiemap — reproductie van de scriptiecijfers

Deze map maakt elk kerncijfer uit de scriptie zelf nareken­baar. Elk script
leest alleen de bijgevoegde data (`drehem_database.csv`, `drehem_extracted.csv`,
`drehem_extracted_NIEUW.csv`) en sluit met een controle af: code 0 betekent dat
alle gecontroleerde getallen met de scriptie kloppen.

**Draaien** (vanuit deze map, Python 3):

```
python3 tel_regels.py                # paragraaf 2.2  — vaste regels van het script
python3 kerncijfers.py               # paragraaf 3.1, 3.2 — figuur 2, kantoren, samenstelling
python3 seizoen_en_robuustheid.py    # paragraaf 3.3  — permutatietoets + robuustheid (vereist numpy)
```

`drehem_extracted_NIEUW.csv` is de ša₃-bi-ta-gecorrigeerde uitvoer waarop het
volledige corpus (figuur 2 en de cijfers van §3.1) berust; het gefilterde
dagcorpus (§3.2–3.6) is ongevoelig voor die correctie en geeft op beide
bestanden dezelfde uitkomst.

## Wat verifieert wat

| Scriptie | Bewering | Script | Verwachte uitvoer |
|----------|----------|--------|-------------------|
| §2.2 | 428 vaste lijstregels (53 ambtenaren 4/26/17/6, 85 diertermen, 31 kwalificaties, 9 cijferwaarden, 14 maanden, 51 godennamen) | `tel_regels.py` | totaal 428; per kantoor C4/D26/S17/X6 |
| §3.1, figuur 2 | corpustotaal 1.564.165; i₃-dab₅ 32 / ba-zi 23 / samenvattend 17 / mu-kuₓ 12 / šu ba-ti 8 / overig 7 % | `kerncijfers.py` | exacte aantallen + percentages |
| §3.1 | zuivere kantooroverdracht ≈ 20 % | `kerncijfers.py` | 19,9 % (afgerond 20) |
| §3.2 | 61,5 % schapen, 23,5 % geiten, 9,5 % runderen; kleinvee : rund = 8,9 : 1 | `kerncijfers.py` | exact |
| §3.3, figuur 4b | feestcellen Ninurta II 2,09 / Inanna X 1,85 / Enlil XII 1,98 / Ninlil XII 2,08 boven de permutatieband | `seizoen_en_robuustheid.py` | vier cellen ✓ |
| §3.3, robuustheidsvoetnoot | de vier cellen blijven significant onder een conditionele nul (maandkansen ∝ tabletverdeling) | `seizoen_en_robuustheid.py` | uniform én conditioneel ✓ |

## Bestaande scripts elders in de map `cdli_data/`

Een aantal cijfers wordt al door bestaande scripts gereproduceerd:

| Scriptie | Script | Wat het doet |
|----------|--------|--------------|
| §3.1 marges (aanvoer 11–28 %, intern 37–62 %) | `../check_feedback_robustness.py` | onder-/bovengrenzen bij tabletten met meer dan één transactieformule |
| §3.1 dubbeltellingsfactor (1,7 gepaard; 1,20–1,25 corpusbreed) | `../verify_double_counting_factor.py` | gepaarde tabletten en corpusbrede herboeking |
| §2.3 betrouwbaarheid extractie | `../test_extraction_accuracy.py` | toetst de extractie tegen handmatig gecontroleerde tabletten (`validation/ground_truth.json`) |
| figuren 2–7 | `../figv3_figuur2..7_*.py` | tekenen elke figuur en drukken hun eigen controlewaarden af |

De extractie zelf, met alle hierboven getelde regels, staat in
`../drehem_extract.py`.
