# Drehem tablet analysis

This is the code I put together for my bachelor's thesis. It reads transliterations of Ur III administrative tablets from Puzriš-Dagan (modern Drehem) and tries to pull out the useful bits: which animals, how many, who handed them over, who received them, and when. The point is to be able to count and compare these transactions across the whole archive instead of reading roughly 15,000 tablets one by one.

I'm self-taught and a bit rusty, so this is plain Python with nothing fancy bolted on. It does what I need for the thesis. There are rough edges, and I keep a running list of them in `validation/known_issues.md`.

## What's in here

- `drehem_extract.py` is the actual parser. You give it ATF transliteration text and it tries to recognise animals, people, their roles, destinations and the date.
- `tablet_visualizer.py` runs a little local website that shows one tablet with every word colour-coded (animal, person, deity, number, and so on) and an English/Dutch translation next to it. I mostly use it to check whether the parser got things right.
- `tablet_vis.html` is the page the visualizer serves.
- `build_name_dictionary.py` and `name_search.html` build and search a name list based on the ORACC dictionary, which helps the parser recognise personal names.
- `drehem.sh` and `Open Dashboard.command` are just shortcuts to run things.

## Running it

You need Python 3. There's no install step.

```bash
python3 tablet_visualizer.py --port 8585
```

Then open http://localhost:8585 in your browser. On a Mac you can also double-click `Open Dashboard.command`.

## Where the data comes from

The transliteration text comes from the public catalogue of the [Cuneiform Digital Library Initiative (CDLI)](https://cdli.ucla.edu/). The interpretation, the way tablets get sorted into the different offices, and any mistakes in here are mine.
