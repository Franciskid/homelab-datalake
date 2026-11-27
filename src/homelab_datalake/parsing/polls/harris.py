# Vendored from the politico repository (scripts/pollslib/harris.py, 9df6d55). Do not edit here: change it there and run scripts/vendor-pollslib.py.
"""Read first-round and runoff voting intentions in Toluna / Harris Interactive barometer PDFs.

Both the full reports published on tolunacorporate.com and the notices filed with the Commission des sondages use the same
slide layout: one slide per hypothesis ("Intention de vote au 1er tour..." / "Intention de vote au 2nd tour...") with a
horizontal bar chart where each candidate's current-wave score sits immediately at the end of its bar, optionally followed
on the far right by a previous-wave reminder ("Rappels ...") or delta ("Evolution ...").
"""
import re

from . import auto
from . import tables as pt

FORMAT = "harris-barometer"

_SKIP_HEAD = re.compile(r"evolutions|reports? de voix|recapitulatif|proximite|selon le")
_ROUND1_HEAD = re.compile(r"intentions? de vote au (?:1er|premier) tour")
_ROUND2_HEAD = re.compile(r"intentions? de vote au (?:2nd|2e|2eme|second) tour")
_DASH = {"-", "–", "—", "−"}


def _page_round(page_text: str) -> tuple[int | None, str]:
    """Return (0 | 1 | None, hypothesis_label) for one page of a Harris barometer PDF."""
    lines = [line.strip() for line in page_text.splitlines() if line.strip()]
    if not lines:
        return None, ""
    head = pt.norm(" ".join(lines[:3]))
    if _SKIP_HEAD.search(head):
        return None, ""
    if _ROUND1_HEAD.search(head):
        ri = 0
    elif _ROUND2_HEAD.search(head):
        ri = 1
    else:
        return None, ""
    hyp = next((line for line in lines[:4] if pt.norm(line).startswith("hypothese")), "")
    return ri, hyp


def is_harris_report(pages: list[str]) -> bool:
    """True when the PDF is a Toluna / Harris Interactive report with individual hypothesis slides."""
    branding = pt.norm(" ".join(pages[:4] + pages[-2:]))
    if "harris interactive" not in branding and "toluna" not in branding:
        return False
    return any(_page_round(pg)[0] is not None for pg in pages)


def read_pages(pdf, pages: list[str], names: dict) -> tuple[list[list[dict]], list[str]]:
    """Extract ([round1_scenarios, round2_scenarios], problems) from a Harris barometer PDF."""
    alias_list = pt.aliases(names)
    rounds: list[list[dict]] = [[], []]
    seen: list[set] = [set(), set()]
    problems: list[str] = []

    for pno, pg in enumerate(pages, 1):
        ri, hyp = _page_round(pg)
        if ri is None:
            continue
        rows, _ = pt.table(pdf, pno, names, alias_list)
        scores: dict[str, float] = {}
        raw: dict[str, str] = {}
        for cid, _, cells in rows:
            if not cells:
                continue
            first_raw = cells[0][1].strip()
            if first_raw in _DASH:
                continue
            val, printed = auto.parse_cell(first_raw)
            if val is None:
                continue
            if cid in scores:
                problems.append(f"p. {pno}: repeated candidate {cid}")
                scores = {}
                break
            scores[cid] = val
            raw[cid] = printed
        if not scores:
            problems.append(f"p. {pno}: no candidate scores extracted from Harris hypothesis slide")
            continue
        sig = tuple(sorted(scores.items()))
        if sig in seen[ri]:
            continue
        seen[ri].add(sig)
        if ri == 1 and len(scores) == 2:
            label = " / ".join(names[c] for c in scores)
        else:
            label = hyp or f"Hypothèse · p. {pno}"
        rounds[ri].append({"label": label, "page": pno, "scores": scores, "raw": raw, "incomplete": False})

    return rounds, problems
