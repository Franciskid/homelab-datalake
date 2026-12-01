# Vendored from the politico repository (scripts/pollslib/ifop.py, 880f774). Do not edit here: change it there and run scripts/vendor-pollslib.py.
"""Read first-round and runoff voting intentions in Ifop-Fiducial presidential barometer PDFs.

The full barometer reports published on ifopgroup.com ("Baromètre de l'élection présidentielle – vague N") place all
current-wave hypotheses in two summary tables:
  - First-round summary ("Récapitulatif" + "premier tour"): one column per hypothesis, summing to 100 %.
  - Second-round summary ("Récapitulatif" + "second tour"): one column per duel (two candidates), summing to 100 %.

Reading the summary tables avoids the individual hypothesis slides, whose left-hand columns are "Rappel" columns from
earlier waves (July / August / October).
"""
import re

from . import auto
from . import tables as pt

FORMAT = "ifop-barometer"

_RECAP = re.compile(r"recapitulatif")
_VOTE = re.compile(r"intentions? de vote")
_ROUND1 = re.compile(r"(?:1er|premier) tour")
_ROUND2 = re.compile(r"(?:2nd|2e|2eme|second) tour")
_DASH = {"-", "–", "—", "−"}


def _recap_round(page_text: str) -> int | None:
    """Return 0 (first round recap), 1 (second round recap), or None for one page of an Ifop barometer PDF."""
    lines = [line.strip() for line in page_text.splitlines() if line.strip()]
    if not lines:
        return None
    head = pt.norm(" ".join(lines[:4]))
    if not (_RECAP.search(head) and _VOTE.search(head)):
        return None
    if _ROUND2.search(head):
        return 1
    if _ROUND1.search(head):
        return 0
    return None


def is_ifop_report(pages: list[str]) -> bool:
    """True when the PDF is an Ifop barometer report with a first-round (and optionally second-round) Récapitulatif table."""
    branding = pt.norm(" ".join(pages[:4] + pages[-2:]))
    if "ifop" not in branding:
        return False
    return any(_recap_round(pg) == 0 for pg in pages)


def _recap_columns(rows: list, tol: float = 12.0, min_rows: int = 2) -> list[float]:
    """Cluster numeric right-edges into column x-positions (min_rows=2 so two-candidate runoff columns are kept)."""
    xs = sorted(x for _, _, cells in rows for x, raw in cells if re.search(r"\d", raw))
    cols: list[list[float]] = []
    for x in xs:
        if cols and x - cols[-1][-1] <= tol:
            cols[-1].append(x)
        else:
            cols.append([x])
    return [sum(c) / len(c) for c in cols if len(c) >= min_rows]


def read_pages(pdf, pages: list[str], names: dict) -> tuple[list[list[dict]], list[str]]:
    """Extract ([round1_scenarios, round2_scenarios], problems) from an Ifop barometer PDF's Récapitulatif tables."""
    alias_list = pt.aliases(names)
    rounds: list[list[dict]] = [[], []]
    seen: list[set] = [set(), set()]
    problems: list[str] = []

    for pno, pg in enumerate(pages, 1):
        ri = _recap_round(pg)
        if ri is None:
            continue
        rows, _ = pt.table(pdf, pno, names, alias_list)
        cols = _recap_columns(rows, min_rows=2 if ri == 1 else 3)
        if not cols:
            problems.append(f"p. {pno}: no columns found in Ifop recap table")
            continue
        grid = pt.grid(rows, cols)
        found_on_page = 0
        for j in range(len(cols)):
            scores: dict[str, float] = {}
            raw: dict[str, str] = {}
            dup_cand = False
            for cid, _, vals in grid:
                cell = vals[j]
                if not cell or cell.strip() in _DASH:
                    continue
                val, printed = auto.parse_cell(cell)
                if val is None:
                    continue
                if cid in scores:
                    problems.append(f"p. {pno} col {j + 1}: repeated candidate {cid}")
                    dup_cand = True
                    break
                scores[cid] = val
                raw[cid] = printed
            if dup_cand or not scores:
                continue
            total = sum(scores.values())
            need = 2 if ri == 1 else 5
            if len(scores) < need or (ri == 1 and len(scores) != 2) or abs(total - 100) > 2:
                problems.append(f"p. {pno} col {j + 1}: invalid hypothesis ({len(scores)} candidates, sum {total:.1f})")
                continue
            sig = tuple(sorted(scores.items()))
            if sig in seen[ri]:
                continue
            seen[ri].add(sig)
            found_on_page += 1
            if ri == 1:
                label = " / ".join(names[c] for c in scores)
            else:
                label = f"Hypothèse {len(rounds[ri]) + 1} · p. {pno}"
            rounds[ri].append({"label": label, "page": pno, "scores": scores, "raw": raw, "incomplete": False})
        if not found_on_page:
            problems.append(f"p. {pno}: no valid hypotheses extracted from Ifop recap table")

    return rounds, problems
