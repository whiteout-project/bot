from .minister_signup import in_window


def _minutes(time: str) -> int:
    return int(time[:2]) * 60 + int(time[3:5])


def _circular_distance(first: str, second: str) -> int:
    gap = abs(_minutes(first) - _minutes(second))
    return min(gap, 1440 - gap)


def _window_order(time: str, window_from: int) -> int:
    return ((int(time[:2]) - window_from) % 24) * 60 + int(time[3:5])


def rank_key(score: float | None, submitted_at: str | None) -> tuple:
    return -(score or 0), submitted_at or ""


def _ranked(applicants: list[dict]) -> list[dict]:
    return sorted(applicants, key=lambda ap: rank_key(ap["score"], ap["submitted_at"]))


def _pick_slot(applicant: dict, free: list[str]) -> str:
    usual = applicant.get("usual")
    window_from = applicant["window_from"]
    return min(free, key=lambda s: (
        _circular_distance(s, usual) if usual else 0,
        _window_order(s, window_from),
    ))


def suggest(slots: list[str], applicants: list[dict], taken: dict[str, int]) -> tuple[dict[int, str], list[int]]:
    ranked = _ranked(applicants)
    occupied = set(taken)
    placements: dict[int, str] = {}

    for applicant in ranked:
        locked = applicant.get("locked_time")
        if locked and locked not in occupied:
            placements[applicant["fid"]] = locked
            occupied.add(locked)

    for applicant in ranked:
        if applicant["fid"] in placements or applicant.get("locked_time"):
            continue
        free = [s for s in slots if s not in occupied
                and in_window(s, applicant["window_from"], applicant["window_until"])]
        if free:
            chosen = _pick_slot(applicant, free)
            placements[applicant["fid"]] = chosen
            occupied.add(chosen)

    didnt_fit = [ap["fid"] for ap in ranked if ap["fid"] not in placements]
    return placements, didnt_fit
