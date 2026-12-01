from cogs.minister_suggest import suggest

SLOTS = ["00:00"] + [f"{hour:02d}:{minute}" for hour in range(24) for minute in (15, 45)]


def a(fid, window_from=0, window_until=24, score=0, submitted_at="2026-11-01T10:00:00", usual=None, locked_time=None):
    return {
        "fid": fid, "window_from": window_from, "window_until": window_until, "score": score,
        "submitted_at": submitted_at, "usual": usual, "locked_time": locked_time,
    }


def test_higher_score_gets_contested_slot():
    placed, cut = suggest(["14:15"], [a(1, score=50), a(2, score=90)], {})
    assert placed == {2: "14:15"} and cut == [1]


def test_tie_goes_to_earlier_submission():
    early = a(1, score=70, submitted_at="2026-11-01T09:00:00")
    late = a(2, score=70, submitted_at="2026-11-01T11:00:00")
    placed, cut = suggest(["14:15"], [late, early], {})
    assert placed == {1: "14:15"} and cut == [2]


def test_locked_slot_kept():
    placed, _ = suggest(SLOTS, [a(1, score=1, locked_time="14:15"), a(2, score=99, usual="14:15")], {})
    assert placed[1] == "14:15"
    assert placed[2] != "14:15"


def test_locked_time_kept_outside_window():
    placed, _ = suggest(SLOTS, [a(1, 13, 20, locked_time="03:15")], {})
    assert placed[1] == "03:15"


def test_locked_time_in_taken_slot_does_not_fit():
    placed, cut = suggest(SLOTS, [a(1, locked_time="14:15")], {"14:15": 9})
    assert placed == {} and cut == [1]


def test_usual_time_preferred_inside_window():
    placed, _ = suggest(SLOTS, [a(1, 13, 20, usual="17:15")], {})
    assert placed[1] == "17:15"


def test_nearest_slot_to_usual_when_usual_is_outside_window():
    placed, _ = suggest(SLOTS, [a(1, 13, 20, usual="21:00")], {})
    assert placed[1] == "19:45"


def test_distance_to_usual_is_circular():
    placed, _ = suggest(SLOTS, [a(1, 0, 1, usual="23:50")], {})
    assert placed[1] == "00:00"


def test_distance_tie_goes_to_earlier_slot_in_window_order():
    placed, _ = suggest(["14:15", "14:45"], [a(1, 14, 15, usual="14:30")], {})
    assert placed[1] == "14:15"


def test_no_usual_picks_first_slot_in_window_order():
    placed, _ = suggest(SLOTS, [a(1, 13, 20)], {})
    assert placed[1] == "13:15"


def test_window_wraps_midnight():
    placed, _ = suggest(SLOTS, [a(1, 23, 1)], {})
    assert placed[1] == "23:15"


def test_window_order_wraps_past_midnight_when_late_slots_taken():
    placed, _ = suggest(SLOTS, [a(1, 23, 1)], {"23:15": 8, "23:45": 9})
    assert placed[1] == "00:00"


def test_non_applicant_slots_untouched():
    placed, cut = suggest(["14:15"], [a(1, 14, 15)], {"14:15": 9})
    assert placed == {} and cut == [1]


def test_missing_score_counts_as_zero():
    placed, cut = suggest(["14:15"], [a(1, score=None), a(2, score=1)], {})
    assert placed == {2: "14:15"} and cut == [1]


def test_didnt_fit_follows_ranking_order():
    _, cut = suggest([], [a(1, score=1), a(2, score=5), a(3, score=3)], {})
    assert cut == [2, 3, 1]
