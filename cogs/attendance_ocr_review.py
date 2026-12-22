"""Review UI for unified Foundry/Canyon sessions: registration, result, or both.

EventReviewView auto-detects mode from which row lists are populated; partial
sessions stay open so a later upload of the missing half enriches the record.
"""
from __future__ import annotations
import asyncio
import logging
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from typing import Optional

import discord

from . import ui_v2
from .pimp_my_bot import theme, menu_timeout, confirm_timeout, count_text
from .attendance_ocr_parsers import can_edit_session
from .bear_track import _isolate_rtl, _ltr_line
from .alliance_member_edit import new_member_name_input, unknown_fid_refusal
from .alliance_api_sync import look_up_new_member, store_new_member
from . import alliance_power_changes
from .attendance_ocr_parsers import (
    EVENT_TYPES,
    _STAT_LABELS,
    STATS_PANEL_EVENTS,
    load_alliance_roster,
    fuzzy_match_name,
    assign_unique_fids,
    _rematch_displaced_fids,
    update_users_combat_power,
    update_users_power,
    _record_attendance_row,
    _upsert_attendance_row,
    _mark_registered_as_absent,
    _close_session,
    delete_session,
    _find_or_create_session,
    _unmatched_id_floor,
    _normalize_for_match,
    learn_name_alias,
)

logger = logging.getLogger("alliance")

_STATUS_ICON = {
    "auto":     theme.verifiedIcon,
    "likely":   theme.warnIcon,
    "review":   theme.questionIcon,
    "manual":   theme.verifiedIcon,
    "no_match": theme.deniedIcon,
    "no_name":  theme.deniedIcon,
}

# Attendance is the headline status in complete/enriching mode — separate
# from the underlying roster-match quality so a green ✅ here always means
# "this player showed up", never "we identified them confidently".
_ATTENDANCE_ICON = {
    "present":      theme.verifiedIcon,
    "absent":       theme.deniedIcon,
    "needs_review": theme.warnIcon,
    "registered":   theme.timeIcon,
}

# Higher = better. Used when merging reg+result rows for the same fid to
# pick the stronger match label.
_MATCH_PRIORITY = {"no_match": 0, "no_name": 0, "review": 1,
                   "likely": 2, "auto": 3, "manual": 3}

# What the #number on a scoreboard card is called in this game.
CARD_NUMBER_WORD = "State"


def _card_name(card: dict) -> str:
    tag = f"[{card['tag']}] " if card.get("tag") else ""
    return f"{tag}{card.get('name') or ''}".strip()


def _repeated_text(numbers: list[int]) -> Optional[str]:
    """The '#449 is on more than one card.' sentence for numbers used twice, else None."""
    repeated = sorted({n for n in numbers if numbers.count(n) > 1})
    if not repeated:
        return None
    if len(repeated) == 1:
        return f"{CARD_NUMBER_WORD} #{repeated[0]} is on more than one card."
    return f"{CARD_NUMBER_WORD}s #{', #'.join(map(str, repeated))} are each on more than one card."


def _format_int(n: Optional[int]) -> str:
    return f"{int(n):,}" if n is not None else "—"


def _parse_value_input(raw: Optional[str]) -> Optional[int]:
    """Digits-only int from a user value field; None if it had no digits."""
    digits = re.sub(r"[^\d]", "", raw or "")
    return int(digits) if digits else None


def _format_compact(n: Optional[int]) -> str:
    if n is None:
        return "—"
    n = int(n)
    if n >= 1_000_000_000:
        return f"{n / 1_000_000_000:.1f}B"
    if n >= 1_000_000:
        return f"{n / 1_000_000:.1f}M"
    if n >= 1_000:
        return f"{n / 1_000:.1f}K"
    return str(n)


class EventReviewView(ui_v2.MenuLayout):
    """Review for a Foundry/Canyon event — mode auto-detected from the row lists."""

    ROWS_PER_PAGE = 25

    def __init__(self, session, *,
                 registration_value_label: str,
                 result_value_label: str,
                 existing_session_id: Optional[str] = None,
                 enriching_open_session_id: Optional[str] = None,
                 edit_mode: bool = False):
        super().__init__(timeout=menu_timeout())
        self.session = session
        # Opened from the settings/Mark flow to edit a saved session: each edit
        # autosaves, so we show Back instead of Submit/Cancel.
        self.edit_mode = edit_mode
        # "Simple" events (e.g. Alliance Showdown) have no registration and no
        # present/absent concept — everyone takes part; we only record who scored.
        # Suppresses the registration/absent framing in the review.
        self.simple = bool(getattr(session, "simple_results", False))
        self.registration_value_label = registration_value_label
        self.result_value_label = result_value_label
        # Set when re-uploading screenshots for a CLOSED event — Submit
        # updates the closed record in place.
        self.existing_session_id = existing_session_id
        # Set when this upload's result data matches an OPEN registration
        # session whose registered_rows we've loaded into memory — Submit
        # closes that session.
        self.enriching_open_session_id = enriching_open_session_id
        self.roster = load_alliance_roster(session.alliance_id)
        self.registered_rows = self._enrich_rows(session.registered_rows, kind="registration")
        self.result_rows = self._enrich_rows(session.result_rows, kind="result")
        # Move results off a duplicate-name twin that didn't register, so an
        # extra roster twin isn't pulled in as a phantom player.
        reg_fids = {r["fid"] for r in self.registered_rows if r.get("fid")}
        self._reconcile_result_twins(reg_fids)
        # Cache for the merged per-player view — building it is O(n²) and it's
        # consulted ~6× per render (embed, footer, dropdown count, components).
        # Invalidated in refresh(), which runs after every row-mutating edit.
        self._merged_cache: Optional[list[dict]] = None
        self.page = 0
        # When on, the dropdown + visible list show only rows still needing a
        # player assigned — so admins can fix a big roster without paging all.
        self.show_unmatched_only = False
        self._build()

    def _reconcile_result_twins(self, reg_fids: set) -> None:
        """A result row matched to a duplicate-name twin who didn't register is
        the same player as an unmatched registered twin — move it onto that fid
        so a 2-player event can't surface a phantom 3rd."""
        used = {r["fid"] for r in self.result_rows if r.get("fid")}
        open_reg = reg_fids - used
        for r in self.result_rows:
            if not open_reg:
                return
            fid = r.get("fid")
            if fid in reg_fids or not r.get("candidates"):
                continue
            for cand_fid, cand_nick, _score, status in r["candidates"]:
                if cand_fid in open_reg:
                    used.discard(fid)
                    r["fid"] = cand_fid
                    r["nickname"] = self._lookup_nickname(cand_fid) or cand_nick
                    r["status"] = status
                    used.add(cand_fid)
                    open_reg.discard(cand_fid)
                    break

    def _apply_fid_collision(self, bucket, keep_idx, fid) -> list[str]:
        """After an edit claimed `fid` for `keep_idx`, re-match any other row in
        `bucket` that also held it; return ephemeral notes on what moved."""
        notes = []
        for old_disp, new_fid, new_nick in _rematch_displaced_fids(
                bucket, keep_idx, fid, self._lookup_nickname):
            if new_fid:
                notes.append(f"**{_isolate_rtl(old_disp)}** re-matched to **{_isolate_rtl(new_nick)}**.")
            else:
                notes.append(f"**{_isolate_rtl(old_disp)}** now needs review. No other match found.")
        return notes

    def _enrich_rows(self, raw_rows: list[dict], *, kind: str) -> list[dict]:
        enriched = assign_unique_fids(
            raw_rows, self.roster, alliance_id=self.session.alliance_id)
        for r in enriched:
            r["_kind"] = kind
        return enriched

    def _lookup_nickname(self, fid: Optional[int]) -> Optional[str]:
        if fid is None:
            return None
        for f, nick in self.roster:
            if f == fid:
                return nick
        return None

    @property
    def has_registration(self) -> bool:
        return bool(self.registered_rows)

    @property
    def has_result(self) -> bool:
        return bool(self.result_rows)

    @property
    def mode(self) -> str:
        if self.has_registration and self.has_result:
            return "complete"
        if self.has_registration:
            return "registration"
        return "result"

    @property
    def all_rows(self) -> list[dict]:
        return self.registered_rows + self.result_rows

    @property
    def zero_is_absent(self) -> bool:
        """0-point result = absent (Foundry/Canyon); not for power/simple events."""
        return not self.simple and not getattr(self.session, "power_only_snapshot", False)

    def _global_to_local(self, global_idx: int) -> tuple[list[dict], int]:
        if global_idx < len(self.registered_rows):
            return self.registered_rows, global_idx
        return self.result_rows, global_idx - len(self.registered_rows)

    def _build_merged_view(self) -> list[dict]:
        """Per-player rows for complete/enriching mode. Each player appears
        once with registered + result values side-by-side, sorted with the
        attendees on top and Absent at the bottom. Cached per render."""
        if self._merged_cache is not None:
            return self._merged_cache
        by_fid: dict[int, dict] = {}
        nameless: list[dict] = []

        def _empty(template: dict, source: str, idx: int) -> dict:
            return {
                "fid": template["fid"],
                "nickname": template["nickname"],
                "name": template["name"],
                "match_status": template["status"],
                "registered_value": None,
                "result_value": None,
                "_reg_idx": idx if source == "reg" else None,
                "_res_idx": idx if source == "res" else None,
            }

        for i, r in enumerate(self.registered_rows):
            entry = _empty(r, "reg", i)
            entry["registered_value"] = r["value"]
            if r["fid"]:
                by_fid[r["fid"]] = entry
            else:
                nameless.append(entry)

        for i, r in enumerate(self.result_rows):
            if r["fid"] and r["fid"] in by_fid:
                existing = by_fid[r["fid"]]
                existing["result_value"] = r["value"]
                existing["_res_idx"] = i
                if (_MATCH_PRIORITY.get(r["status"], 0)
                        > _MATCH_PRIORITY.get(existing["match_status"], 0)):
                    existing["match_status"] = r["status"]
                    existing["nickname"] = r["nickname"] or existing["nickname"]
            elif r["fid"]:
                entry = _empty(r, "res", i)
                entry["result_value"] = r["value"]
                by_fid[r["fid"]] = entry
            else:
                # Try to fold into an existing reg-side nameless row whose
                # OCR'd name is the same.
                norm = _normalize_for_match(r["name"])
                target = None
                for n in nameless:
                    if (n["result_value"] is None
                            and _normalize_for_match(n["name"]) == norm):
                        target = n
                        break
                if target is not None:
                    target["result_value"] = r["value"]
                    target["_res_idx"] = i
                else:
                    entry = _empty(r, "res", i)
                    entry["result_value"] = r["value"]
                    nameless.append(entry)

        rows = list(by_fid.values()) + nameless
        zero_absent = self.zero_is_absent
        for row in rows:
            rv = row["result_value"]
            if zero_absent and rv == 0:
                # Joined but scored nothing — counts as absent.
                row["attendance"] = "absent"
            elif rv is not None and row["registered_value"] is not None:
                row["attendance"] = "present"
            elif rv is not None:
                # Game rule: a FID can only join one Foundry/Canyon per cycle,
                # so a result row with no registration match is by definition
                # an anomaly — missed Substitute, duplicate name, OCR mismatch,
                # or no registration uploaded.
                row["attendance"] = "needs_review"
            else:
                row["attendance"] = "absent"

        att_order = {"present": 0, "needs_review": 1, "absent": 2}
        rows.sort(key=lambda r: (
            att_order.get(r["attendance"], 3),
            -(r["result_value"] or r["registered_value"] or 0),
        ))
        self._merged_cache = rows
        return rows

    def _status_banner(self) -> str:
        """What Submit will do. In edit mode there is no Submit."""
        if self.edit_mode:
            return f"{theme.infoIcon} Changes are saved as you make them."
        if getattr(self.session, "power_only_snapshot", False):
            text = f"{theme.infoIcon} Submit updates the Power of every matched player."
        elif self.simple:
            text = f"{theme.infoIcon} Everyone who scored. Submit saves the event."
        elif self.enriching_open_session_id:
            text = (f"{theme.verifiedIcon} This event's registration was found. "
                    "Submit closes the event and marks no-shows absent.")
        elif self.mode == "complete":
            text = f"{theme.verifiedIcon} Registration and result are both here. Submit closes the event."
        elif self.mode == "registration":
            text = f"{theme.warnIcon} Registration only. Upload the result mail later to close the event."
        else:
            text = f"{theme.warnIcon} Result only, without a registration."
            if self.zero_is_absent:
                text += " Players with 0 points are marked absent."
        if self.existing_session_id is not None:
            text += f"\n{theme.refreshIcon} This event was saved before. Submit updates it."
        return text

    def _title(self) -> str:
        session = self.session
        cfg = EVENT_TYPES.get(session.event_type)
        bits = [cfg.label if cfg else session.event_type]
        if session.detected_legion:
            bits.append(session.detected_legion)
        if session.detected_date:
            bits.append(session.detected_date.isoformat()
                        + (f" {session.detected_time} UTC" if session.detected_time else ""))
        return " · ".join(bits)

    def _facts(self, mark_own: bool = False) -> list[str]:
        """The alliance's rank, the scoreboard, battle stats and MVPs, one text each."""
        session, facts = self.session, []
        if session.alliance_rank is not None:
            facts.append(f"{theme.crownIcon} **Alliance rank:** No. {session.alliance_rank}")
        if session.alliance_scores:
            lines = [f"{theme.shieldIcon} **Scoreboard**"]
            for i, card in enumerate(session.alliance_scores):
                number = (f"#{card['rank']}" if card.get("rank") is not None
                          else f"{theme.warnIcon} {CARD_NUMBER_WORD.lower()} number missing")
                own = " **(you)**" if mark_own and self._is_own_scoreboard_entry(card) else ""
                legion = f" · {card['legion']}" if card.get("legion") else ""
                lines.append(f"{'🥇🥈🥉'[i] if i < 3 else '•'} {number} {_card_name(card)}{own} · "
                             f"`{_format_int(card.get('score'))}`{legion}")
            facts.append("\n".join(lines))
        if session.stats:
            pairs = [f"{_STAT_LABELS.get(k, k)}: `{_format_compact(v)}`" for k, v in session.stats.items()]
            facts.append("\n".join([f"{theme.chartIcon} **Battle Stats**",
                                    *(" · ".join(pairs[i:i + 4]) for i in range(0, len(pairs), 4))]))
        if session.mvps:
            by_name: dict[str, list[str]] = {}
            for mvp in session.mvps:
                by_name.setdefault(mvp["name"], []).append(
                    f"{_STAT_LABELS.get(mvp['stat_key'], mvp['stat_key'])} `{_format_compact(mvp['value'])}`")
            facts.append("\n".join([f"{theme.crownIcon} **MVPs**",
                                    *(f"**{name}** · {', '.join(stats)}" for name, stats in by_name.items())]))
        return facts

    def _list_title(self) -> str:
        if self.show_unmatched_only:
            return f"{theme.deniedIcon} **Unmatched · {self._unmatched_total()}**"
        if self.mode == "complete":
            merged = self._build_merged_view()
            counts = {state: sum(1 for r in merged if r["attendance"] == state)
                      for state in ("present", "absent", "needs_review")}
            bits = [f"{theme.verifiedIcon} {counts['present']} present"]
            if counts["absent"]:
                bits.append(f"{theme.deniedIcon} {counts['absent']} absent")
            if counts["needs_review"]:
                bits.append(f"{theme.warnIcon} {counts['needs_review']} to check")
            return f"{theme.membersIcon} **Players · {len(merged)}** ({' · '.join(bits)})"
        if self.has_registration:
            return f"{theme.userIcon} **Registered · {len(self.registered_rows)}** ({self.registration_value_label})"
        return f"{theme.chartIcon} **Results · {len(self.result_rows)}** ({self.result_value_label})"

    def _entry_line(self, kind: str, key: int, row: dict, unmatched: bool) -> str:
        """One player in the visible list."""
        name = _isolate_rtl(row.get("nickname") or row.get("name") or "?")  # never empty: empty backticks break the line
        if kind == "merged":
            number, icon = key + 1, _ATTENDANCE_ICON.get(row["attendance"], "")
            unsure = row["match_status"] in ("likely", "review")
            values = []
            if row["registered_value"] is not None:
                values.append(f"{self._fmt_reg(row['registered_value'])} {self._reg_tag()}")
            if row["attendance"] == "absent":
                values.append("Absent")
            elif row["result_value"] is not None:
                values.append(f"{_format_compact(row['result_value'])} Pts")
        else:
            number = self._global_to_local(key)[1] + 1
            absent = row["_kind"] == "result" and self.zero_is_absent and not row["value"]
            icon = theme.deniedIcon if absent else _STATUS_ICON.get(row["status"], "")
            unsure = row["status"] in ("likely", "review")
            values = ["Absent" if absent else _format_int(row["value"])]
        about = " *(unmatched)*" if unmatched else f" `{row['fid']}`" + (" *(unsure)*" if unsure else "")
        return _ltr_line(f"**#{number}** {icon} `{name}`{about} · {' · '.join(f'`{v}`' for v in values)}")

    def _entry_option(self, kind: str, key: int, row: dict, unmatched: bool) -> discord.SelectOption:
        number = key + 1 if kind == "merged" else self._global_to_local(key)[1] + 1
        status = row["match_status"] if kind == "merged" else row["status"]
        tag = " (unmatched)" if unmatched else " (unsure)" if status in ("likely", "review") else ""
        if kind == "merged":
            values = []
            if row["registered_value"] is not None:
                values.append(f"{self._fmt_reg(row['registered_value'])} {self._reg_tag()}")
            if row["result_value"] is not None:
                values.append(f"{_format_compact(row['result_value'])} Pts")
            elif row["attendance"] == "absent":
                values.append("Absent")
        else:
            values = [_format_int(row["value"])] + ([] if unmatched else [f"ID {row['fid']}"])
        return discord.SelectOption(
            label=_ltr_line(f"#{number} {row['nickname'] or row['name'] or '(unreadable)'}{tag}")[:100],
            value=f"{kind}:{key}", description=" · ".join(values)[:100])

    def _reg_tag(self) -> str:
        return "CP" if self.registration_value_label == "Combat Power" else "Pwr"

    def _fmt_reg(self, value) -> str:
        # Combat Power is precise and small; don't abbreviate it.
        if self.registration_value_label == "Combat Power":
            return _format_int(value)
        return _format_compact(value)

    def _attention(self) -> list[str]:
        """What the admin should look at before submitting."""
        if self.mode == "complete":
            merged = self._build_merged_view()
            to_check = sum(1 for r in merged if r["attendance"] == "needs_review")
            absent = sum(1 for r in merged if r["attendance"] == "absent")
            unsure = sum(1 for r in merged if not self._fid_unmatched(r["fid"])
                         and r["match_status"] in ("likely", "review"))
        else:
            to_check = 0
            absent = self._would_be_absent_count()
            unsure = sum(1 for r in self.all_rows if r["status"] in ("likely", "review"))
        unmatched = self._unmatched_total()
        bits = []
        if to_check:
            bits.append(f"{to_check} played without a registration")
        if unmatched:
            bits.append(f"{unmatched} unmatched, pick a player for {'it' if unmatched == 1 else 'them'}")
        if unsure:
            bits.append(f"{unsure} unsure {'match' if unsure == 1 else 'matches'}")
        if absent:
            bits.append(f"{absent} will be marked absent")
        if self.session.detected_time is None and _allowed_time_slots(self.session.db_event_type):
            bits.append("The event time isn't set")
        return bits

    def _would_be_absent_count(self) -> int:
        """Count registered rows that will flip to Absent on submit (0 in registration-only mode)."""
        if not self.has_result:
            return 0
        if self.mode == "complete":
            present_fids = {r["fid"] for r in self.result_rows if r["fid"]}
            return sum(1 for r in self.registered_rows
                       if r["fid"] and r["fid"] not in present_fids)
        if not self.session.detected_date:
            return 0
        present_fids = {r["fid"] for r in self.result_rows if r["fid"]}
        with sqlite3.connect("db/attendance.sqlite", timeout=30.0) as conn:
            rows = conn.execute(
                "SELECT DISTINCT player_id FROM attendance_records ar "
                "JOIN attendance_sessions s ON ar.session_id = s.session_id "
                "WHERE s.event_type = ? AND s.alliance_id = ? AND s.awaiting_result = 1 "
                "AND COALESCE(s.event_subtype, '') = COALESCE(?, '') "
                "AND ABS(julianday(s.event_date) - julianday(?)) <= 2 "
                "AND ar.status = 'registered'",
                (self.session.db_event_type, self.session.alliance_id,
                 self.session.detected_legion,
                 self.session.detected_date.isoformat()),
            ).fetchall()
        registered_fids = {int(r[0]) for r in rows if r[0] and r[0].isdigit()}
        return len(registered_fids - present_fids)

    # ── components ────────────────────────────────────────────────────────

    @staticmethod
    def _fid_unmatched(fid) -> bool:
        return not fid or fid < 0

    def _unmatched_total(self) -> int:
        """How many rows still need a player assigned (across the whole list)."""
        if self.mode == "complete":
            return sum(1 for mr in self._build_merged_view()
                       if self._fid_unmatched(mr["fid"]))
        return sum(1 for r in self.all_rows if self._fid_unmatched(r.get("fid")))

    def _edit_entries(self) -> list[tuple]:
        """Editable rows in display order (honoring the Unmatched-only filter)
        as (kind, key, row, unmatched); 'kind:key' is the dropdown value mapping
        back to the underlying row."""
        out = []
        if self.mode == "complete":
            for idx, mr in enumerate(self._build_merged_view()):
                um = self._fid_unmatched(mr["fid"])
                if self.show_unmatched_only and not um:
                    continue
                out.append(("merged", idx, mr, um))
        else:
            for gi in range(len(self.all_rows)):
                bucket, li = self._global_to_local(gi)
                r = bucket[li]
                um = self._fid_unmatched(r.get("fid"))
                if self.show_unmatched_only and not um:
                    continue
                out.append(("raw", gi, r, um))
        return out

    def _dropdown_count(self) -> int:
        """Count behind pagination — the filtered visible entries."""
        return len(self._edit_entries())

    def _total_pages(self) -> int:
        return max(1, (self._dropdown_count() + self.ROWS_PER_PAGE - 1) // self.ROWS_PER_PAGE)

    def _build(self):
        pages = self._total_pages()
        # The filtered list can shrink below the open page, e.g. after its last unmatched row was assigned.
        self.page = max(0, min(self.page, pages - 1))
        entries = self._edit_entries()
        first = self.page * self.ROWS_PER_PAGE
        shown = entries[first:first + self.ROWS_PER_PAGE]
        attention = self._attention()

        blocks = [ui_v2.header(theme.documentIcon, self._title()), ui_v2.text(self._status_banner())]
        if attention:
            blocks.append(ui_v2.text("\n".join([f"{theme.warnIcon} **To check**", *(f"• {bit}" for bit in attention)])))
        blocks.append(ui_v2.separator())
        facts = self._facts()
        if facts:
            blocks += [ui_v2.text("\n\n".join(facts)), ui_v2.separator()]
        blocks.append(ui_v2.text(self._list_title()))
        tips = "Clear the name to delete a row."
        if self.zero_is_absent:
            tips += " 0 points means absent."
        if shown:
            used = sum(len(block.content) for block in blocks if isinstance(block, discord.ui.TextDisplay))
            blocks += [
                ui_v2.listing([self._entry_line(*entry) for entry in shown], "more in the dropdown",
                              3900 - used - len(tips)),
                ui_v2.select("Pick a row to edit", [self._entry_option(*entry) for entry in shown], self._on_edit_row),
                *ui_v2.pager(self.page, pages, self._on_prev, self._on_next),
                ui_v2.note(tips)]
        else:
            blocks.append(ui_v2.text(f"{theme.verifiedIcon} Every row has a player." if self.show_unmatched_only
                                     else "No players were read. **Add Row** adds one by hand."))
        self.show(*blocks, ui_v2.separator(), ui_v2.row(*self._edit_buttons()), ui_v2.row(*self._end_buttons()),
                  color=theme.emColor3)

    def _edit_buttons(self) -> list[discord.ui.Button]:
        session = self.session
        buttons = [ui_v2.button("Add Row", self._on_add_row, emoji=theme.addIcon),
                   # A power snapshot has no event fields but the date.
                   ui_v2.button("Set Date" if getattr(session, "power_only_snapshot", False) else "Edit Event Info",
                                self._on_edit_header, emoji=theme.editListIcon)]
        if _allowed_time_slots(session.db_event_type):
            buttons.append(ui_v2.button(f"Time: {session.detected_time or 'not set'}", self._on_set_time,
                                        emoji=theme.timeIcon))
        # Canyon result mails have a stats and MVP panel, so it can always be filled in there.
        if session.db_event_type in STATS_PANEL_EVENTS or session.stats or session.mvps:
            buttons.append(ui_v2.button("Stats & MVPs", self._on_edit_stats, emoji=theme.crownIcon))
        if session.alliance_scores:
            buttons.append(ui_v2.button("Edit Scoreboard", self._on_edit_scoreboard, emoji=theme.shieldIcon))
        return buttons

    def _end_buttons(self) -> list[discord.ui.Button]:
        if self.edit_mode:
            buttons = [ui_v2.button("Back", self._on_back_edit, emoji=theme.backIcon),
                       ui_v2.button("Delete Event", self._on_delete_event, emoji=theme.trashIcon,
                                    style=discord.ButtonStyle.danger)]
        else:
            buttons = [ui_v2.button("Submit", self._on_submit, emoji=theme.verifiedIcon,
                                    style=discord.ButtonStyle.success),
                       ui_v2.button("Cancel", self._on_cancel, emoji=theme.deniedIcon,
                                    style=discord.ButtonStyle.danger)]
        if self._unmatched_total() or self.show_unmatched_only:
            buttons.insert(1, ui_v2.button("Show All" if self.show_unmatched_only else "Only Unmatched",
                                           self._on_toggle_unmatched, emoji=theme.eyeIcon))
        return buttons

    # ── interaction guards ────────────────────────────────────────────────

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await can_edit_session(self.session, interaction)

    async def on_timeout(self):
        """Replaces a review nobody finished, so the channel doesn't keep a stale table."""
        # Skip if the review was already resolved (submitted/cancelled).
        if (self.session.channel.id, self.session.uploader_id) not in self.session.cog.active_sessions:
            return
        if self.session.progress_message:
            try:
                await ui_v2.change(self.session.progress_message, ui_v2.notice(
                    "Nobody finished this review, so nothing was saved. Upload the screenshots again to start over.",
                    title=f"{theme.hourglassIcon} Review Expired"))
            except (discord.NotFound, discord.HTTPException):
                pass
        self.session.cog.end_session(self.session.channel.id, self.session.uploader_id)

    # ── callbacks ─────────────────────────────────────────────────────────

    async def _on_edit_row(self, interaction: discord.Interaction):
        raw = interaction.data["values"][0]
        kind, _, idx_str = raw.partition(":")
        try:
            idx = int(idx_str)
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Bad row reference.", ephemeral=True,
            )
            return
        if kind == "merged":
            merged = self._build_merged_view()
            if idx >= len(merged):
                await interaction.response.send_message(
                    f"{theme.deniedIcon} That row no longer exists.", ephemeral=True,
                )
                return
            await interaction.response.send_modal(_EditMergedRowModal(self, merged[idx]))
        else:
            if idx >= len(self.all_rows):
                await interaction.response.send_message(
                    f"{theme.deniedIcon} That row no longer exists.", ephemeral=True,
                )
                return
            await interaction.response.send_modal(_EditRowModal(self, idx))

    async def _on_add_row(self, interaction: discord.Interaction):
        if self.mode == "complete":
            # Ask which bucket the row goes into.
            await _AddRowBucketView(self).display(interaction)
            return
        # Single-mode sessions: target the bucket that's populated.
        target = "registration" if self.mode == "registration" else "result"
        await interaction.response.send_modal(_AddRowModal(self, kind=target))

    async def _on_edit_header(self, interaction: discord.Interaction):
        await interaction.response.send_modal(_EditEventInfoModal(self))

    async def _on_edit_scoreboard(self, interaction: discord.Interaction):
        await interaction.response.send_modal(_EditScoreboardModal(self))

    async def _on_set_time(self, interaction: discord.Interaction):
        await _TimeSlotPickerView(self, _allowed_time_slots(self.session.db_event_type)).display(interaction)

    async def _on_prev(self, interaction: discord.Interaction):
        if self.page > 0:
            self.page -= 1
        await self.refresh(interaction)

    async def _on_next(self, interaction: discord.Interaction):
        if self.page < self._total_pages() - 1:
            self.page += 1
        await self.refresh(interaction)

    async def _on_toggle_unmatched(self, interaction: discord.Interaction):
        self.show_unmatched_only = not self.show_unmatched_only
        self.page = 0
        await self.refresh(interaction)

    async def _on_cancel(self, interaction: discord.Interaction):
        await ui_v2.notice("Nothing was saved.", title=f"{theme.deniedIcon} Upload Cancelled").display(interaction)
        self.session.cog.end_session(self.session.channel.id, self.session.uploader_id)
        self.stop()

    async def _on_back_edit(self, interaction: discord.Interaction):
        """Edit-mode exit — edits already autosaved, so just return to the list."""
        attendance_cog = self.session.cog.bot.get_cog("Attendance")
        if attendance_cog:
            await attendance_cog.show_session_selection_for_marking(
                interaction, self.session.alliance_id)

    async def _on_delete_event(self, interaction: discord.Interaction):
        await _ConfirmDeleteEventView(self).display(interaction)

    async def _do_delete_event(self, interaction: discord.Interaction):
        delete_session(self.existing_session_id)
        self.stop()
        attendance_cog = self.session.cog.bot.get_cog("Attendance")
        if attendance_cog:
            await attendance_cog.show_session_selection_for_marking(
                interaction, self.session.alliance_id)

    async def _save_edit(self, interaction: discord.Interaction):
        """Refresh the screen, then persist immediately when editing a saved
        session (so edits stick without a Submit step). Used by the row/header
        edit modals, not by pagination/toggle."""
        await self.refresh(interaction)
        if self.edit_mode:
            try:
                self._persist()
            except Exception as e:
                logger.exception("Attendance edit autosave failed")
                try:
                    await interaction.followup.send(
                        f"{theme.deniedIcon} Couldn't save the edit: {e}", ephemeral=True)
                except Exception:
                    pass

    def _scoreboard_problem(self) -> Optional[str]:
        """Why the scoreboard can't be saved yet: each card is stored under its own number."""
        cards = self.session.alliance_scores
        word = CARD_NUMBER_WORD.lower()
        missing = [_card_name(sc) for sc in cards if sc.get("rank") is None]
        if missing:
            return (f"{theme.warnIcon} The {word} number is missing for {', '.join(missing)}. "
                    f"Use **Edit Scoreboard** to fill it in, then Submit again.")
        repeated = _repeated_text([sc["rank"] for sc in cards])
        if repeated:
            return f"{theme.warnIcon} {repeated} Use **Edit Scoreboard** to correct it, then Submit again."
        return None

    async def _on_submit(self, interaction: discord.Interaction):
        problem = self._scoreboard_problem()
        if problem:
            await interaction.response.send_message(problem, ephemeral=True)
            return
        # Defer first: a power snapshot updates every member and can exceed the 3s window.
        if not interaction.response.is_done():
            await interaction.response.defer()
        try:
            session_id, _ = self._persist()
        except Exception as e:
            logger.exception("EventReview submit failed")
            await interaction.followup.send(
                f"{theme.deniedIcon} Submit failed: {e}", ephemeral=True,
            )
            return
        if getattr(self.session, "power_only_snapshot", False):
            post = self._power_snapshot_post()
        else:
            post = self._result_post(session_id)
        await post.display(interaction)
        self.session.cog.end_session(self.session.channel.id, self.session.uploader_id)
        self.stop()

    async def refresh(self, interaction: discord.Interaction):
        # A row-mutating edit happened before refresh — drop the cached merged
        # view so the rebuild below reflects the change.
        self._merged_cache = None
        self._build()
        await self.display(interaction)

    async def _on_edit_stats(self, interaction: discord.Interaction):
        await _StatsMvpEditView(self).display(interaction)

    # ── persistence ───────────────────────────────────────────────────────

    def _persist(self) -> tuple[str, list[dict]]:
        """Write session + scoreboard + stats + MVPs + players by mode, returning
        (session_id, absent_rows). Registration-only stays open; result-only and
        complete close after marking absentees."""
        update_fn = (
            update_users_combat_power
            if self.session.db_event_type == "foundry_battle"
            else update_users_power
        )
        ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self._last_ts = ts

        # Power Rankings is a power snapshot, not an event — write users.power for
        # matched rows and record no attendance.
        if getattr(self.session, "power_only_snapshot", False):
            return self._persist_power_snapshot(ts), []

        if self.mode == "registration":
            return self._persist_registration_only(update_fn, ts), []

        if self.existing_session_id is not None:
            session_id = self.existing_session_id
            with sqlite3.connect("db/attendance.sqlite", timeout=30.0) as conn:
                conn.execute(
                    "UPDATE attendance_sessions SET awaiting_result = 1 "
                    "WHERE session_id = ?", (session_id,))
                self._update_session_date_legion(conn, session_id)
                # Re-upload rebuilds the event; clear prior result rows so they
                # don't accumulate.
                conn.execute(
                    "DELETE FROM attendance_records WHERE session_id = ? "
                    "AND status IN ('present', 'absent')", (session_id,))
                conn.commit()
        else:
            session_id = _find_or_create_session(
                event_type=self.session.db_event_type,
                event_date=self.session.detected_date,
                event_subtype=self.session.detected_legion,
                alliance_id=self.session.alliance_id,
                date_confidence=self.session.date_confidence,
            )

        with sqlite3.connect("db/attendance.sqlite", timeout=30.0) as conn:
            conn.execute(
                "UPDATE attendance_sessions "
                "SET alliance_rank = ?, event_time = ? WHERE session_id = ?",
                (self.session.alliance_rank, self.session.detected_time, session_id),
            )
            self._write_scoreboard(conn, session_id)
            self._write_stats(conn, session_id)
            self._write_mvps(conn, session_id)
            conn.commit()

        # Write registered rows first so 'present' upserts can flip them.
        # The name→neg-fid map lets unmatched result rows fold onto the
        # matching unmatched reg row (same as the merged-view does visually),
        # so the registered row updates to 'present' instead of being flipped
        # to 'absent' AND a duplicate 'needs review' row being created.
        unmatched_reg_by_name: dict[str, list[int]] = {}
        if self.has_registration:
            unmatched_reg_by_name = self._write_registered_rows(session_id, update_fn, ts)

        next_unmatched = _unmatched_id_floor(session_id) - 1
        present_fids = set()
        zero_absent = self.zero_is_absent
        for r in self.result_rows:
            # Honor a reopened row's saved present/absent so an untouched Submit
            # round-trips unchanged; edits clear it and fall back to the rule
            # (0 points = joined-but-did-nothing = absent for Foundry/Canyon).
            row_status = r.get("saved_status") or (
                "absent" if (zero_absent and not r["value"]) else "present")
            if r["fid"]:
                if row_status == "present":
                    present_fids.add(r["fid"])
                learn_name_alias(self.session.alliance_id, r["name"], r["fid"])
                row_fid: int = r["fid"]
            else:
                norm = _normalize_for_match(r["name"])
                matched_neg = None
                if norm and unmatched_reg_by_name.get(norm):
                    matched_neg = unmatched_reg_by_name[norm].pop(0)
                if matched_neg is not None:
                    row_fid = matched_neg
                    if row_status == "present":
                        present_fids.add(row_fid)
                else:
                    row_fid = next_unmatched
                    next_unmatched -= 1
            _upsert_attendance_row(
                session_id=session_id,
                event_type=self.session.db_event_type,
                event_date=self.session.detected_date,
                event_subtype=self.session.detected_legion,
                alliance_id=self.session.alliance_id,
                fid=row_fid,
                name=r["nickname"] or r["name"],
                status=row_status,
                points=r["value"],
            )
        absent_rows = _mark_registered_as_absent(session_id, except_fids=present_fids)
        _close_session(session_id)
        return session_id, absent_rows

    def _persist_power_snapshot(self, ts: str) -> Optional[str]:
        """Power Rankings: update users.power for each matched row, learn the
        alias, and record NO attendance. Returns None (there is no session)."""
        count = 0
        for r in self.result_rows:
            if r["fid"]:
                update_users_power(r["fid"], r["value"], ts)
                learn_name_alias(self.session.alliance_id, r["name"], r["fid"])
                count += 1
        self._power_updated_count = count
        return None

    def _update_session_date_legion(self, conn, session_id: str) -> None:
        event_date = self.session.detected_date
        conn.execute(
            "UPDATE attendance_sessions "
            "SET event_date = COALESCE(?, event_date), event_subtype = ? WHERE session_id = ?",
            (event_date.isoformat() if event_date else None,
             self.session.detected_legion, session_id),
        )

    def _persist_registration_only(self, update_fn, ts: str) -> str:
        if self.existing_session_id is not None:
            session_id = self.existing_session_id
        else:
            session_id = _find_or_create_session(
                event_type=self.session.db_event_type,
                event_date=self.session.detected_date,
                event_subtype=self.session.detected_legion,
                alliance_id=self.session.alliance_id,
                date_confidence=self.session.date_confidence,
            )
        self._write_registered_rows(session_id, update_fn, ts)
        with sqlite3.connect("db/attendance.sqlite", timeout=30.0) as conn:
            conn.execute(
                "UPDATE attendance_sessions "
                "SET alliance_rank = ?, event_time = ? WHERE session_id = ?",
                (self.session.alliance_rank, self.session.detected_time, session_id),
            )
            if self.existing_session_id is not None:
                self._update_session_date_legion(conn, session_id)
            conn.commit()
        return session_id

    def _write_registered_rows(self, session_id: str, update_fn, ts: str
                                ) -> dict[str, list[int]]:
        """Wipe + reinsert registered rows; return normalized-name → placeholder
        negative-fids for unmatched reg rows, so the result pass can fold
        unmatched results onto the same row by name."""
        with sqlite3.connect("db/attendance.sqlite", timeout=30.0) as conn:
            conn.execute(
                "DELETE FROM attendance_records WHERE session_id = ? AND status = 'registered'",
                (session_id,),
            )
            conn.commit()
        name_to_neg: dict[str, list[int]] = {}
        next_unmatched = -1
        for r in self.registered_rows:
            if r["fid"]:
                update_fn(r["fid"], r["value"], ts)
                learn_name_alias(self.session.alliance_id, r["name"], r["fid"])
                row_fid: int = r["fid"]
            else:
                row_fid = next_unmatched
                next_unmatched -= 1
                norm = _normalize_for_match(r["name"])
                if norm:
                    name_to_neg.setdefault(norm, []).append(row_fid)
            _record_attendance_row(
                session_id=session_id,
                event_type=self.session.db_event_type,
                event_date=self.session.detected_date,
                event_subtype=self.session.detected_legion,
                alliance_id=self.session.alliance_id,
                fid=row_fid,
                name=r["nickname"] or r["name"],
                status="registered",
                points=r["value"],
            )
        return name_to_neg

    def _own_alliance_name(self) -> Optional[str]:
        with sqlite3.connect("db/alliance.sqlite", timeout=30.0) as conn:
            row = conn.execute(
                "SELECT name FROM alliance_list WHERE alliance_id = ?",
                (self.session.alliance_id,),
            ).fetchone()
        return row[0] if row else None

    def _is_own_scoreboard_entry(self, sc: dict) -> bool:
        own = self._own_alliance_name() or ""
        if not own:
            return False
        own_clean = re.sub(r"[\[\]]", "", own).casefold()
        tag = (sc.get("tag") or "").casefold()
        name = (sc.get("name") or "").casefold()
        if tag and tag in own_clean:
            return True
        if name and (name == own_clean or name in own_clean or own_clean in name):
            return True
        return False

    def _write_scoreboard(self, conn, session_id: str):
        conn.execute(
            "DELETE FROM attendance_session_scoreboard WHERE session_id = ?",
            (session_id,),
        )
        for sc in self.session.alliance_scores:
            is_own = self._is_own_scoreboard_entry(sc)
            conn.execute(
                "INSERT OR REPLACE INTO attendance_session_scoreboard "
                "(session_id, rank, legion, tag, name, score, is_own_alliance) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (session_id, sc["rank"], sc.get("legion"), sc.get("tag"),
                 sc.get("name"), sc.get("score"), int(is_own)),
            )

    def _write_stats(self, conn, session_id: str):
        conn.execute(
            "DELETE FROM attendance_session_stats WHERE session_id = ?",
            (session_id,),
        )
        for stat_key, value in self.session.stats.items():
            conn.execute(
                "INSERT OR REPLACE INTO attendance_session_stats "
                "(session_id, stat_key, stat_value) VALUES (?, ?, ?)",
                (session_id, stat_key, value),
            )

    def _write_mvps(self, conn, session_id: str):
        conn.execute(
            "DELETE FROM attendance_session_mvps WHERE session_id = ?",
            (session_id,),
        )
        for mvp in self.session.mvps:
            fid, _status = fuzzy_match_name(mvp["name"], self.roster, alliance_id=self.session.alliance_id)
            conn.execute(
                "INSERT OR REPLACE INTO attendance_session_mvps "
                "(session_id, stat_key, mvp_name, mvp_value, mvp_fid) "
                "VALUES (?, ?, ?, ?, ?)",
                (session_id, mvp["stat_key"], mvp["name"], mvp["value"],
                 str(fid) if fid else None),
            )

    # ── what stays after Submit ───────────────────────────────────────────

    def _previous_event_total(self, session_id: str) -> Optional[int]:
        with sqlite3.connect("db/attendance.sqlite", timeout=30.0) as conn:
            prior = conn.execute(
                "SELECT session_id FROM attendance_sessions "
                "WHERE event_type = ? AND alliance_id = ? "
                "AND COALESCE(event_subtype, '') = COALESCE(?, '') "
                "AND session_id != ? "
                "AND event_date < COALESCE(?, '9999-12-31') "
                "ORDER BY event_date DESC LIMIT 1",
                (self.session.db_event_type, self.session.alliance_id,
                 self.session.detected_legion, session_id,
                 self.session.detected_date.isoformat() if self.session.detected_date else None),
            ).fetchone()
            if not prior:
                return None
            row = conn.execute(
                "SELECT SUM(points) FROM attendance_records "
                "WHERE session_id = ? AND status = 'present'",
                (prior[0],),
            ).fetchone()
            return int(row[0]) if row and row[0] is not None else None

    def _power_snapshot_post(self) -> ui_v2.MenuLayout:
        cfg = EVENT_TYPES.get(self.session.event_type)
        matched = sorted((r for r in self.result_rows if r["fid"]), key=lambda r: -(r["value"] or 0))
        unmatched = len(self.result_rows) - len(matched)
        lead = f"{theme.chartIcon} Power updated for {count_text(self._power_updated_count, 'player')}."
        if unmatched:
            lead += (f"\n{theme.warnIcon} {count_text(unmatched, 'unmatched row')} skipped. "
                     "Upload again to assign them.")
        deltas = alliance_power_changes.deltas_at([r["fid"] for r in matched], "power", self._last_ts)
        lines = []
        for r in matched:
            line = f"**{_isolate_rtl(r.get('nickname') or r['name'])}** · `{_format_compact(r['value'])}`"
            if r["fid"] in deltas:
                line += f" {alliance_power_changes.format_delta(deltas[r['fid']]['pct'])}"
            lines.append(_ltr_line(line))
        return ui_v2.post(f"{theme.verifiedIcon} {cfg.label if cfg else self.session.event_type} · Power Saved",
                          lead, *([ui_v2.listing(lines, "more players")] if lines else []), color=theme.emColor3)

    def _result_post(self, session_id: str) -> ui_v2.MenuLayout:
        """The summary that stays in the channel after Submit."""
        blocks = []
        if self.mode == "registration":
            blocks.append(f"{theme.warnIcon} Registration saved. Upload the result mail to close the event.")
        facts = self._facts(mark_own=True)
        if facts:
            blocks.append("\n\n".join(facts))
        blocks.append("\n".join(self._result_summary(session_id)))

        rows = self.result_rows if self.has_result else self.registered_rows
        if rows:
            name = (f"Top Scorers ({self.result_value_label})" if self.has_result
                    else f"Registered by {self.registration_value_label}")
            top = sorted(rows, key=lambda r: -r["value"])[:10]
            lines = [_ltr_line(f"`#{i:>2}` **{_isolate_rtl(r['nickname'] or r['name'])}** · `{_format_int(r['value'])}`")
                     for i, r in enumerate(top, start=1)]
            if len(rows) > 10:
                lines.append(f"-# …and {len(rows) - 10} more")
            blocks.append("\n".join([f"{theme.listIcon} **{name}**", *lines]))
        spaced = [part for block in blocks for part in (ui_v2.separator(), block)][1:]
        return ui_v2.post(f"{theme.verifiedIcon} {self._title()}", *spaced, color=theme.emColor3)

    def _result_summary(self, session_id: str) -> list[str]:
        # Counts come from the merged view, so they match what the review showed at Submit.
        lines = [f"{theme.membersIcon} **Participation**"]
        if self.mode == "registration":
            unmatched = sum(1 for r in self.registered_rows if not r["fid"])
            lines.append(f"{count_text(len(self.registered_rows), 'player')} registered"
                         + (f", {unmatched} unmatched" if unmatched else ""))
        else:
            merged = self._build_merged_view()
            present = sum(1 for r in merged if r["attendance"] == "present")
            absent = sum(1 for r in merged if r["attendance"] == "absent")
            to_check = sum(1 for r in merged if r["attendance"] == "needs_review")
            lines.append(f"{present} of {present + absent} registered players scored, {absent} marked absent" if absent
                         else f"{count_text(present, 'player')} scored")
            if to_check:
                lines.append(f"{theme.warnIcon} {to_check} played without a registration")

        rows, label = ((self.result_rows, self.result_value_label) if self.has_result
                       else (self.registered_rows, self.registration_value_label))
        total = sum(r["value"] for r in rows)
        if total:
            top = max(rows, key=lambda r: r["value"])
            lines.append(f"**Total:** `{_format_compact(total)}` {label} · "
                         f"**Average:** `{_format_compact(total // len(rows))}`")
            lines.append(f"**Highest:** {_isolate_rtl(top['nickname'] or top['name'])} · `{_format_int(top['value'])}`")
            previous = self._previous_event_total(session_id) if self.has_result else None
            if previous:
                change = (total - previous) / previous * 100
                lines.append(f"{'📈' if change >= 0 else '📉'} `{change:+.1f}%` against the previous event "
                             f"(`{_format_compact(previous)}`)")
        return lines


class _SubScreen(ui_v2.MenuLayout):
    """A screen that takes the review's place until Back. Whoever may edit the review may use it."""

    def __init__(self, parent: "EventReviewView", *, timeout):
        super().__init__(timeout=timeout)
        self.parent = parent

    def back_button(self) -> discord.ui.Button:
        return ui_v2.button("Back", self._on_back, emoji=theme.backIcon)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await self.parent.interaction_check(interaction)

    async def _on_back(self, interaction: discord.Interaction):
        await self.parent.refresh(interaction)


class _ConfirmDeleteEventView(_SubScreen):
    def __init__(self, parent: "EventReviewView"):
        super().__init__(parent, timeout=confirm_timeout())
        self.show(
            ui_v2.header(theme.warnIcon, "Delete Event"),
            ui_v2.text(f"**{parent._title()}** and its attendance will be deleted for good. "
                       "Player Power stays as it is."),
            ui_v2.separator(),
            ui_v2.row(self.back_button(), ui_v2.button("Delete", self._confirm, emoji=theme.trashIcon,
                                                       style=discord.ButtonStyle.danger)),
            color=theme.emColor2)

    async def _confirm(self, interaction: discord.Interaction):
        await self.parent._do_delete_event(interaction)


class _StatsMvpEditView(_SubScreen):
    """A result mail's Battle Stats and MVPs, one stat at a time."""

    def __init__(self, parent: "EventReviewView"):
        super().__init__(parent, timeout=menu_timeout())
        self._build()

    def _stat_keys(self) -> list[str]:
        """Stats to offer, in canonical order: the full panel for a panel event
        (so a missed panel can be filled from scratch), plus any already parsed."""
        order = list(_STAT_LABELS)
        keys = set(self.parent.session.stats) | {m["stat_key"] for m in self.parent.session.mvps}
        if self.parent.session.db_event_type in STATS_PANEL_EVENTS:
            keys |= set(order)
        return sorted(keys, key=lambda k: order.index(k) if k in order else len(order))

    def _mvp_for(self, stat_key: str) -> Optional[dict]:
        return next((m for m in self.parent.session.mvps
                     if m["stat_key"] == stat_key), None)

    def _build(self):
        lines, options = [], []
        for key in self._stat_keys():
            label, total, mvp = _STAT_LABELS.get(key, key), self.parent.session.stats.get(key), self._mvp_for(key)
            about = f"{mvp['name']} (`{_format_compact(mvp['value'])}`)" if mvp else "none"
            lines.append(f"**{label}:** `{_format_compact(total)}` · MVP {about}")
            options.append(discord.SelectOption(label=label[:100], value=key))
        self.show(
            ui_v2.header(theme.crownIcon, "Stats & MVPs"),
            ui_v2.separator(),
            ui_v2.listing(lines) if lines else ui_v2.text("No stats yet."),
            ui_v2.select("Pick a stat to change", options, self._on_pick),
            ui_v2.separator(),
            ui_v2.row(self.back_button()))

    async def _on_pick(self, interaction: discord.Interaction):
        await interaction.response.send_modal(_StatEditModal(self, interaction.data["values"][0]))

    async def rerender(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)


# ── modals ────────────────────────────────────────────────────────────────

async def _resolve_player_field(interaction: discord.Interaction,
                                view: "EventReviewView", text: str, new_name=None):
    """Resolve an ID or name to (fid, nickname, status, note); an unknown ID is added under `new_name`."""
    text = (text or "").strip()
    if text.isdigit():
        fid = int(text)
        nick = view._lookup_nickname(fid)
        if nick:
            return fid, nick, "manual", f"{theme.verifiedIcon} Matched ID `{fid}` to **{_isolate_rtl(nick)}**."
        if not interaction.response.is_done():
            await interaction.response.defer()
        added, nick, note = await _add_unknown_fid(interaction, view, fid, new_name=new_name)
        if added:
            view.roster = load_alliance_roster(view.session.alliance_id)
            return fid, nick, "manual", note
        return fid, None, "no_match", note
    if text:
        f, st = fuzzy_match_name(text, view.roster, alliance_id=view.session.alliance_id)
        if f is not None:
            nick = view._lookup_nickname(f)
            return f, nick, st, f"{theme.verifiedIcon} Matched to **{_isolate_rtl(nick or text)}**."
        return None, None, "no_match", (
            f"{theme.warnIcon} No player matched `{text}`. Left unmatched.")
    return None, None, "no_match", None


async def _add_unknown_fid(interaction, view, fid, new_name=None):
    """Add a state-checked unknown fid under `new_name` -> (added, nickname, note); never moves other alliances' players."""
    alliance_id = view.session.alliance_id
    with sqlite3.connect("db/users.sqlite", timeout=30.0) as conn:
        row = conn.execute("SELECT alliance FROM users WHERE fid = ?", (fid,)).fetchone()
    if row is not None:
        if str(row[0]) == str(alliance_id):
            return False, None, f"{theme.warnIcon} ID `{fid}` is already in this alliance."
        return False, None, f"{theme.warnIcon} ID `{fid}` is in another alliance. Not moved."
    member = await look_up_new_member(interaction.client, fid, alliance_id, new_name)
    refusal = await unknown_fid_refusal(interaction.client, alliance_id, fid, member)
    if refusal:
        return False, None, refusal
    await asyncio.to_thread(_insert_member, fid, member, alliance_id)
    await store_new_member(member, fid)
    nick = member.nickname
    return True, nick, f"{theme.verifiedIcon} Added **{_isolate_rtl(nick)}** (ID `{fid}`) to the alliance and matched the row."


def _insert_member(fid, member, alliance_id):
    with closing(sqlite3.connect("db/users.sqlite", timeout=30.0)) as conn:
        conn.execute(
            "INSERT INTO users (fid, nickname, furnace_lv, kid, stove_lv_content, alliance) "
            "VALUES (?, ?, ?, ?, '', ?)",
            (fid, member.nickname, member.furnace_lv, str(member.kid), str(alliance_id)))
        conn.commit()


class _StatEditModal(discord.ui.Modal):
    """Edit one stat's aggregate total and its MVP (player + value) together.
    Blank the total to clear the stat; blank the MVP player to clear the MVP."""

    def __init__(self, sub_view: "_StatsMvpEditView", stat_key: str):
        super().__init__(title=f"Edit {_STAT_LABELS.get(stat_key, stat_key)}"[:45])
        self.sub_view = sub_view
        self.stat_key = stat_key
        session = sub_view.parent.session
        agg = session.stats.get(stat_key)
        mvp = sub_view._mvp_for(stat_key)
        self.total_input = discord.ui.TextInput(
            label="Total value (blank to clear)", required=False, max_length=20,
            default=(str(agg) if agg is not None else ""))
        self.mvp_player_input = discord.ui.TextInput(
            label="MVP player (ID or name; blank clears)", required=False, max_length=80,
            default=(mvp["name"] if mvp else ""))
        self.mvp_value_input = discord.ui.TextInput(
            label="MVP value", required=False, max_length=20,
            default=(str(mvp["value"]) if mvp else ""))
        for item in (self.total_input, self.mvp_player_input, self.mvp_value_input):
            self.add_item(item)

    async def on_submit(self, interaction: discord.Interaction):
        parent = self.sub_view.parent
        session = parent.session

        total_raw = self.total_input.value.strip()
        if total_raw:
            total = _parse_value_input(total_raw)
            if total is None:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Total must be a whole number.", ephemeral=True)
                return
            session.stats[self.stat_key] = total
        else:
            session.stats.pop(self.stat_key, None)

        # Rebuild this stat's MVP: blank player removes it, otherwise resolve the
        # player exactly like a row edit so an ID or name both work.
        note = None
        session.mvps = [m for m in session.mvps if m["stat_key"] != self.stat_key]
        player_text = self.mvp_player_input.value.strip()
        if player_text:
            mvp_value = _parse_value_input(self.mvp_value_input.value)
            if mvp_value is None:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} MVP value must be a whole number.", ephemeral=True)
                return
            fid, nickname, _status, note = await _resolve_player_field(
                interaction, parent, player_text)
            session.mvps.append({
                "stat_key": self.stat_key,
                "name": nickname or player_text,
                "value": mvp_value,
                "fid_str": str(fid) if fid else None,
            })

        # Autosave when editing a saved session (mirrors the row-edit path).
        if parent.edit_mode:
            try:
                parent._persist()
            except Exception as e:
                logger.exception("Attendance stat/MVP autosave failed")
                if interaction.response.is_done():
                    await interaction.followup.send(
                        f"{theme.deniedIcon} Couldn't save: {e}", ephemeral=True)
                else:
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} Couldn't save: {e}", ephemeral=True)
                return

        await self.sub_view.rerender(interaction)
        if note:
            await interaction.followup.send(note, ephemeral=True)


class _EditMergedRowModal(discord.ui.Modal):
    """Edit a player across both reg and result buckets at once. Used in
    complete mode so the dropdown can show one option per merged player.
    Empty name = delete both underlying rows.
    """

    def __init__(self, view: EventReviewView, merged_row: dict):
        display = merged_row.get("nickname") or merged_row.get("name") or "player"
        super().__init__(title=f"Edit {display}"[:45])
        self.view = view
        self.merged_row = merged_row
        self.reg_idx = merged_row.get("_reg_idx")
        self.res_idx = merged_row.get("_res_idx")
        self._orig_player = display

        self.player_input = discord.ui.TextInput(
            label="Player (ID or name — blank to delete)",
            default=display, required=False, max_length=80,
        )
        self.add_item(self.player_input)
        # Offer a field for every phase the event has, not just the buckets this
        # row already fills — so a missing Combat Power / result can be added here.
        if view.has_registration:
            self.reg_value_input: Optional[discord.ui.TextInput] = discord.ui.TextInput(
                label=f"Reg power ({view.registration_value_label})"[:45],
                default=str(merged_row.get("registered_value") or 0),
                required=False, max_length=15,
            )
            self.add_item(self.reg_value_input)
        else:
            self.reg_value_input = None
        if view.has_result:
            self.res_value_input: Optional[discord.ui.TextInput] = discord.ui.TextInput(
                label=f"Result pts ({view.result_value_label})"[:45],
                default=str(merged_row.get("result_value") or 0),
                required=False, max_length=15,
            )
            self.add_item(self.res_value_input)
        else:
            self.res_value_input = None
        self.name_input = new_member_name_input(merged_row.get("name"), merged_row.get("fid"))
        self.add_item(self.name_input)

    async def on_submit(self, interaction: discord.Interaction):
        if not self.player_input.value.strip():
            for bucket, idx in self._underlying_targets():
                if idx is not None and idx < len(bucket):
                    del bucket[idx]
            await self.view._save_edit(interaction)
            return

        fid, nickname, status, note = await _resolve_player_field(
            interaction, self.view, self.player_input.value, new_name=self.name_input.value)
        name = self.player_input.value.strip()
        displaced = []
        # Update the row in place (keeps its OCR name for the alias DB); if a
        # bucket has no row yet but a value was entered, create one.
        if self.reg_value_input is not None:
            reg_i = self._apply(self.view.registered_rows, self.reg_idx,
                                _parse_value_input(self.reg_value_input.value) or 0,
                                "registration", fid, nickname, status, name)
            if fid and reg_i is not None:
                displaced += self.view._apply_fid_collision(self.view.registered_rows, reg_i, fid)
        if self.res_value_input is not None:
            res_i = self._apply(self.view.result_rows, self.res_idx,
                                _parse_value_input(self.res_value_input.value) or 0,
                                "result", fid, nickname, status, name)
            if fid and res_i is not None:
                displaced += self.view._apply_fid_collision(self.view.result_rows, res_i, fid)
        await self.view._save_edit(interaction)
        messages = []
        if note and name != self._orig_player:
            messages.append(note)
        messages.extend(displaced)
        if messages:
            await interaction.followup.send("\n".join(messages), ephemeral=True)

    @staticmethod
    def _apply(bucket, idx, value, kind, fid, nickname, status, name) -> Optional[int]:
        if idx is not None and idx < len(bucket):
            bucket[idx].update(
                {"value": value, "fid": fid, "nickname": nickname, "status": status,
                 "saved_status": None})  # editing clears the stored present/absent
            return idx
        elif value:
            bucket.append({"name": nickname or name, "value": value, "fid": fid,
                           "nickname": nickname, "status": status, "_kind": kind})
            return len(bucket) - 1
        return None

    def _underlying_targets(self) -> list[tuple[list[dict], Optional[int]]]:
        return [
            (self.view.registered_rows, self.reg_idx),
            (self.view.result_rows, self.res_idx),
        ]


class _EditRowModal(discord.ui.Modal):
    """Edit one row's name/fid/value; empty name deletes."""

    def __init__(self, view: EventReviewView, global_idx: int):
        super().__init__(title=f"Edit Row #{global_idx + 1}"[:45])
        self.view = view
        self.global_idx = global_idx
        bucket, local_idx = view._global_to_local(global_idx)
        self.bucket = bucket
        self.local_idx = local_idx
        row = bucket[local_idx]
        value_label = (view.registration_value_label
                       if row["_kind"] == "registration"
                       else view.result_value_label)

        self._orig_player = row.get("nickname") or row.get("name") or ""
        self.player_input = discord.ui.TextInput(
            label="Player (ID or name — blank to delete)",
            default=self._orig_player,
            required=False, max_length=80,
        )
        self.value_input = discord.ui.TextInput(
            label=f"Value ({value_label})"[:45],
            default=str(row.get("value") or 0),
            required=True, max_length=15,
        )
        self.name_input = new_member_name_input(row.get("name"), row.get("fid"))
        self.add_item(self.player_input)
        self.add_item(self.value_input)
        self.add_item(self.name_input)

    async def on_submit(self, interaction: discord.Interaction):
        if not self.player_input.value.strip():
            if self.local_idx is not None and self.local_idx < len(self.bucket):
                del self.bucket[self.local_idx]
            await self.view._save_edit(interaction)
            return
        value = _parse_value_input(self.value_input.value)
        if value is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Value must be a whole number.", ephemeral=True,
            )
            return

        fid, nickname, status, note = await _resolve_player_field(
            interaction, self.view, self.player_input.value, new_name=self.name_input.value)
        displaced = []
        if self.local_idx is not None and self.local_idx < len(self.bucket):
            # Update in place so the original OCR name (alias key) and _kind survive.
            self.bucket[self.local_idx].update(
                {"value": value, "fid": fid, "nickname": nickname, "status": status,
                 "saved_status": None})  # editing clears the stored present/absent
            displaced = self.view._apply_fid_collision(self.bucket, self.local_idx, fid) if fid else []
        await self.view._save_edit(interaction)
        messages = []
        if note and self.player_input.value.strip() != self._orig_player:
            messages.append(note)
        messages.extend(displaced)
        if messages:
            await interaction.followup.send("\n".join(messages), ephemeral=True)


class _AddRowModal(discord.ui.Modal):
    """Add a manual row to one bucket."""

    def __init__(self, view: EventReviewView, *, kind: str):
        super().__init__(title=f"Add {kind.title()} Row"[:45])
        self.view = view
        self.kind = kind
        value_label = (view.registration_value_label
                       if kind == "registration"
                       else view.result_value_label)
        self.player_input = discord.ui.TextInput(
            label="Player (ID or name)",
            required=True, max_length=80,
        )
        self.value_input = discord.ui.TextInput(
            label=f"Value ({value_label})"[:45],
            required=True, max_length=15,
        )
        self.name_input = new_member_name_input()
        self.add_item(self.player_input)
        self.add_item(self.value_input)
        self.add_item(self.name_input)

    async def on_submit(self, interaction: discord.Interaction):
        player_text = self.player_input.value.strip()
        if not player_text:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Provide a player ID or name.", ephemeral=True,
            )
            return
        value = _parse_value_input(self.value_input.value)
        if value is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Value must be a whole number.", ephemeral=True,
            )
            return

        fid, nickname, status, note = await _resolve_player_field(
            interaction, self.view, player_text, new_name=self.name_input.value)
        new_row = {
            "name": nickname or player_text,
            "value": value,
            "fid": fid,
            "nickname": nickname,
            "status": status,
            "_kind": self.kind,
        }
        bucket = (self.view.registered_rows if self.kind == "registration"
                  else self.view.result_rows)
        bucket.append(new_row)
        displaced = self.view._apply_fid_collision(bucket, len(bucket) - 1, fid) if fid else []
        await self.view._save_edit(interaction)
        messages = []
        if note:
            messages.append(note)
        messages.extend(displaced)
        if messages:
            await interaction.followup.send("\n".join(messages), ephemeral=True)


class _AddRowBucketView(_SubScreen):
    """Shown when the event has both lists, to pick the one the new row goes in."""

    def __init__(self, parent: EventReviewView):
        super().__init__(parent, timeout=menu_timeout())
        self.show(
            ui_v2.header(theme.addIcon, "Add Row"),
            ui_v2.open_row(theme.userIcon, "Registered", "The player signed up", self._on_registered),
            ui_v2.open_row(theme.chartIcon, "Result", "The player scored", self._on_result),
            ui_v2.separator(),
            ui_v2.row(self.back_button()))

    async def _on_registered(self, interaction: discord.Interaction):
        await interaction.response.send_modal(_AddRowModal(self.parent, kind="registration"))

    async def _on_result(self, interaction: discord.Interaction):
        await interaction.response.send_modal(_AddRowModal(self.parent, kind="result"))


class _EditEventInfoModal(discord.ui.Modal):
    """Edit event-level fields: date (always), plus legion + alliance rank for
    events that have them. Simple events (e.g. Showdown) get a date-only form."""

    def __init__(self, view: EventReviewView):
        session = view.session
        power_only = getattr(session, "power_only_snapshot", False)
        super().__init__(title="Set Date" if power_only else "Edit Event Info")
        self.view = view
        self.date_input = discord.ui.TextInput(
            label="Snapshot date (YYYY-MM-DD)" if power_only else "Event date (YYYY-MM-DD)",
            default=session.detected_date.isoformat() if session.detected_date else "",
            required=False, max_length=10,
        )
        self.add_item(self.date_input)
        # Legion / alliance rank don't apply to simple events — date only.
        self.legion_input = None
        self.rank_input = None
        if not view.simple:
            self.legion_input = discord.ui.TextInput(
                label="Legion (1 or 2)",
                default=session.detected_legion.replace("Legion ", "") if session.detected_legion else "",
                required=False, max_length=2,
            )
            self.rank_input = discord.ui.TextInput(
                label="Alliance rank (No. ?)",
                default=str(session.alliance_rank) if session.alliance_rank is not None else "",
                required=False, max_length=3,
            )
            self.add_item(self.legion_input)
            self.add_item(self.rank_input)

    async def on_submit(self, interaction: discord.Interaction):
        session = self.view.session
        date_raw = self.date_input.value.strip()
        if date_raw:
            try:
                session.detected_date = datetime.fromisoformat(date_raw).date()
                session.date_confidence = "manual"
            except ValueError:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Date must be YYYY-MM-DD.", ephemeral=True,
                )
                return
        else:
            session.detected_date = None

        if self.legion_input is not None:
            legion_raw = self.legion_input.value.strip()
            if legion_raw in ("1", "2"):
                session.detected_legion = f"Legion {legion_raw}"
            elif not legion_raw:
                session.detected_legion = None

        if self.rank_input is not None:
            rank_raw = self.rank_input.value.strip()
            if rank_raw.isdigit():
                session.alliance_rank = int(rank_raw)
            elif not rank_raw:
                session.alliance_rank = None

        await self.view._save_edit(interaction)


class _EditScoreboardModal(discord.ui.Modal):
    """One field per scoreboard card, for a #number the screenshot reader missed or misread."""

    def __init__(self, view: EventReviewView):
        super().__init__(title="Edit Scoreboard")
        self.view = view
        self.fields = []
        for card in view.session.alliance_scores[:5]:
            field = discord.ui.TextInput(
                label=f"{CARD_NUMBER_WORD} number: {_card_name(card)}"[:45],
                default=str(card["rank"]) if card.get("rank") is not None else "",
                placeholder="e.g. 449", required=True, max_length=6,
            )
            self.add_item(field)
            self.fields.append((card, field))

    async def on_submit(self, interaction: discord.Interaction):
        raw = [field.value.strip() for _, field in self.fields]
        if not all(value.isdigit() and int(value) > 0 for value in raw):
            await interaction.response.send_message(
                f"{theme.deniedIcon} Each {CARD_NUMBER_WORD.lower()} number must be a whole number, "
                f"like 449.", ephemeral=True)
            return
        numbers = [int(value) for value in raw]
        repeated = _repeated_text(numbers)
        if repeated:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {repeated} Each card needs its own number.", ephemeral=True)
            return
        for (card, _), number in zip(self.fields, numbers):
            card["rank"] = number
        await self.view._save_edit(interaction)


class _TimeSlotPickerView(_SubScreen):
    def __init__(self, parent: EventReviewView, slots: tuple[str, ...]):
        super().__init__(parent, timeout=menu_timeout())
        current = parent.session.detected_time
        options = [discord.SelectOption(label=f"{slot} UTC", value=slot, default=slot == current) for slot in slots]
        options.append(discord.SelectOption(label="Not set", value="__clear__", default=current is None))
        self.show(
            ui_v2.header(theme.timeIcon, "Event Time"),
            ui_v2.select("Pick a time", options, self._on_time),
            ui_v2.separator(),
            ui_v2.row(self.back_button()))

    async def _on_time(self, interaction: discord.Interaction):
        value = interaction.data["values"][0]
        self.parent.session.detected_time = None if value == "__clear__" else value
        await self.parent._save_edit(interaction)


def _allowed_time_slots(db_event_type: str) -> tuple[str, ...]:
    from .attendance_ocr_parsers import EVENT_TIME_SLOTS
    return EVENT_TIME_SLOTS.get(db_event_type, ())
