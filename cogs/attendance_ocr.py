"""Attendance OCR cog: routes screenshot uploads in configured channels to event-specific parsers."""
from __future__ import annotations
import asyncio
import logging
from typing import Optional

import discord
from discord.ext import commands

from . import info_message, ocr_resume, ui_v2
from .pimp_my_bot import theme
from .permission_handler import PermissionManager
from .attendance_ocr_parsers import (
    build_session,
    build_session_from_snapshot,
    classify_event,
    EVENT_TYPES,
    OcrUploadSession,
    _load_existing_session_data,
)
from .attendance_ocr_setup import (
    get_channel_settings,
    get_channel_keywords,
    get_enabled_events,
    get_ocr_upload_admin_only,
    set_info_message_id,
    render_info_message,
    OCRChannelListView,
)

logger = logging.getLogger("alliance")

_IMAGE_EXTS = (".png", ".jpg", ".jpeg", ".webp")


class AttendanceOCR(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.active_sessions: dict[tuple[int, int], OcrUploadSession] = {}
        # Serializes session creation per (channel, uploader) - an 11+ image upload arrives as two messages.
        self._session_locks: dict[tuple[int, int], asyncio.Lock] = {}
        self._resume_done = False

    @commands.Cog.listener()
    async def on_ready(self):
        """Restore OCR sessions interrupted by a crash/restart, pre-loaded with parsed rows."""
        if self._resume_done:
            return
        self._resume_done = True
        for key, payload in ocr_resume.load_all('attendance'):
            try:
                channel, gone = await ocr_resume.resolve_channel(self.bot, payload.get('channel_id'))
                uploader_id = payload.get('uploader_id')
                if gone or uploader_id is None:
                    ocr_resume.delete(key)
                    continue
                if channel is None:
                    logger.warning(f"AttendanceOCR: channel {payload.get('channel_id')} unreachable; keeping its interrupted session")
                    continue
                # A leftover from a finished session is pruned, not resurrected.
                finished = payload.get('finalized') or payload.get('cancelled')
                session = None if finished else build_session_from_snapshot(self, channel, payload)
                if session is None:
                    ocr_resume.delete(key)
                    continue
                self.active_sessions[(channel.id, uploader_id)] = session
                await session.resume()
            except Exception:
                logger.exception("AttendanceOCR: failed to resume interrupted session")
                ocr_resume.delete(key)

    # Content fingerprints for the info message the current code produces.
    # Only these exact strings count as "ours" — historical wordings aren't
    # included to avoid false-positive deletions of unrelated bot pins.
    _INFO_MSG_FINGERPRINTS = (
        "Upload event screenshots here",                  # populated state heading
        "Screenshot Upload — no event types configured",  # empty-state heading
    )

    async def refresh_info_message(self, channel_id: int) -> None:
        settings = get_channel_settings(channel_id)
        if settings is None:
            return
        channel = self.bot.get_channel(channel_id)
        if channel is None:
            return

        tracked_id = settings.get("info_message_id")
        message_id = await info_message.refresh_info_message(
            self.bot, channel, self._INFO_MSG_FINGERPRINTS, tracked_id,
            render_info_message(channel_id) if settings["post_info_message"] else None,
            settings["pin_info_message"], "Screenshot Upload info message")
        if message_id != tracked_id:
            set_info_message_id(channel_id, message_id)

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message):
        if message.author.bot or message.guild is None or not message.attachments:
            return

        settings = get_channel_settings(message.channel.id)
        if settings is None:
            return

        images = [a for a in message.attachments if a.filename.lower().endswith(_IMAGE_EXTS)]
        if not images:
            return

        # Keyword gate (mirrors bear_track): if set, only process uploads whose
        # message text contains a keyword. Blank = process every upload.
        channel_keywords = [
            kw for kws in get_channel_keywords(message.channel.id).values() for kw in kws
        ]
        content_lower = message.content.lower()
        has_keyword = not channel_keywords or any(
            kw.lower() in content_lower for kw in channel_keywords
        )
        key = (message.channel.id, message.author.id)
        if not has_keyword and not self._session_open_or_starting(key):
            return

        # Per-alliance permission gate. When restricted, only bot admins
        # can post screenshots for processing; others get a self-deleting notice.
        if get_ocr_upload_admin_only(settings["alliance_id"]):
            role_ids = [r.id for r in getattr(message.author, "roles", [])]
            is_admin, _ = PermissionManager.is_member_admin(message.author.id, role_ids)
            if not is_admin:
                await message.channel.send(
                    f"{theme.deniedIcon} Only admins can upload screenshots here.",
                    delete_after=20,
                )
                return

        lock = self._session_locks.setdefault(key, asyncio.Lock())
        async with lock:
            session = self._open_session(key)
            if session is not None:
                await session.add_attachments(images)
                await self._maybe_delete_source(message, settings)
                return
            if not has_keyword:
                return

            # Acknowledge immediately so the uploader sees activity during the slow
            # classification OCR (mirrors bear's "collecting" message). It's reused
            # in place once the event is known, or removed if we post nothing usable.
            status_message = await self._send_reading_ack(message.channel)

            classification, ocr_text = await self._classify_images(
                message.channel.id, images
            )
            if classification is None:
                await self._discard_status(status_message)
                await self._report_unidentified(message.channel, ocr_text)
                return

            event_type = classification[0]
            new_session = build_session(
                event_type,
                cog=self, channel=message.channel,
                uploader=message.author, alliance_id=settings["alliance_id"],
            )
            if new_session is None:
                await self._discard_status(status_message)
                await message.channel.send(
                    f"{theme.warnIcon} Parser for `{event_type}` not implemented yet.",
                    delete_after=20,
                )
                return

            self.active_sessions[key] = new_session
            await new_session.start(images, status_message=status_message)
            await self._maybe_delete_source(message, settings)

    async def _report_unidentified(self, channel: discord.abc.Messageable, ocr_text: str) -> None:
        """Tell the uploader that no enabled event matched, and what this channel accepts."""
        # Log the OCR text snippet — invaluable when an admin reports
        # "the bot can't identify my screenshot" and we need to see
        # what RapidOCR actually produced.
        preview = (ocr_text or "<empty>")[:300].replace("\n", " ")
        logger.info(
            f"AttendanceOCR: classification failed in channel {channel.id}. "
            f"OCR preview: {preview!r}"
        )
        enabled_labels = ", ".join(EVENT_TYPES[et].label for et in get_enabled_events(channel.id)) or "(none)"
        await channel.send(
            f"{theme.warnIcon} Couldn't identify the event in that screenshot.\n"
            f"This channel accepts: **{enabled_labels}**\n"
            f"If your screenshot is for one of these, the bot's text "
            f"recognition may have misread it. Try a clearer screenshot, "
            f"or ask an admin to add the missing event type if your "
            f"screenshot is for something else.",
            delete_after=30,
        )

    def _open_session(self, key: tuple[int, int]) -> Optional[OcrUploadSession]:
        session = self.active_sessions.get(key)
        if session is None or session.finalized or session.cancelled:
            return None
        return session

    def _session_open_or_starting(self, key: tuple[int, int]) -> bool:
        lock = self._session_locks.get(key)
        return self._open_session(key) is not None or (lock is not None and lock.locked())

    async def _maybe_delete_source(self, message: discord.Message, settings: dict) -> None:
        """Delete the user's upload message after its attachments have been
        processed, when the channel has auto_delete_screenshots enabled."""
        if not settings["auto_delete_screenshots"]:
            return
        try:
            await message.delete()
        except discord.HTTPException:
            # Forbidden = bot lacks Manage Messages; nothing actionable.
            pass

    async def _send_reading_ack(self, channel: discord.abc.Messageable) -> Optional[discord.Message]:
        """Post an immediate 'Reading your screenshots…' status so the uploader
        sees activity during the slow classification OCR. Returns the message so
        the session can reuse it in place, or None if it couldn't be posted."""
        try:
            return await ui_v2.send(channel, ui_v2.post(
                f"{theme.documentIcon} Screenshot Upload",
                f"{theme.processingIcon} Reading your screenshots…"))
        except discord.HTTPException:
            return None

    async def _discard_status(self, status_message: Optional[discord.Message]) -> None:
        """Remove the reading-ack when it won't be reused (classification failed
        or no parser), so it doesn't linger in the channel."""
        if status_message is None:
            return
        try:
            await status_message.delete()
        except discord.HTTPException:
            pass

    async def _classify_images(
        self, channel_id: int, images: list[discord.Attachment]
    ) -> tuple[Optional[tuple[str, str]], str]:
        """OCR each uploaded image until one classifies — users drop the batch
        in any order, so the event can be on any image, not just the first.
        Returns `((event_type, kind) or None, ocr_text)`; the text is the first
        image's read, kept for logging a miss."""
        from . import bear_track
        enabled = get_enabled_events(channel_id)
        first_text = ""
        for attachment in images:
            try:
                data = await attachment.read()
                text = await bear_track.ocr_bytes(data, lang=bear_track.DEFAULT_OCR_LANG)
            except Exception:
                logger.exception("AttendanceOCR: classify-step OCR failed")
                continue
            if not first_text:
                first_text = text
            classification = classify_event(text, enabled_events=enabled)
            if classification:
                return classification, text
        return None, first_text

    def end_session(self, channel_id: int, uploader_id: int) -> None:
        self.active_sessions.pop((channel_id, uploader_id), None)

    async def open_existing_session_editor(self, interaction: discord.Interaction, *,
                                           session_id: str, event_type: str,
                                           alliance_id: int) -> bool:
        """Reopen a saved OCR session in the post-upload review editor (edit
        without re-uploading); Submit updates it in place. Returns False if the
        event type has no parser, so the caller can fall back."""
        from .attendance_ocr_review import EventReviewView

        session = build_session(
            event_type, cog=self, channel=interaction.channel,
            uploader=interaction.user, alliance_id=int(alliance_id),
        )
        if session is None:
            return False

        data = _load_existing_session_data(session_id)
        session.detected_date = data["event_date"]
        session.detected_legion = data["event_subtype"]
        session.detected_time = data["event_time"]
        session.alliance_rank = data["alliance_rank"]
        session.alliance_scores = data["alliance_scores"]
        session.stats = data["stats"]
        session.mvps = data["mvps"]
        # Carry the saved fid + present/absent so the editor reflects the stored
        # record (not a fresh re-match) and an untouched Submit round-trips unchanged.
        session.result_rows = data["rows"]
        session.registered_rows = data["registered_rows"]

        view = EventReviewView(session, existing_session_id=session_id, edit_mode=True)
        await view.display(interaction)
        return True

    async def show_channel_setup_menu(self, interaction: discord.Interaction, alliance_id: int) -> None:
        if not PermissionManager.is_admin(interaction.user.id)[0]:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Only bot admins can set up upload channels.")
            return
        await OCRChannelListView(self, interaction.user.id, alliance_id).display(interaction)


async def setup(bot):
    await bot.add_cog(AttendanceOCR(bot))
