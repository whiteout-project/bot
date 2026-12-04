"""One OCR engine for the screenshot fixtures.

``ocr_bytes`` keeps the engine on the session it is given. This holder keeps
a single language loaded across those calls.
"""
from __future__ import annotations

import asyncio
import atexit


class OcrHold:
    """Session cache that keeps one language acquired.

    A second call for that language returns the engine already held. A
    different language releases that engine first, then acquires the new one.
    """

    def __init__(self) -> None:
        self._lang: str | None = None
        self._engine = None
        self._handle = None
        self._loop: asyncio.AbstractEventLoop | None = None

    async def _ensure_engine(self, lang: str):
        if self._engine is not None and self._lang == lang:
            return self._engine
        # One language for the whole pytest process. Keeping every bear
        # language would pin each engine until pytest exits.
        await self.release()
        import cogs.bear_track as bear_track
        model = bear_track.get_ocr_model(lang)
        if model is None:
            return None
        engine = await model.acquire()
        self._handle = model
        self._engine = engine
        self._lang = lang
        return engine

    async def release(self) -> None:
        if self._handle is None:
            return
        await self._handle.release()
        self._handle = None
        self._engine = None
        self._lang = None

    def run(self, coro):
        """Run on one loop so a later language can release the engine already held."""
        loop = self._loop
        if loop is None or loop.is_closed():
            loop = asyncio.new_event_loop()
            self._loop = loop
        return loop.run_until_complete(coro)


holder = OcrHold()


def _close_loop() -> None:
    loop = holder._loop
    if loop is not None and not loop.is_closed():
        loop.close()


atexit.register(_close_loop)


def ocr_text(image_bytes: bytes, lang: str) -> str:
    """OCR ``image_bytes`` with the shared one-language holder."""
    import cogs.bear_track as bear_track
    return holder.run(bear_track.ocr_bytes(image_bytes, lang=lang, session=holder))
