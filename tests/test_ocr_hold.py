"""The screenshot holder keeps one OCR engine and does not read a PNG."""
from __future__ import annotations

import asyncio


class _Model:
    def __init__(self, lang: str, order: list[tuple[str, str]]):
        self.lang = lang
        self.engine = object()
        self.order = order

    async def acquire(self):
        self.order.append(("acquire", self.lang))
        return self.engine

    async def release(self):
        self.order.append(("release", self.lang))


def test_holder_reuses_one_language_and_releases_on_change(monkeypatch):
    """A second call for the same language does not acquire again.

    A new language releases the engine already held. Low-memory mode is
    off for this call, and the release still happens.
    """
    import cogs.onnx_lifecycle as onnx_lifecycle
    monkeypatch.setattr(onnx_lifecycle, "LOW_MEM_MODE", False)

    order: list[tuple[str, str]] = []
    models: dict[str, _Model] = {}

    def get_ocr_model(lang: str):
        model = models.get(lang)
        if model is None:
            model = _Model(lang, order)
            models[lang] = model
        return model

    import cogs.bear_track as bear_track
    monkeypatch.setattr(bear_track, "get_ocr_model", get_ocr_model)

    from ocr_hold import OcrHold
    hold = OcrHold()

    async def calls():
        first = await hold._ensure_engine("en")
        second = await hold._ensure_engine("en")
        switched = await hold._ensure_engine("arabic")
        return first, second, switched

    assert onnx_lifecycle.LOW_MEM_MODE is False
    first, second, switched = asyncio.run(calls())

    assert first is second is models["en"].engine
    assert switched is models["arabic"].engine
    assert order == [
        ("acquire", "en"),
        ("release", "en"),
        ("acquire", "arabic"),
    ]


def test_released_holder_leaves_no_engine_in_use(monkeypatch):
    import cogs.bear_track as bear_track
    import cogs.onnx_lifecycle as onnx_lifecycle
    monkeypatch.setattr(onnx_lifecycle, "_REGISTRY", {})
    model = onnx_lifecycle.LazyOnnxModel("fake", "Fake", object)
    monkeypatch.setattr(bear_track, "get_ocr_model", lambda lang: model)

    from ocr_hold import OcrHold
    hold = OcrHold()

    async def calls():
        await hold._ensure_engine("en")
        held = onnx_lifecycle.models_in_use()
        await hold.release()
        await hold.release()
        released = onnx_lifecycle.models_in_use()
        await hold._ensure_engine("en")
        return held, released, onnx_lifecycle.models_in_use()

    assert asyncio.run(calls()) == (1, 0, 1)


def test_screenshot_helpers_pass_the_shared_holder(monkeypatch):
    seen = []

    async def fake_ocr(image_bytes, lang="en", *, session=None):
        seen.append((image_bytes, lang, session))
        return "text"

    import cogs.bear_track as bear_track
    monkeypatch.setattr(bear_track, "ocr_bytes", fake_ocr)

    from harness import _ocr_bytes_sync
    from harness_attendance import ocr_image
    from ocr_hold import holder

    class _Bytes:
        def read_bytes(self):
            return b"attendance-bytes"

    assert _ocr_bytes_sync(b"bear-bytes", "japan") == "text"
    assert ocr_image(_Bytes(), "en") == "text"
    assert seen == [
        (b"bear-bytes", "japan", holder),
        (b"attendance-bytes", "en", holder),
    ]
