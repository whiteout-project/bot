"""Themes: the menu, the editor, the preview and the /pimp commands."""
import json
import sqlite3
from contextlib import closing

import pytest

from sim_harness import clickable, entries, labels, limit_problems, rows, setting_button, text, title

pytestmark = pytest.mark.asyncio


async def _ok(action):
    click = await action
    assert not click.problems(), click.problems()
    return click.screen[0]


def _stored(sql, *args):
    with closing(sqlite3.connect("db/pimpmybot.sqlite")) as conn:
        return conn.execute(sql, args).fetchall()


async def _create(sim, name="Winter", **fields):
    form = await sim.click(await sim.walk("Themes"), "Create")
    return await _ok(sim.submit_modal(form, {"Name": name, **fields}))


async def test_menu_starts_with_the_theme_in_use(sim):
    menu = await sim.walk("Themes")
    assert "**This server:** default (the global default)" in text(menu)
    assert "Delete" not in labels(menu, enabled_only=True) and setting_button(menu, "Global Default").disabled


async def test_create_apply_and_delete(sim):
    editor = await _create(sim, **{"Description (optional)": "Cold colors"})
    assert "Theme created" in text(editor) and "Cold colors" in text(editor)
    menu = await _ok(sim.click(editor, "Back"))
    menu = await _ok(sim.click(menu, "This Server"))
    assert "**This server:** Winter" in text(menu) and _stored("SELECT theme_name FROM server_themes") == [("Winter",)]
    refused = await sim.click(menu, "Delete")
    assert refused.screen[1] and "1 server still uses this theme" in refused.screen[0].content
    menu = await _ok(sim.click(sim.current(menu), "This Server"))
    assert not _stored("SELECT 1 FROM server_themes")
    menu = await _ok(sim.click(menu, "Global Default"))
    assert _stored("SELECT themeName FROM pimpsettings WHERE is_active = 1") == [("Winter",)]
    menu = await _ok(sim.select(menu, "Pick a theme", "default"))
    menu = await _ok(sim.select(await _ok(sim.click(menu, "Global Default")), "Pick a theme", "Winter"))
    confirm = await _ok(sim.click(await _ok(sim.click(await _ok(sim.click(menu, "Delete")), "Back")), "Delete"))
    menu = await _ok(sim.click(confirm, "Delete"))
    assert "**Winter** deleted." in text(menu) and _stored("SELECT themeName FROM pimpsettings") == [("default",)]


async def test_a_taken_name_is_refused(sim):
    refused = await sim.submit_modal(await sim.click(await sim.walk("Themes"), "Create"), {"Name": "default"})
    assert refused.screen[1] and "already exists" in refused.screen[0].content


async def test_export_and_import(sim):
    await _create(sim, "Shared")
    menu = await sim.walk("Themes")
    menu = await _ok(sim.select(menu, "Pick a theme", "Shared"))
    sent = await sim.click(menu, "Export")
    assert not sent.problems() and [a.filename for a in sent.screen[0].attachments] == ["Shared_theme.json"]
    content = await sent.screen[0].attachments[0].read()
    assert set(json.loads(content)) == {"themeName", "themeDescription", "icons", "dividers", "colors"}
    menu = await _ok(sim.submit_modal(await sim.click(sim.current(menu), "Import"),
                                      {"Theme file": ("Shared_theme.json", content)}))
    assert "**Shared_1** imported." in text(menu) and "Shared_1" in text(menu)
    for bad in (b"not json", b"[1, 2]", b'{"icons": 5}'):
        menu = await _ok(sim.submit_modal(await sim.click(menu, "Import"), {"Theme file": ("x.json", bad)}))
        assert "isn't an exported theme file" in text(menu)
    assert len(_stored("SELECT 1 FROM pimpsettings")) == 3


async def test_many_themes_open_on_the_page_of_the_one_in_use(sim):
    with closing(sqlite3.connect("db/pimpmybot.sqlite")) as db, db:
        db.executemany("INSERT INTO pimpsettings (themeName, is_active) VALUES (?, 0)", [(f"a{n:02d}",) for n in range(30)])
    menu = await sim.walk("Themes")
    assert "Page 2/2" in labels(menu)
    menu = await _ok(sim.click(menu, "Prev"))
    assert "This Server" in clickable(await _ok(sim.select(menu, "Pick a theme", "a03")))


async def test_icons_change_from_a_form_and_from_chat(sim):
    category = await _ok(sim.select(await _create(sim), "Pick icons to change", "Events"))
    icon = await _ok(sim.select(category, "Pick an icon to change", "Bear Trap"))
    form = await sim.click(icon, "Enter")
    refused = await sim.submit_modal(form, {"Emoji or picture link": "bear"})
    assert refused.screen[1] and "one emoji or a link" in refused.screen[0].content
    category = await _ok(sim.submit_modal(await sim.click(sim.current(icon), "Enter"), {"Emoji or picture link": "🐼"}))
    assert "🐼 Bear Trap" in text(category) and "Bear Trap changed." in text(category)

    icon = await _ok(sim.select(category, "Pick an icon to change", "Bear Trap"))
    await sim.users["owner"].send(sim.channel, "🐨")
    await sim.env.settle()
    assert "🐨 Bear Trap" in text(sim.current(icon))
    assert _stored("SELECT bearTrapIcon FROM pimpsettings WHERE themeName = 'Winter'") == [("🐨",)]

    icon = await _ok(sim.select(sim.current(icon), "Pick an icon to change", "Bear Trap"))
    await _ok(sim.click(icon, "Back"))
    await sim.users["owner"].send(sim.channel, "🐯")
    await sim.env.settle()
    assert _stored("SELECT bearTrapIcon FROM pimpsettings WHERE themeName = 'Winter'") == [("🐨",)], "Back stops waiting"


async def test_big_icon_category_pages(sim):
    category = await _ok(sim.select(await _create(sim), "Pick icons to change", "Bot Management"))
    category = await _ok(sim.click(category, "Next"))
    assert "Enter" in labels(await _ok(sim.select(category, "Pick an icon to change", "Startup Cash")))


async def test_reset_icons_asks_first(sim):
    editor = await _create(sim)
    with closing(sqlite3.connect("db/pimpmybot.sqlite")) as db, db:
        db.execute("UPDATE pimpsettings SET bearTrapIcon = '🐼' WHERE themeName = 'Winter'")
    confirm = await _ok(sim.click(await _ok(sim.click(await _ok(sim.click(editor, "Reset Icons")), "Back")), "Reset Icons"))
    assert "Icons reset." in text(await _ok(sim.click(confirm, "Reset")))
    assert _stored("SELECT bearTrapIcon FROM pimpsettings WHERE themeName = 'Winter'") == [("🐻",)]


async def test_colors(sim):
    colors = await _ok(sim.click(await _create(sim), "Colors"))
    menu = next(item for row in rows(colors) for item in row.children if item.placeholder == "Pick what to color")
    colors = await _ok(sim._interact(sim.users["owner"].select(
        colors, ["emColorString2", "emColorString4"], custom_id=menu.custom_id)))
    colors = await _ok(sim.select(colors, "Pick a color", "Purple"))
    refused = await sim.submit_modal(await sim.select(colors, "Pick a color", "Another color…"), {"Hex code": "purple"})
    assert refused.screen[1]
    assert _stored("SELECT emColorString2, emColorString4 FROM pimpsettings WHERE themeName = 'Winter'") == [("#9B59B6",) * 2]
    colors = await _ok(sim.submit_modal(await sim.select(sim.current(colors), "Pick a color", "Another color…"),
                                        {"Hex code": "ff0080"}))
    assert colors.components[0].accent_colour.value == 0xFF0080 and "`#FF0080`" in text(colors)
    colors = await _ok(sim.click(colors, "Reset Colors"))
    assert "#FF0080" not in text(colors) and "Reset Icons" in labels(await _ok(sim.click(colors, "Back")))


async def test_preview_samples(sim):
    preview = await _ok(sim.click(await _create(sim), "Preview"))
    for sample in ("Alliance Changes", "Gift Code Results", "Player Profile", "Menu"):
        preview = await _ok(sim.select(preview, "Pick a sample", sample))
    assert "Preview" in labels(await _ok(sim.click(preview, "Back")))


async def test_theme_full_of_custom_emojis_fits(sim):
    names = [row[1] for row in _stored("PRAGMA table_info(pimpsettings)") if row[1].endswith("Icon")]
    editor = await _create(sim, "Custom")
    with closing(sqlite3.connect("db/pimpmybot.sqlite")) as db, db:
        for n, name in enumerate(names):
            db.execute(f"UPDATE pimpsettings SET {name} = ? WHERE themeName = 'Custom'",
                       (f"<:custom_theme_name_with_32_letters:{10 ** 18 + n}>",))
    editor = await _ok(sim.click(await _ok(sim.click(editor, "Colors")), "Back"))
    assert not limit_problems(editor) and "+" in text(editor)
    category = await _ok(sim.select(editor, "Pick icons to change", "Bot Management"))
    assert not limit_problems(category) and "Startup Cash" in text(category)


async def test_server_admin_only_edits_own_themes(sim):
    menu = await sim.walk("Themes", user="server")
    assert "View" in entries(menu) and "Edit" not in entries(menu) and "Global Default" not in entries(menu)
    view = await _ok(sim.click(menu, "View", user="server"))
    assert labels(view) == ["Back", "Preview"]


async def test_commands(sim):
    async def run(command, **options):
        click = await sim._interact(sim.users["owner"].slash(sim.channel, f"pimp {command}", **options))
        assert not click.raised and not click.logged, (command, click.problems())
        return click.screen[0]

    assert title(await run("menu")).endswith("Themes")
    assert "Theme created" in text(await run("create", name="Quick"))
    assert "already exists" in (await run("create", name="Quick")).content
    assert "Reset Icons" in labels(await run("edit", theme="Quick"))
    assert labels(await run("view", theme="Quick")) == ["Back", "Preview"]
    assert "no theme called" in (await run("edit", theme="Nope")).content
    assert "active for this server" in (await run("set", theme_name="Quick")).content
    assert "still uses this theme" in (await run("delete", theme="Quick")).content
    assert "cleared" in (await run("clear")).content
    assert "global default" in (await run("global", theme_name="Quick")).content
    assert (await run("export", theme="Quick")).attachments
    await run("global", theme_name="default")
    assert "Delete" in labels(await run("delete", theme="Quick"))
    assert "can't be deleted" in (await run("delete", theme="default")).content
