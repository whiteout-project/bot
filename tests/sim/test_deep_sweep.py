"""Clicks through everything reachable from /settings: every button, and one choice of every dropdown."""
import pytest

from sim_harness import clickable, rows, title

pytestmark = pytest.mark.asyncio

DEPTH = 4
WAY_BACK = {"Back", "Main Menu"}
# These end or reload the bot. SimCord can't follow that.
SKIPPED = ("Restart", "Reload", "Update")


def _dropdowns(message):
    return {item.placeholder: item for row in rows(message) for item in row.children
            if getattr(item, "options", None) and not item.disabled}


def _steps(message):
    names = [name for name in dict.fromkeys(clickable(message))
             if name not in WAY_BACK and not name.startswith(SKIPPED)]
    return [*names, *(("pick", placeholder) for placeholder in _dropdowns(message))]


async def _take(sim, message, step, user):
    """The click, or None when an earlier click took this step away."""
    if step not in _steps(message):
        return None
    if isinstance(step, str):
        return await sim.click(message, step, user=user)
    menu = _dropdowns(message)[step[1]]
    options = [o for o in menu.options if not o.default] or menu.options
    values = [o.value for o in options[:max(menu.min_values, 1)]]
    return await sim._interact(sim.users[user].select(message, values, custom_id=menu.custom_id))


async def _walk_to(sim, path, user):
    message = await sim.open_settings(user)
    for step in path:
        click = await _take(sim, message, step, user)
        if click is None or click.screen is None:
            return None
        message = click.screen[0]
    return message


async def _sweep(sim, user):
    waiting, seen, found = [()], set(), {}
    while waiting:
        path = waiting.pop(0)
        start = await _walk_to(sim, path, user)
        for step in _steps(start) if start else ():
            message, start = start or await _walk_to(sim, path, user), None  # the first step uses the page just opened
            click = message and await _take(sim, message, step, user)
            if not click:
                continue
            # A private screen that opened from the panel in a channel may have a Back button.
            problems = [problem for problem in click.problems() if not problem.startswith("ephemeral message has")]
            if problems:
                found[(*path, step)] = problems
            if click.screen is None:
                continue
            screen, private = click.screen
            look = (title(screen), tuple(clickable(screen)))
            if not private and look not in seen and len(path) + 1 < DEPTH:
                seen.add(look)
                waiting.append((*path, step))
    assert not found, "\n".join(f"{' > '.join(map(str, path))}: {problems}" for path, problems in found.items())
    assert len(seen) > 40


@pytest.mark.parametrize("user", ["owner", "alliance"])
async def test_everything_an_admin_can_click_works(sim, user):
    await _sweep(sim, user)


async def test_everything_works_without_an_alliance(empty_sim):
    await _sweep(empty_sim, "owner")
