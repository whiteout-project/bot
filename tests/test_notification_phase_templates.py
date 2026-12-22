"""An edited phase template must reach the notification the wizard creates.

Each phase resolves its own description: the template row when one is stored,
otherwise the phase default in EVENT_CONFIG, never the generic event text.
"""
import importlib
import types

templates = importlib.import_module("cogs.notification_templates")
wizard = importlib.import_module("cogs.notification_wizard")

EVENT_CONFIG = templates.EVENT_CONFIG
PHASE_EVENT = "SvS" if "SvS" in EVENT_CONFIG else "KvK"
PHASES = list(EVENT_CONFIG[PHASE_EVENT]["descriptions"])


def _bot(templates_cog):
    return types.SimpleNamespace(get_cog=lambda name: templates_cog if name == "NotificationTemplates" else None)


def _text_for(templates_cog, phase):
    return wizard.phase_embed(_bot(templates_cog), PHASE_EVENT, phase)["description"]


def test_phase_falls_back_to_the_event_config_default(make_templates_cog):
    cog = make_templates_cog()

    for phase in PHASES:
        assert _text_for(cog, phase) == \
            EVENT_CONFIG[PHASE_EVENT]["descriptions"][phase]


def test_edited_phase_template_wins_over_the_event_config_default(make_templates_cog):
    cog = make_templates_cog()
    phase = PHASES[0]
    row = cog.get_event_template(PHASE_EVENT, phase)
    cog.update_template(row["template_id"], row["embed_title"], "Admin wording, %t to go",
                        None, None, None, None, None, 7)

    assert _text_for(cog, phase) == "Admin wording, %t to go"
    for other in PHASES[1:]:
        assert _text_for(cog, other) == \
            EVENT_CONFIG[PHASE_EVENT]["descriptions"][other]


def test_batch_applied_description_reaches_every_phase(make_templates_cog):
    cog = make_templates_cog()
    cog.apply_description_to_instances(PHASE_EVENT, "Same text everywhere, %t left", 7)

    for phase in PHASES:
        assert _text_for(cog, phase) == "Same text everywhere, %t left"


def test_an_unnamed_time_uses_the_event_text(make_templates_cog):
    cog = make_templates_cog()
    event_text = cog.get_event_template(PHASE_EVENT)["embed_description"]

    assert _text_for(cog, "time_0") == event_text
    assert _text_for(cog, None) == event_text


def test_missing_templates_cog_falls_back_to_the_event_config():
    assert _text_for(None, PHASES[0]) == EVENT_CONFIG[PHASE_EVENT]["descriptions"][PHASES[0]]
