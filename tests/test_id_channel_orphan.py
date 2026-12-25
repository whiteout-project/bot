"""What counts as an ID post in the ID channel."""
import importlib

idc = importlib.import_module("cogs.alliance_id_channel")


def test_superscript_digits_are_not_an_id():
    assert idc.parse_id_post("12²") is None
