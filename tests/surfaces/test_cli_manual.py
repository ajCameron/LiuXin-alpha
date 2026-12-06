"""Manual CLI presentation, passive discovery, scope selection and recovery."""

import json

import pytest
from liuxin_alpha_plugins.registry import RegistrySnapshot

from LiuXin_alpha.surfaces.cli import app, completion, extensions
from tests.plugins.test_manual import installed_manual


@pytest.fixture
def manual(tmp_path, monkeypatch):
    snapshot, _ = installed_manual(tmp_path, monkeypatch)
    calls = []

    def capture(**kwargs):
        calls.append(kwargs)
        return snapshot, tmp_path

    monkeypatch.setattr(extensions, "capture_declarations", capture)
    return calls


def test_index_page_chapter_and_full_text_search(manual, capsys):
    assert app.main(["manual"]) == 0
    assert "reading.recommend" in capsys.readouterr().out
    assert app.main(["manual", "show", "reading.recommend"]) == 0
    output = capsys.readouterr().out
    assert "Package: example-package 1.0" in output and "bibliophile" in output
    assert app.main(["manual", "show", "reading"]) == 0
    assert "reading.recommend" in capsys.readouterr().out
    assert app.main(["manual", "search", "bibliophile", "fiction", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert [row["topic"] for row in result["topics"]] == ["reading.recommend"]
    assert result["warnings"] == []
    assert len(manual) == 4  # Exactly one declaration capture per operation.


@pytest.mark.parametrize(
    "argv",
    [["manual", "--json"], ["manual", "--json", "list"], ["manual", "list", "--json"]],
)
def test_json_flag_placement_and_bundled_topics(manual, capsys, argv):
    assert app.main(argv) == 0
    result = json.loads(capsys.readouterr().out)
    assert {row["topic"] for row in result["topics"]} >= {
        "manual",
        "plugins",
        "plugins.installation",
    }


def test_profile_is_selected_and_sections_can_be_filtered(manual, capsys):
    assert (
        app.main(
            ["manual", "list", "--section", "reading", "--profile", "home", "--json"]
        )
        == 0
    )
    assert manual == [{"system_root": None, "profile": "home"}]
    assert len(json.loads(capsys.readouterr().out)["topics"]) == 1


def test_broken_generation_preserves_built_in_manual(monkeypatch, capsys):
    def broken(**kw):
        raise ValueError("Selected generation is damaged")

    monkeypatch.setattr(extensions, "capture_declarations", broken)
    assert app.main(["manual", "show", "plugins.installation", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert "rollback" in result["content"]
    assert "damaged" in result["warnings"][0]
    assert app.main(["manual", "show", "reading.missing", "--json"]) == 2
    error = capsys.readouterr().err
    assert "damaged" in error and "Unknown manual topic" in error


def test_manual_help_and_completion_do_not_read_pages_or_bind_plugins(
    monkeypatch, capsys
):
    monkeypatch.setattr(
        extensions,
        "capture_declarations",
        lambda **kw: pytest.fail("discovery during manual help"),
    )
    with pytest.raises(SystemExit) as result:
        app.main(["manual", "--help"])
    assert result.value.code == 0
    assert "search" in capsys.readouterr().out
    tree = completion._command_tree(app.build_parser())
    assert "manual" in tree[()]
    assert "--limit" in tree["manual", "search"]


def test_unknown_topic_and_invalid_search_have_clear_errors(manual, capsys):
    assert app.main(["manual", "show", "missing"]) == 2
    assert "Unknown manual topic" in capsys.readouterr().err
    assert app.main(["manual", "search", "word", "--limit", "0"]) == 2
    assert "limit" in capsys.readouterr().err


def test_missing_bodies_are_reported_without_losing_search_results(
    tmp_path, monkeypatch, capsys
):
    snapshot, path = installed_manual(tmp_path, monkeypatch)
    path.unlink()
    monkeypatch.setattr(
        extensions, "capture_declarations", lambda **kw: (snapshot, tmp_path)
    )
    assert app.main(["manual", "search", "rollback", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["topics"] and result["warnings"]


def test_empty_optional_plugin_set_is_a_useful_manual(monkeypatch, capsys):
    monkeypatch.setattr(
        extensions, "capture_declarations", lambda **kw: (RegistrySnapshot(), None)
    )
    assert app.main(["manual", "show", "manual"]) == 0
    assert "Using the manual" in capsys.readouterr().out
