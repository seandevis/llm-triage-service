"""The vocabulary has three consumers that never import each other -- the mock's
keyword rules, the golden accept lists, and the prompt -- so their agreement is
checked here rather than trusted."""

from __future__ import annotations

import importlib.util

from app.schema import COMPONENTS
from app.vocabulary import SYSTEM_PROMPT
from mock.scenarios import _COMPONENT_RULES
from tests.conftest import REPO_ROOT, SAMPLES_DIR
from tests.support.goldenio import load_golden


def test_components_match_the_mock_rules():
    mock_labels = {label for label, _ in _COMPONENT_RULES} | {"unknown"}
    assert set(COMPONENTS) == mock_labels
    assert len(COMPONENTS) == len(set(COMPONENTS)) == 9


def test_golden_accepts_only_known_components():
    golden = load_golden(SAMPLES_DIR / "golden.yaml")
    accepted = {c for case in golden["cases"] for c in case["accept"]["component"]}
    assert accepted <= set(COMPONENTS), f"golden accepts {accepted - set(COMPONENTS)}"


def test_prompt_names_every_label():
    for label in COMPONENTS:
        assert label in SYSTEM_PROMPT, label
    assert "unknown if none fit" in SYSTEM_PROMPT


def _load_script(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_every_caller_uses_the_shared_prompt():
    from app.providers import anthropic_p, openai_p

    for module in (anthropic_p, openai_p, _load_script("record_cassette")):
        assert module.SYSTEM_PROMPT is SYSTEM_PROMPT, module.__name__


def test_no_second_prompt_literal_remains():
    # Built from the prompt at runtime, so this file is not itself a copy.
    needle = SYSTEM_PROMPT.split(".")[0]
    owner = REPO_ROOT / "app" / "vocabulary.py"
    copies = [
        str(path.relative_to(REPO_ROOT))
        for folder in ("app", "scripts", "mock", "tests")
        for path in (REPO_ROOT / folder).rglob("*.py")
        if path != owner and needle in path.read_text()
    ]
    assert not copies, f"prompt text duplicated in {copies}"
