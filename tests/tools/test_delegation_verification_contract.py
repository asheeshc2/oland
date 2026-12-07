"""Tests for optional per-task delegation verification contracts."""

import json
from unittest.mock import Mock

import pytest
from jsonschema import Draft202012Validator

from tools.delegate_tool_tasks import _normalize_task_list


@pytest.fixture
def public_delegate(tmp_path, monkeypatch, request):
    from tests.tools.test_delegate_output_schema import _StubChild
    from tests.tools.test_delegation_backends import _definition, _home, _parent
    from tools import delegate_review, delegate_tool

    config = {
        "model": "test-model", "base_url": "http://127.0.0.1:9/v1", "api_key": "test-key",
    }
    if backend := getattr(request, "param", None):
        config["backend"] = backend
    _, manager = _home(tmp_path, monkeypatch, config)
    build = Mock(side_effect=lambda **kwargs: _StubChild(["Created result.txt."]))
    monkeypatch.setattr(delegate_tool, "_build_child_preserving_parent_tools", build)
    (tmp_path / "result.txt").write_text("deliverable", encoding="utf-8")

    def verify(**kwargs):
        files = kwargs["expected_files"]
        result = delegate_review.verify_expected_files(str(tmp_path), files)
        return {**result, "accepted": bool(files) and result["files_valid"],
                "verification_status": "passed" if files else "not_requested"}

    verifier = Mock(side_effect=verify)
    monkeypatch.setattr(delegate_review, "verify_expected_files_in_child", verifier)
    schema = _definition()["parameters"]["properties"]["tasks"]["items"]["properties"]["verification"]

    def call(contract):
        return json.loads(delegate_tool.delegate_task(
            tasks=[{"goal": "Create result.txt in the child workspace", "verification": contract}],
            parent_agent=_parent(), background=False,
        ))

    try:
        yield call, build, verifier, Draft202012Validator(schema)
    finally:
        manager.unload()


@pytest.mark.parametrize("public_delegate", [None, "default", "probe-options"], indirect=True)
@pytest.mark.parametrize(("contract", "accepted"), [
    pytest.param({"expected_files": ["result.txt"]}, True, id="checks-omitted"),
    pytest.param({"expected_files": ["result.txt"], "checks": []}, True, id="checks-empty"),
    pytest.param({"expected_files": ["result.txt"], "checks": ["Review behavior"]}, False, id="review-required"),
    pytest.param({"checks": ["Review behavior"]}, False, id="checks-only"),
])
def test_public_delegate_verification_acceptance(public_delegate, contract, accepted):
    call, build, verifier, schema = public_delegate
    schema.validate(contract)

    result = call(contract)

    assert "error" not in result, result
    entry = result["results"][0]
    assert entry["status"] == "completed"
    assert entry["accepted"] is accepted
    build.assert_called_once()
    verifier.assert_called_once()
    assert verifier.call_args.kwargs["expected_files"] == contract.get("expected_files", [])
    if contract.get("checks"):
        assert entry["verification"]["checks_status"] == "not_executed"
        assert entry["verification"]["verification_status"] == "partial"
    else:
        assert entry["verification"]["verification_status"] == "passed"
        assert "checks_status" not in entry["verification"]


@pytest.mark.parametrize("contract", [
    {}, {"checks": []}, {"unexpected": ["value"]}, "verify everything",
    *({"expected_files": value} for value in ([], None, "result.txt", {}, 1, [1], [None], [""], [" \t"])),
    *({"expected_files": ["result.txt"], "checks": value}
      for value in (None, "Review behavior", {}, 1, [1], [None], [""], [" \t"])),
    {"expected_files": [], "checks": ["Review behavior"]},
])
def test_public_delegate_rejects_invalid_verification_before_spawn(public_delegate, contract):
    call, build, verifier, schema = public_delegate

    result = call(contract)

    assert "verification" in result["error"]
    build.assert_not_called()
    verifier.assert_not_called()
    assert not schema.is_valid(contract)


@pytest.mark.parametrize("path", ["../result.txt", "/result.txt", "C:\\temp\\result.txt", "C:result.txt", "nested/../result.txt"])
def test_public_delegate_rejects_unsafe_expected_paths(public_delegate, path):
    call, build, verifier, _ = public_delegate

    result = call({"expected_files": [path], "checks": []})

    assert "unsafe expected file path" in result["error"]
    build.assert_not_called()
    verifier.assert_not_called()


def _normalize(tasks):
    return _normalize_task_list(
        goal=None,
        context=None,
        tasks=tasks,
        output_schema=None,
        top_role="leaf",
        max_children=2,
    )


def test_legacy_task_without_verification_remains_valid():
    tasks, error = _normalize([{"goal": "Implement a small Python utility"}])

    assert error is None
    assert tasks[0]["goal"] == "Implement a small Python utility"


def test_task_preserves_verification_contract():
    contract = {
        "expected_files": ["calculator.py"],
        "checks": ["Run the unit tests"],
    }
    tasks, error = _normalize([
        {
            "goal": "Implement a calculator",
            "verification": contract,
        }
    ])

    assert error is None
    assert tasks[0]["verification"] == contract


def test_invalid_verification_type_is_rejected():
    tasks, error = _normalize([
        {
            "goal": "Implement a calculator",
            "verification": "verify everything",
        }
    ])

    assert tasks is None
    assert "verification" in error.lower()


def test_delegate_schema_exposes_verification_contract():
    from tools.delegate_tool import DELEGATE_TASK_SCHEMA

    properties = DELEGATE_TASK_SCHEMA["parameters"]["properties"]["tasks"]["items"]["properties"]
    assert "verification" in properties
    assert "expected_files" in properties["verification"]["properties"]
    assert "checks" in properties["verification"]["properties"]


def test_verification_contract_is_optional_in_schema():
    from tools.delegate_tool import DELEGATE_TASK_SCHEMA

    required = DELEGATE_TASK_SCHEMA["parameters"]["properties"]["tasks"]["items"]["required"]
    assert "verification" not in required



def test_verification_rejects_empty_contract():
    tasks, error = _normalize([{
        "goal": "Implement a calculator",
        "verification": {},
    }])
    assert tasks is None
    assert "cannot be empty" in error


def test_verification_rejects_non_array_checks():
    tasks, error = _normalize([{
        "goal": "Implement a calculator",
        "verification": {"checks": "run tests"},
    }])
    assert tasks is None
    assert "verification.checks" in error


def test_verification_rejects_parent_traversal():
    tasks, error = _normalize([{
        "goal": "Implement a calculator",
        "verification": {"expected_files": ["../outside.py"]},
    }])
    assert tasks is None
    assert "unsafe expected file path" in error


def test_verification_rejects_windows_absolute_path():
    tasks, error = _normalize([{
        "goal": "Implement a calculator",
        "verification": {"expected_files": ["C:\\temp\\outside.py"]},
    }])
    assert tasks is None
    assert "unsafe expected file path" in error

def test_verification_contract_is_preserved_in_resume_spec():
    from types import SimpleNamespace

    from tools.delegate_tool_resumable import _spec

    contract = {"expected_files": ["calculator.py"], "checks": ["Review behavior"]}
    child = SimpleNamespace(
        _delegate_resume={"goal": "Implement calculator"},
        _delegate_verification=contract,
        session_id="child-session",
        model="test-model",
    )

    result = _spec(child)

    assert result["verification"] == contract

def test_verification_contract_is_preserved_in_in_memory_resume_spec():
    from types import SimpleNamespace

    from tools.delegate_tool_registry import _resume_spec

    contract = {"expected_files": ["calculator.py"]}
    child = SimpleNamespace(
        _delegate_resume={"goal": "Implement calculator", "route": object()},
        _delegate_verification=contract,
        session_id="child-session",
    )

    result = _resume_spec({"agent": child, "model": "test-model"})

    assert result["verification"] == contract

