"""Opt-in static provenance preserves the legacy capability and metadata contracts."""

from copy import deepcopy
from dataclasses import FrozenInstanceError, asdict, astuple, fields
from unittest.mock import Mock

import pytest

import providers
from agent import models_dev as md
# Initialize the CLI catalog before the fixture replaces provider discovery.
from hermes_cli import models as cli_models
from providers.base import ProviderProfile


@pytest.fixture
def metadata(monkeypatch):
    catalog, declarations = {}, {}
    profile = ProviderProfile(
        name="fixture-provider", aliases=("fixture-alias",),
        models_dev_id="fixture-catalog", model_capabilities=declarations,
    )
    monkeypatch.setattr(providers, "list_providers", lambda: [profile])
    monkeypatch.setattr(providers, "get_provider_profile", lambda name: (
        profile if name in (profile.name, *profile.aliases) else None
    ))
    monkeypatch.setattr(md, "_MODELS_DEV_TO_PROVIDER", None)
    monkeypatch.setattr(md, "_OVERRIDE_WARNED_KEYS", set())
    monkeypatch.setattr(md, "_models_dev_cache", {
        "fixture-catalog": {"models": catalog}, "openrouter": {"models": catalog},
    })
    return catalog, declarations


def lookup(model="sample", *, provider="fixture-provider", config=None):
    config = {} if config is None else config
    result = md.get_model_capabilities_with_evidence(provider, model, config=config)
    assert result is not None
    capabilities, evidence = result
    assert capabilities == md.get_model_capabilities(provider, model, config=config)
    assert isinstance(evidence, tuple)
    assert tuple(record.field for record in evidence) == tuple(f.name for f in fields(md.ModelCapabilities))
    return capabilities, {record.field: record for record in evidence}


def test_per_field_precedence_preserves_values_and_serialization(metadata):
    catalog, declarations = metadata
    catalog["sample"] = {
        "tool_call": True, "reasoning": True, "family": "fixture-family",
        "limit": {"context": 32000, "output": 4000},
        "modalities": {"input": ["text", "image"]},
    }
    declarations["sample"] = {"supports_vision": False, "context_window": 64000}
    config = {"model_overrides": {"fixture-provider": {"sample": {"context_window": 64000}}}}
    original = deepcopy((catalog, declarations, config))
    caps, evidence = lookup(config=config)
    expected = md.ModelCapabilities(True, False, True, 64000, 4000, "fixture-family")
    assert caps == expected
    assert astuple(caps) == (True, False, True, 64000, 4000, "fixture-family")
    assert asdict(caps) == {
        "supports_tools": True, "supports_vision": False, "supports_reasoning": True,
        "context_window": 64000, "max_output_tokens": 4000, "model_family": "fixture-family",
    }
    assert evidence["context_window"] == md.CapabilityEvidence(
        "context_window", "user_override", "model_overrides", "unverified_static",
    )
    assert evidence["supports_vision"] == md.CapabilityEvidence(
        "supports_vision", "provider_declared", "provider_profile", "unverified_static",
    )
    for field in ("supports_tools", "supports_reasoning", "max_output_tokens", "model_family"):
        assert evidence[field] == md.CapabilityEvidence(
            field, "model_declared", "models_dev_catalog", "unverified_static",
        )
    info = md.get_model_info("fixture-provider", "sample", config=config)
    expected_info = md.ModelInfo(
        "sample", "sample", "fixture-family", "fixture-catalog",
        reasoning=True, tool_call=True, input_modalities=("text",),
        context_window=64000, max_output=4000,
    )
    assert info == expected_info
    assert asdict(info) == asdict(expected_info)
    assert (catalog, declarations, config) == original


def test_builtin_metadata_is_distinct_from_missing_field_defaults(metadata, monkeypatch):
    catalog, _ = metadata
    monkeypatch.setitem(md._BUILTIN_MODEL_METADATA, ("fixture-catalog", "sample"), {
        "tool_call": False, "limit": {"context": 12000},
    })
    caps, evidence = lookup()
    assert caps == md.ModelCapabilities(False, False, False, 12000, None, "")
    assert evidence["supports_tools"] == md.CapabilityEvidence(
        "supports_tools", "builtin_declared", "builtin_metadata", "unverified_static",
    )
    assert evidence["context_window"].origin == "builtin_metadata"
    assert evidence["supports_vision"] == md.CapabilityEvidence(
        "supports_vision", "legacy_default", "field_default", "assumed",
    )
    assert evidence["max_output_tokens"].verification_status == "unknown"
    assert evidence["model_family"].verification_status == "unknown"
    catalog["sample"] = {"tool_call": True}
    caps, evidence = lookup()
    assert caps.context_window == 200000
    assert evidence["supports_tools"].origin == "models_dev_catalog"
    assert evidence["context_window"].origin == "field_default"


@pytest.mark.parametrize("provider", ["fixture-provider", "fixture-alias"])
def test_partial_provider_declaration_preserves_unknowns_and_aliases(metadata, provider):
    _, declarations = metadata
    declarations["sample"] = {"context_window": 48000}
    caps, evidence = lookup(provider=provider)
    assert caps == md.ModelCapabilities(True, None, None, 48000, None, "")
    assert evidence["context_window"].origin == "provider_profile"
    assert evidence["supports_tools"] == md.CapabilityEvidence(
        "supports_tools", "legacy_default", "unknown_model_default", "assumed",
    )
    for field in ("supports_vision", "supports_reasoning", "max_output_tokens", "model_family"):
        assert evidence[field].verification_status == "unknown"
    declarations["sample"]["supports_reasoning"] = False
    caps, evidence = lookup(provider=provider)
    assert caps.supports_reasoning is False
    assert evidence["supports_reasoning"].verification_status == "unverified_static"


@pytest.mark.parametrize("kind,context,origin", [
    ("global", 10000, "model_overrides"),
    ("provider", 20000, "model_overrides"),
    ("explicit_empty", 200000, "unknown_model_default"),
    ("catalog", 30000, "models_dev_catalog"),
    ("declaration", 40000, "provider_profile"),
])
def test_fill_gap_defaults_and_explicit_empty_override(metadata, kind, context, origin):
    catalog, declarations = metadata
    overrides = {"_default": {"context_window": 10000}, "fixture-provider": {}}
    if kind != "global":
        overrides["fixture-provider"]["_default"] = {"context_window": 20000}
    if kind == "explicit_empty":
        overrides["fixture-provider"]["sample"] = {}
    if kind == "catalog":
        catalog["sample"] = {"limit": {"context": 30000}}
    if kind == "declaration":
        declarations["sample"] = {"context_window": 40000}
    caps, evidence = lookup(config={"model_overrides": overrides})
    assert caps.context_window == context
    assert evidence["context_window"].origin == origin


@pytest.mark.parametrize("invalid", [None, 0, -1, "invalid", []])
def test_ignored_override_does_not_claim_catalog_value(metadata, invalid):
    catalog, _ = metadata
    catalog["sample"] = {"limit": {"context": 32000, "output": 4000}}
    config = {"model_overrides": {"fixture-provider": {"sample": {
        "context_window": invalid, "max_output_tokens": 9999,
    }}}}
    caps, evidence = lookup(config=config)
    assert (caps.context_window, caps.max_output_tokens) == (32000, 4000)
    for field in ("context_window", "max_output_tokens"):
        assert evidence[field].origin == "models_dev_catalog"


@pytest.mark.parametrize("limit", [None, 0, -1, "invalid"])
def test_unusable_catalog_limits_get_default_provenance(metadata, limit):
    catalog, _ = metadata
    catalog["sample"] = {"limit": {"context": limit, "output": limit}}
    caps, evidence = lookup()
    assert (caps.context_window, caps.max_output_tokens) == (200000, None)
    assert evidence["context_window"] == md.CapabilityEvidence(
        "context_window", "legacy_default", "field_default", "assumed",
    )
    assert evidence["max_output_tokens"] == md.CapabilityEvidence(
        "max_output_tokens", "legacy_default", "field_default", "unknown",
    )


@pytest.mark.parametrize("raw,vision,origin", [
    ({"attachment": True, "modalities": {"input": []}}, False, "models_dev_catalog"),
    ({"attachment": True, "modalities": {"input": None}}, True, "models_dev_catalog"),
    ({"modalities": {"input": None}}, False, "field_default"),
])
def test_vision_provenance_follows_existing_modalities_preference(metadata, raw, vision, origin):
    catalog, _ = metadata
    catalog["sample"] = raw
    caps, evidence = lookup()
    assert caps.supports_vision is vision
    assert evidence["supports_vision"].origin == origin


@pytest.mark.parametrize("override_provider", ["fixture-provider", "fixture-catalog"])
def test_override_provider_alias_and_model_case_matching(metadata, override_provider):
    catalog, _ = metadata
    catalog["sample"] = {"tool_call": True}
    config = {"model_overrides": {override_provider: {"SAMPLE": {"supports_tools": False}}}}
    caps, evidence = lookup(config=config)
    assert caps.supports_tools is False
    assert evidence["supports_tools"].origin == "model_overrides"
    config["model_overrides"][override_provider]["SAMPLE"].clear()
    catalog["sample"].clear()
    assert caps.supports_tools is False
    assert evidence["supports_tools"].source == "user_override"


@pytest.mark.parametrize("provider,requested,catalog_id", [
    ("fixture-provider", "SAMPLE", "sample"),
    ("fixture-provider", "sample", "sample:cloud"),
    ("openrouter", "sample:nitro", "sample"),
    ("custom:private", "sample:q4", "sample:q4"),
])
def test_existing_catalog_matching_and_custom_provider_aliases(metadata, provider, requested, catalog_id):
    catalog, _ = metadata
    catalog[catalog_id] = {"tool_call": True, "limit": {"context": 64000}}
    config = {"providers": {"private": {"catalog_provider": "fixture-provider"}}}
    caps, evidence = lookup(requested, provider=provider, config=config)
    assert caps.context_window == 64000
    assert evidence["context_window"].origin == "models_dev_catalog"


@pytest.mark.parametrize("provider,model", [
    ("fixture-provider", "sample"), ("fixture-provider", "base:q4"), ("openrouter", "base:free"),
])
def test_unresolved_models_remain_none(metadata, provider, model):
    catalog, _ = metadata
    catalog["base"] = {"tool_call": True}
    assert md.get_model_capabilities(provider, model, config={}) is None
    assert md.get_model_capabilities_with_evidence(provider, model, config={}) is None


@pytest.mark.parametrize("provider", ["opencode-go", "opencode-go-bridge"])
def test_vision_name_heuristic_is_assumed_not_declared(metadata, provider):
    assert cli_models.opencode_provider_family(provider) is not None
    caps, evidence = lookup("sample-vision-exp", provider=provider)
    assert caps.supports_vision is True
    assert evidence["supports_vision"] == md.CapabilityEvidence(
        "supports_vision", "legacy_default", "model_id_heuristic", "assumed",
    )
    assert evidence["context_window"].origin == "unknown_model_default"
    assert evidence["supports_reasoning"].verification_status == "unknown"


def test_combined_lookup_resolves_once_and_detaches_immutable_evidence(metadata, monkeypatch):
    declaration = {"context_window": 64000}
    resolver = Mock(side_effect=[declaration, {"context_window": 96000}])
    monkeypatch.setattr(md, "_provider_model_capabilities", resolver)
    caps, records = md.get_model_capabilities_with_evidence("fixture-provider", "sample", config={})
    assert caps.context_window == 64000
    resolver.assert_called_once_with("fixture-provider", "sample")
    record = next(record for record in records if record.field == "context_window")
    assert record.origin == "provider_profile"
    with pytest.raises(FrozenInstanceError):
        record.origin = "field_default"
    with pytest.raises(TypeError):
        records[0] = record
    declaration.clear()
    assert caps.context_window == 64000
    caps.context_window = 1
    assert record == md.CapabilityEvidence(
        "context_window", "provider_declared", "provider_profile", "unverified_static",
    )


@pytest.mark.parametrize("lookup_name", ["get_model_capabilities", "get_model_capabilities_with_evidence"])
def test_network_disabled_lookup_retains_corrupt_cache_recovery(metadata, monkeypatch, tmp_path, lookup_name):
    cache, etag = tmp_path / "catalog.json", tmp_path / "catalog.etag"
    cache.write_text("not json", encoding="utf-8")
    etag.write_text("stale-etag", encoding="utf-8")
    monkeypatch.setattr(md, "_models_dev_cache", {})
    monkeypatch.setattr(md, "_get_cache_path", lambda: cache)
    monkeypatch.setattr(md, "_get_etag_path", lambda: etag)
    network = Mock(side_effect=AssertionError("Unexpected catalog fetch"))
    refresh = Mock(side_effect=AssertionError("Unexpected background refresh"))
    monkeypatch.setattr(md, "_fetch_models_dev_from_network", network)
    monkeypatch.setattr(md, "_start_background_refresh_models_dev", refresh)
    assert getattr(md, lookup_name)("fixture-provider", "sample", allow_network=False, config={}) is None
    assert not cache.exists() and not etag.exists()
    assert cache.with_suffix(".json.corrupt").read_text(encoding="utf-8") == "not json"
    network.assert_not_called()
    refresh.assert_not_called()
