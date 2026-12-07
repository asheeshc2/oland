"""Runtime binding for the profile-scoped M2-D Gateway dispatcher."""

from types import SimpleNamespace

from agent.orchestration.contracts import WorkerProfileState
from gateway.run_runtime import _bind_profile_orchestration_dispatcher


class _Repository:
    def __init__(self, profile_version):
        self.profile_version = profile_version
        self.lookups = []

    def get_worker_profile_version(self, profile_id, version):
        self.lookups.append((profile_id, version))
        return self.profile_version


def _authority(state=WorkerProfileState.ENABLED):
    version = SimpleNamespace(version=1, profile=SimpleNamespace(state=state))
    repository = _Repository(version)
    authority = SimpleNamespace(persistence=SimpleNamespace(orchestration=repository))
    return authority, repository


def test_dispatcher_binds_only_to_frontendbackend_profile(monkeypatch):
    authority, repository = _authority()
    constructed = []

    class _Dispatcher:
        def __init__(self, authority_arg, **kwargs):
            constructed.append((authority_arg, kwargs))

    monkeypatch.setattr(
        "gateway.session_orchestration_dispatch.GatewayOrchestrationScheduler",
        _Dispatcher,
    )

    assert (
        _bind_profile_orchestration_dispatcher(authority, profile_name="documentation")
        is None
    )
    assert repository.lookups == []
    assert constructed == []
    assert not hasattr(authority, "orchestration_dispatcher")


def test_dispatcher_binds_enabled_registered_worker_profile(monkeypatch):
    authority, repository = _authority()
    constructed = []

    class _Dispatcher:
        def __init__(self, authority_arg, **kwargs):
            constructed.append((authority_arg, kwargs))

    monkeypatch.setattr(
        "gateway.session_orchestration_dispatch.GatewayOrchestrationScheduler",
        _Dispatcher,
    )

    dispatcher = _bind_profile_orchestration_dispatcher(
        authority, profile_name="frontendbackend"
    )

    assert isinstance(dispatcher, _Dispatcher)
    assert authority.orchestration_dispatcher is dispatcher
    assert repository.lookups == [("m2d-gateway-managed", 1)]
    assert constructed == [
        (
            authority,
            {"worker_profile_id": "m2d-gateway-managed", "enabled": True},
        )
    ]


def test_dispatcher_does_not_bind_disabled_worker_profile():
    authority, repository = _authority(WorkerProfileState.DISABLED)

    assert (
        _bind_profile_orchestration_dispatcher(
            authority, profile_name="frontendbackend"
        )
        is None
    )
    assert repository.lookups == [("m2d-gateway-managed", 1)]
    assert not hasattr(authority, "orchestration_dispatcher")


def test_dispatcher_does_not_bind_without_registered_profile():
    authority, repository = _authority()
    repository.profile_version = None

    assert (
        _bind_profile_orchestration_dispatcher(
            authority, profile_name="frontendbackend"
        )
        is None
    )
    assert repository.lookups == [("m2d-gateway-managed", 1)]
    assert not hasattr(authority, "orchestration_dispatcher")
