"""SQLite task dependency graph and scope-integrity tests."""

from __future__ import annotations

import pytest

from agent.orchestration.contracts import (
    DependencyCondition,
    DependencyPolicy,
    PrivacyClass,
    RiskClass,
    TaskContract,
    TaskDependency,
    compute_intent_fingerprint,
)


def _task(
    task_id: str, *, principal: str = "user-1", project: str | None = "project-1"
):
    intent = dict(
        principal_id=principal,
        objective=f"Work for {task_id}",
        project_ref=project,
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.LOW,
        requires_approval=False,
    )
    return TaskContract(
        task_id=task_id,
        principal_id=principal,
        idempotency_scope="module2-test",
        idempotency_key=task_id,
        objective=intent["objective"],
        payload_fingerprint=compute_intent_fingerprint(**intent),
        created_at=1_800_000_000.0,
        project_ref=project,
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.LOW,
        requires_approval=intent["requires_approval"],
    )


@pytest.fixture
def repo(backend, scope_a):
    store = backend.open(scope_a)
    store.ready()
    return store.orchestration, store


def _edge(task_id: str, prerequisite: str, **kwargs):
    return TaskDependency(
        task_id=task_id,
        depends_on_task_id=prerequisite,
        created_at=1_800_000_010.0,
        **kwargs,
    )


def test_dependency_edge_is_durable_idempotent_and_audited(repo):
    repository, _store = repo
    repository.create_task(_task("task-a"))
    repository.create_task(_task("task-b"))
    edge = _edge("task-b", "task-a")
    assert repository.add_dependency(edge) is True
    assert repository.add_dependency(edge) is False
    assert repository.dependencies("task-b") == (edge,)
    assert repository.dependants("task-a") == (edge,)


def test_dependency_edge_attributes_are_immutable(repo):
    repository, _store = repo
    repository.create_task(_task("task-a"))
    repository.create_task(_task("task-b"))
    repository.add_dependency(_edge("task-b", "task-a"))
    changed = _edge("task-b", "task-a", policy=DependencyPolicy.OPTIONAL)
    with pytest.raises(ValueError, match="different attributes"):
        repository.add_dependency(changed)


def test_dependency_graph_rejects_self_and_transitive_cycles(repo):
    repository, _store = repo
    for task_id in ("task-a", "task-b", "task-c"):
        repository.create_task(_task(task_id))
    with pytest.raises(ValueError, match="itself"):
        _edge("task-a", "task-a")
    repository.add_dependency(_edge("task-b", "task-a"))
    repository.add_dependency(_edge("task-c", "task-b"))
    with pytest.raises(ValueError, match="cycle"):
        repository.add_dependency(_edge("task-a", "task-c"))
    graph = repository.dependency_graph("task-a")
    assert {(item.task_id, item.depends_on_task_id) for item in graph} == {
        ("task-b", "task-a"),
        ("task-c", "task-b"),
    }


def test_dependency_requires_same_principal_and_project_scope(repo):
    repository, _store = repo
    repository.create_task(_task("task-a"))
    repository.create_task(_task("task-b", principal="other-user"))
    repository.create_task(_task("task-c", project="other-project"))
    with pytest.raises(ValueError, match="principal and project scope"):
        repository.add_dependency(_edge("task-b", "task-a"))
    with pytest.raises(ValueError, match="principal and project scope"):
        repository.add_dependency(_edge("task-c", "task-a"))


def test_dependency_conditions_and_optional_policy_are_preserved(repo):
    repository, _store = repo
    repository.create_task(_task("task-a"))
    repository.create_task(_task("task-b"))
    edge = _edge(
        "task-b",
        "task-a",
        condition=DependencyCondition.ACCEPTED,
        policy=DependencyPolicy.OPTIONAL,
    )
    repository.add_dependency(edge)
    assert repository.dependencies("task-b") == (edge,)
