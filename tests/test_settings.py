"""Tests for StackSettings.

Each test passes every field it checks, None included, because StackSettings
fills a field that is not passed from the environment or a .env file.
"""

import pytest
from pydantic import ValidationError

from titiler.cmr.settings import StackSettings


def test_stack_settings_without_docker_cache() -> None:
    """A deploy without DOCKER_CACHE builds without a cache and needs no token."""
    settings = StackSettings(docker_cache=None, actions_runtime_token=None)

    assert settings.docker_cache is None


@pytest.mark.parametrize("token", [None, ""])
def test_stack_settings_gha_cache_requires_token(token: str | None) -> None:
    """DOCKER_CACHE=gha without a token fails, identifying the missing token.

    buildx skips a gha cache that has no token without an error, so without
    this check a deploy that lost the step exporting the token would build
    without the cache, as slowly as without DOCKER_CACHE, and pass.
    """
    with pytest.raises(ValidationError, match="needs ACTIONS_RUNTIME_TOKEN"):
        StackSettings(docker_cache="gha", actions_runtime_token=token)


def test_stack_settings_gha_cache_with_token() -> None:
    """DOCKER_CACHE=gha with a token passes, and the token stays out of the repr."""
    settings = StackSettings(docker_cache="gha", actions_runtime_token="tok-123")

    assert settings.docker_cache == "gha"
    assert "tok-123" not in repr(settings)


def test_stack_settings_stack_name_without_suffix() -> None:
    """Without a suffix, the stack name is the name and the stage."""
    settings = StackSettings(
        name="titiler-cmr", stage="dev", TITILER_CMR_STACK_SUFFIX=None
    )

    assert settings.stack_name == "titiler-cmr-dev"


def test_stack_settings_stack_name_with_suffix() -> None:
    """A suffix gives a stage more than one stack, such as one per pull request."""
    settings = StackSettings(
        name="titiler-cmr", stage="dev", TITILER_CMR_STACK_SUFFIX="pr-395"
    )

    assert settings.stack_name == "titiler-cmr-dev-pr-395"


@pytest.mark.parametrize("suffix", ["", "pr_395", "feat/branch", "pr 395"])
def test_stack_settings_stack_suffix_rejects_invalid(suffix: str) -> None:
    """A suffix holds only letters, digits and hyphens, as stack names must."""
    with pytest.raises(ValidationError, match="TITILER_CMR_STACK_SUFFIX"):
        StackSettings(TITILER_CMR_STACK_SUFFIX=suffix)


def test_stack_settings_stack_suffix_from_namespaced_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The suffix comes from TITILER_CMR_STACK_SUFFIX.

    veda-deploy writes every key of a secret that all its components share into
    the .env file, so a setting without the prefix could come from another
    component.
    """
    monkeypatch.setenv("TITILER_CMR_STACK_SUFFIX", "pr-395")
    monkeypatch.setenv("STACK_SUFFIX", "other")

    assert StackSettings(_env_file=None).stack_suffix == "pr-395"


def test_stack_settings_ignores_unprefixed_stack_suffix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """STACK_SUFFIX without the prefix leaves the stack name unchanged."""
    monkeypatch.delenv("TITILER_CMR_STACK_SUFFIX", raising=False)
    monkeypatch.setenv("STACK_SUFFIX", "other")

    assert StackSettings(_env_file=None).stack_suffix is None
