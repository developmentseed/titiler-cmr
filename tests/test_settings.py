"""Tests for StackSettings's Docker cache fields.

Each test passes both fields, None included, because StackSettings fills a field
that is not passed from the environment or a .env file.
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
