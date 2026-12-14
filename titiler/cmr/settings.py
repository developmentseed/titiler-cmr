"""API settings."""

from typing import Literal, Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from typing_extensions import Annotated


class EarthdataSettings(BaseSettings):
    """Earthdata Settings"""

    model_config = SettingsConfigDict(
        env_prefix="TITILER_CMR_EARTHDATA_",
        env_file=".env",
        extra="ignore",
    )

    username: str
    password: str
    s3_direct_access: bool = False


class ApiSettings(BaseSettings):
    """API settings"""

    name: str = "titiler-cmr"
    cors_origins: str = "*"
    cachecontrol: str = "public, max-age=3600"
    root_path: str = ""
    time_series_max_requests: int = 995
    time_series_max_image_size: float = 5.625e7
    time_series_statistics_max_total_size: float = 1.5e10
    time_series_image_max_total_size: float = 1e8
    telemetry_enabled: bool = False
    debug: bool = False
    cmr_timeout: float = 20.0
    client_id: str | None = None
    aws_request_payer: str | None = None

    model_config = {
        "env_prefix": "TITILER_CMR_",
        "env_file": ".env",
        "extra": "ignore",
    }

    @field_validator("cors_origins")
    def parse_cors_origin(cls, v):
        """Parse CORS origins."""
        return [origin.strip() for origin in v.split(",")]


class CacheSettings(BaseSettings):
    """Cache settings"""

    # TTL of the cache in seconds
    ttl: int = 300

    # Maximum size of the cache in Number of element
    maxsize: int = 512

    # Whether or not caching is enabled
    disable: bool = False

    model_config = {
        "env_prefix": "TITILER_CMR_CACHE_",
        "env_file": ".env",
        "extra": "ignore",
    }

    @model_validator(mode="after")
    def check_enable(self):
        """Check if cache is disabled."""
        if self.disable:
            self.ttl = 0
            self.maxsize = 0

        return self


class RetrySettings(BaseSettings):
    """Retry settings"""

    retry: Annotated[int, Field(ge=0)] = 3
    delay: Annotated[float, Field(ge=0.0)] = 0.0

    model_config = {
        "env_prefix": "TITILER_CMR_",
        "env_file": ".env",
        "extra": "ignore",
    }


class StackSettings(BaseSettings):
    """CDK stack and application deployment settings."""

    name: str = "titiler-cmr"
    stage: str = "production"
    # Gives a stage more than one stack, such as one per pull request in dev.
    # The prefixed name keeps another component's STACK_SUFFIX in a shared
    # .env file from renaming this stack.
    stack_suffix: str | None = Field(
        None,
        pattern=r"^[A-Za-z0-9-]+$",
        validation_alias="TITILER_CMR_STACK_SUFFIX",
    )

    owner: str | None = None
    client: str | None = None
    project: str | None = None

    timeout: int = 30
    memory: int = 10240

    # The maximum of concurrent executions to reserve for the function.
    # Default: - No specific limit - account limit.
    max_concurrent: int | None = None
    alarm_email: str | None = None
    veda_custom_host: str | None = None

    bootstrap_qualifier: str | None = Field(
        None,
        description="Custom bootstrap qualifier override if not using a default installation of AWS CDK Toolkit to synthesize app.",
    )

    permissions_boundary_policy_name: str | None = Field(
        None,
        description="Name of IAM policy to define stack permissions boundary",
    )

    # Docker's layer cache for the Lambda image build, read and written by
    # buildx: "gha" for the GitHub Actions cache. Unset, the build uses no cache.
    docker_cache: Literal["gha"] | None = None
    # The token that buildx reaches the GitHub Actions cache with.
    actions_runtime_token: SecretStr | None = None

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    @property
    def stack_name(self) -> str:
        """The CloudFormation stack name: name, stage and, if set, the suffix."""
        parts = [self.name, self.stage, self.stack_suffix]
        return "-".join(part for part in parts if part)

    @model_validator(mode="after")
    def check_docker_cache_token(self) -> Self:
        """Fail when the GitHub Actions cache is on without the token to reach it.

        Without the token, buildx skips the cache without an error, so the deploy
        would pass but run as slowly as one without the cache.

        It checks only the token, because the workflow step that exports the token
        exports the cache's URLs with it.
        """
        token = self.actions_runtime_token

        if self.docker_cache == "gha" and not (token and token.get_secret_value()):
            raise ValueError(
                "DOCKER_CACHE='gha' needs ACTIONS_RUNTIME_TOKEN, which GitHub gives "
                "only to actions, so a workflow step must export it before the deploy"
            )

        return self
