from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    aws_region: str = "us-east-1"
    sns_topic_arn: str = ""
    sns_enabled: bool = False
    s3_output_uri: str = ""
    pipeline_run_date: str = "2025-05-15"
    max_null_rate: float = 0.05
    min_event_count: int = 1


def get_settings() -> Settings:
    return Settings()
