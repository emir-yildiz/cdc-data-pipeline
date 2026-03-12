from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql://cdc_user:cdc_password@localhost:5432/cdc_db"
    log_level: str = "INFO"
    app_port: int = 8001

    class Config:
        env_file = ".env"


settings = Settings()
