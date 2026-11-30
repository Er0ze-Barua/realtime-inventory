from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    database_url: str = "postgresql://inv_user:inv_password@127.0.0.1:5433/inventory_db"
    db_pool_min: int = 2
    db_pool_max: int = 10
    jwt_secret: str = "dev-secret-change-in-prod"
    jwt_expire_minutes: int = 60
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    redis_url: str = "redis://localhost:6379/0"


settings = Settings()