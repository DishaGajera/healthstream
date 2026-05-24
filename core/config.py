from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    APP_NAME: str = "HealthStream"

    # Kafka
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_CONSUMER_GROUP: str = "healthstream-workers"

    # Redis
    CELERY_BROKER_URL: str = "redis://localhost:6379/1"
    CELERY_RESULT_BACKEND: str = "redis://localhost:6379/2"

    # Database
    DATABASE_URL: str = "sqlite+aiosqlite:///./healthstream.db"

    class Config:
        env_file = ".env"

settings = Settings()