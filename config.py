import os
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    DATABASE_URL: str = "sqlite+aiosqlite:///./crawler.db"
    
    REDIS_URL: str = ""
    
    GEMINI_API_KEY: str = ""
    
    DEFAULT_CRAWL_DELAY: float = 1.0
    MAX_CRAWL_DEPTH: int = 3
    CRAWL_USER_AGENT: str = "AntigravityCrawler/1.0 (+https://github.com/google/distributed-crawler)"
    
    FORCE_STANDALONE: bool = False

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

    @property
    def is_standalone(self) -> bool:
        if self.FORCE_STANDALONE:
            return True
        return not bool(self.REDIS_URL)

settings = Settings()