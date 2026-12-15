import os
from urllib.parse import quote

from dotenv import load_dotenv

load_dotenv()


def _require(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is required. Copy .env.example to .env and fill it in.")
    return value


BOT_TOKEN = _require('BOT_TOKEN')
ADMIN_USER_ID = int(os.getenv('ADMIN_USER_ID', '0'))

host = os.getenv('DB_HOST', 'localhost')
user = os.getenv('DB_USER', 'postgres')
port = os.getenv('DB_PORT', '5432')
password = _require('DB_PASSWORD')
db_name = os.getenv('DB_NAME', 'postgres')

# Full connection string for asyncpg; built from the parts above unless set explicitly.
DATABASE_URL = os.getenv('DATABASE_URL') or (
    f"postgresql://{quote(user)}:{quote(password)}@{host}:{port}/{db_name}"
)
