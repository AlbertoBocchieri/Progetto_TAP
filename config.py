import os

from dotenv import load_dotenv


load_dotenv()


KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "torrent-topic")
ES_HOST = os.getenv("ES_HOST", "http://localhost:9200")
INDEX_NAME = os.getenv("ES_INDEX_NAME", "torrent_data")
USER_FEEDBACK_INDEX = os.getenv("USER_FEEDBACK_INDEX", "user_feedback")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
TMDB_API_KEY = os.getenv("TMDB_API_KEY", "")

QBITTORRENT_HOST = os.getenv("QBITTORRENT_HOST", "localhost")
QBITTORRENT_PORT = int(os.getenv("QBITTORRENT_PORT", "8080"))
QBITTORRENT_USERNAME = os.getenv("QBITTORRENT_USERNAME", "")
QBITTORRENT_PASSWORD = os.getenv("QBITTORRENT_PASSWORD", "")


def require_env(value, name, component):
    if value:
        return value
    raise RuntimeError(f"{component} richiede la variabile d'ambiente {name}.")
