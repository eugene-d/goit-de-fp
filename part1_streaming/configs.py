import os

MYSQL_HOST = os.environ.get("MYSQL_HOST", "mysql")
MYSQL_PORT = os.environ.get("MYSQL_PORT", "3306")
MYSQL_DATABASE = os.environ.get("MYSQL_DATABASE", "olympic_dataset")
MYSQL_USER = os.environ["MYSQL_USER"]
MYSQL_PASSWORD = os.environ["MYSQL_PASSWORD"]

JDBC_URL = (
    f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"
    f"?useSSL=false&allowPublicKeyRetrieval=true&characterEncoding=UTF-8"
)
JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"
JDBC_PROPS = {"user": MYSQL_USER, "password": MYSQL_PASSWORD, "driver": JDBC_DRIVER}

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INPUT_TOPIC = os.environ.get("KAFKA_INPUT_TOPIC", "athlete_event_results")
OUTPUT_TOPIC = os.environ.get("KAFKA_OUTPUT_TOPIC", "athlete_enriched_agg")
OUTPUT_TABLE = os.environ.get("MYSQL_OUTPUT_TABLE", "athlete_enriched_agg")

DATA_DIR = os.environ.get("DATA_DIR", "/opt/data")
CHECKPOINT_DIR = os.path.join(DATA_DIR, "checkpoints", "streaming_pipeline")
