# Фінальний проєкт з Data Engineering

Streaming pipeline (Spark + MySQL + Kafka) та batch Data Lake (landing → bronze → silver → gold) з оркестрацією через Airflow.

## Підготовка

- Завантажити дані з FTP в корінь проєкту, поруч з docker-compose.yml

```bash
cp .env.dist .env
```

## Запуск

```bash
docker compose up -d --build
```

MySQL завантажує CSV при першому старті. Щоб перезавантажити дані з нуля: `docker compose down -v`.

## URLs

- Airflow: http://localhost:8080 (admin / admin)
- Spark UI: http://localhost:8081
- MySQL: `127.0.0.1:3307` (spark_user / spark_pass)

## Part 1: Streaming pipeline

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master "local[*]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,com.mysql:mysql-connector-j:8.0.33 \
  --py-files /opt/spark-apps/configs.py \
  /opt/spark-apps/streaming_pipeline.py
```

Джоб працює безперервно (streaming). Коли в консолі перестануть з'являтися нові батчі — всі дані оброблені, зупиняємо Ctrl+C.

Перевірка:

```bash
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic athlete_enriched_agg --from-beginning --max-messages 5

docker compose exec mysql mysql -uspark_user -pspark_pass olympic_dataset \
  -e "SELECT * FROM athlete_enriched_agg LIMIT 10;"
```

Скидання перед повторним запуском:

```bash
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic athlete_event_results
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic athlete_enriched_agg
docker compose exec mysql mysql -uspark_user -pspark_pass olympic_dataset -e "TRUNCATE TABLE athlete_enriched_agg;"
rm -rf data/checkpoints/
```

## Part 2: Batch Data Lake

В Airflow UI (http://localhost:8080): увімкнути DAG `final_project_batch_datalake`, натиснути Trigger DAG.

Результат — parquet файли в `data/` (landing → bronze → silver → gold).

## Скріншоти

В папці `screenshots/`.
