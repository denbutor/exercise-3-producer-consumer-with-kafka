#!/usr/bin/env python3
import csv
import json
import os
import sys
from typing import Any, Dict, Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError


def _env_str(name: str, default: str) -> str:
    """Отримання рядкового значення з перемінних оточень."""
    v = os.environ.get(name)
    return v if v is not None and v != "" else default


def _env_int(name: str) -> Optional[int]:
    """Отримання цілого числа з перемінних оточень."""
    raw = os.environ.get(name, "").strip()
    if not raw or raw == "0":
        return None
    return int(raw)


def row_to_event(row: Dict[str, str]) -> Dict[str, Any]:
    """Перетворення рядка CSV у формат JSON з валідацією типів даних."""
    event: Dict[str, Any] = dict(row)

    # Обробка тривалості поїздки (float)
    td = (row.get("tripduration") or "").strip().replace(",", "")
    if td:
        try:
            event["tripduration"] = float(td)
        except ValueError:
            pass

    # Перетворення ідентифікаторів та року народження на int або None
    for key in ("bikeid", "from_station_id", "to_station_id", "birthyear"):
        val = (row.get(key) or "").strip()
        if val == "":
            event[key] = None
        else:
            try:
                event[key] = int(val)
            except ValueError:
                event[key] = val
    return event


def main() -> int:
    # Налаштування шляхів та параметрів підключення до Kafka
    csv_path = _env_str("CSV_PATH",
                        "C:/Users/Emin/PycharmProject/exercise-3-producer-consumer-with-kafka/Divvy_Trips_2019_Q4.csv")
    bootstrap = _env_str("BOOTSTRAP_SERVERS", "localhost:9092")
    topic1 = _env_str("TOPIC1", "Topic1")
    topic2 = _env_str("TOPIC2", "Topic2")
    max_rows = _env_int("MAX_ROWS")

    # Ініціалізація Kafka продюсера з серіалізацією ключів та значень
    servers = [s.strip() for s in bootstrap.split(",") if s.strip()]
    producer = KafkaProducer(
        bootstrap_servers=servers,
        # Перетворення Python-словника в байтову чергу JSON
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
        acks="all",  # Очікування підтвердження від усіх реплік
        retries=5,  # Кількість спроб повторної відправки при помилці
    )

    sent = 0
    try:
        # Відкриття CSV файлу та ітерація по рядках
        with open(csv_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if max_rows is not None and sent >= max_rows:
                    break

                # Формування об'єкта події та ключа (trip_id)
                event = row_to_event(row)
                trip_id = str(event.get("trip_id", "")).strip()
                kafka_key = trip_id if trip_id else None

                # Відправка повідомлення в обидва топіки одночасно
                f1 = producer.send(topic1, key=kafka_key, value=event)
                f2 = producer.send(topic2, key=kafka_key, value=event)

                # Очікування завершення відправки (синхронний режим)
                f1.get(timeout=60)
                f2.get(timeout=60)

                sent += 1
                if sent % 1000 == 0:
                    print(f"Published {sent} records to {topic1} and {topic2}", flush=True)

    except OSError as e:
        print(f"Cannot read CSV: {e}", file=sys.stderr)
        return 1
    except KafkaError as e:
        print(f"Kafka error: {e}", file=sys.stderr)
        return 1
    finally:
        # Очищення буфера та закриття з'єднання
        producer.flush()
        producer.close()

    print(f"Done. Total records: {sent} -> {topic1}, {topic2}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())