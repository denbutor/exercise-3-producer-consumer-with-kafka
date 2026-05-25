# #!/usr/bin/env python3
# import json
# import os
# import sys
# import time
# from collections import Counter
# from kafka import KafkaConsumer
# from trino.dbapi import connect
#
#
# def _env_str(name: str, default: str) -> str:
#     v = os.environ.get(name)
#     return v if v is not None and v != "" else default
#
#
# def get_trino_cursor():
#     """Безпечне підключення до Trino з очікуванням готовності."""
#     print("Connecting to Trino...", flush=True)
#     while True:
#         try:
#             conn = connect(
#                 host="trino",
#                 port=8080,
#                 user="admin",
#                 catalog="lakehouse",  # <-- ЗМІНЕНО НА LAKEHOUSE ЩОБ УНИКНУТИ БЛОКУВАННЯ ТРАНСАКЦІЙ
#                 schema="db"
#             )
#             return conn, conn.cursor()
#         except Exception as e:
#             print(f"Waiting for Trino... Error: {e}", flush=True)
#             time.sleep(5)
#
#
# def main():
#     bootstrap = _env_str("BOOTSTRAP_SERVERS", "localhost:9092")
#     input_topic = _env_str("INPUT_TOPIC", "Topic2")
#
#     servers = [s.strip() for s in bootstrap.split(",") if s.strip()]
#
#     # Налаштовуємо Consumer з таймаутом
#     consumer = KafkaConsumer(
#         input_topic,
#         bootstrap_servers=servers,
#         value_deserializer=lambda m: json.loads(m.decode("utf-8")),
#         auto_offset_reset="earliest",
#         group_id="streams-processor-group",
#         consumer_timeout_ms=10000  # Виходимо з циклу, якщо немає повідомлень 10 секунд
#     )
#
#     metrics_state = {}
#     print(f"Processor started. Listening to {input_topic}...", flush=True)
#
#     try:
#         for message in consumer:
#             event = message.value
#             start_time = event.get("start_time")
#             if not start_time:
#                 continue
#
#             date_key = start_time.split(" ")[0]
#
#             if date_key not in metrics_state:
#                 metrics_state[date_key] = {
#                     "total_duration": 0.0,
#                     "count": 0,
#                     "start_stations": Counter(),
#                     "all_stations": Counter()
#                 }
#
#             day_data = metrics_state[date_key]
#
#             # а. Середня тривалість поїздки та b. Кількість поїздок
#             duration = event.get("tripduration")
#             if duration is not None:
#                 day_data["total_duration"] += float(duration)
#             day_data["count"] += 1
#
#             # c. Популярні початкові станції
#             from_station = event.get("from_station_id")
#             if from_station is not None:
#                 day_data["start_stations"][from_station] += 1
#                 day_data["all_stations"][from_station] += 1
#
#             # d. Трійка лідерів (початок + кінець поїздки)
#             to_station = event.get("to_station_id")
#             if to_station is not None:
#                 day_data["all_stations"][to_station] += 1
#
#     except Exception as e:
#         print(f"Error during streaming: {e}", file=sys.stderr)
#     finally:
#         consumer.close()
#
#     if not metrics_state:
#         print("No metrics computed. Exiting.")
#         return
#
#     print("Streaming finished. Connecting to Trino to save data...", flush=True)
#     conn, trino_cursor = get_trino_cursor()
#
#     print("Writing aggregated results to Apache Iceberg table...", flush=True)
#     for date_key, day_data in metrics_state.items():
#         avg_duration = day_data["total_duration"] / day_data["count"]
#         total_trips = day_data["count"]
#
#         if day_data["start_stations"]:
#             most_popular_start = int(day_data["start_stations"].most_common(1)[0][0])
#         else:
#             most_popular_start = None
#
#         top_3 = [int(station) for station, _ in day_data["all_stations"].most_common(3)]
#
#         # Використовуємо безпечні параметризовані запити (?, ?, ?), які ідеально працюють з типами ARRAY в Trino
#         query = """
#         INSERT INTO processed_metrics (date_key, avg_duration, trip_count, popular_start_station, top_3_stations)
#         VALUES (?, ?, ?, ?, ?)
#         """
#         try:
#             trino_cursor.execute(query, [date_key, avg_duration, total_trips, most_popular_start, top_3])
#             print(f"Successfully saved metrics for date: {date_key}", flush=True)
#         except Exception as e:
#             print(f"Failed to insert row for {date_key}: {e}", file=sys.stderr)
#
#     trino_cursor.close()
#     conn.close()
#     print("All data successfully saved to Data Lakehouse!", flush=True)
#
#
# if __name__ == "__main__":
#     main()


#!/usr/bin/env python3
import json
import os
import sys
import time
from collections import Counter
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from trino.dbapi import connect


def _env_str(name: str, default: str) -> str:
    v = os.environ.get(name)
    return v if v is not None and v != "" else default


def get_trino_cursor():
    """Безпечне підключення до Trino з очікуванням готовності сервісу."""
    print("Connecting to Trino...", flush=True)
    while True:
        try:
            conn = connect(
                host="trino",
                port=8080,
                user="admin",
                catalog="iceberg",
                schema="db"
            )
            return conn.cursor()
        except Exception:
            time.sleep(5)


def main():
    bootstrap = _env_str("BOOTSTRAP_SERVERS", "localhost:9092")
    input_topic = _env_str("INPUT_TOPIC", "Topic2")

    servers = [s.strip() for s in bootstrap.split(",") if s.strip()]

    consumer = KafkaConsumer(
        input_topic,
        bootstrap_servers=servers,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="streams-processor-group"
    )

    metrics_state = {}

    # Ініціалізація підключення до Trino
    trino_cursor = get_trino_cursor()

    print(f"Processor with Lakehouse storage started. Listening to {input_topic}...", flush=True)

    try:
        for message in consumer:
            event = message.value
            start_time = event.get("start_time")
            if not start_time:
                continue

            date_key = start_time.split(" ")[0]

            if date_key not in metrics_state:
                metrics_state[date_key] = {
                    "total_duration": 0.0,
                    "count": 0,
                    "start_stations": Counter(),
                    "all_stations": Counter()
                }

            day_data = metrics_state[date_key]

            duration = event.get("tripduration")
            if duration is not None:
                day_data["total_duration"] += float(duration)
            day_data["count"] += 1

            from_station = event.get("from_station_id")
            if from_station is not None:
                day_data["start_stations"][from_station] += 1
                day_data["all_stations"][from_station] += 1

            to_station = event.get("to_station_id")
            if to_station is not None:
                day_data["all_stations"][to_station] += 1

            # Розрахунок поточних агрегацій
            avg_duration = day_data["total_duration"] / day_data["count"]
            total_trips = day_data["count"]
            most_popular_start = day_data["start_stations"].most_common(1)[0][0] if day_data["start_stations"] else None
            top_3 = [station for station, _ in day_data["all_stations"].most_common(3)]

            # Запис обчислених даних безпосередньо в таблицю озерного сховища Iceberg через Trino
            try:
                # Зберігаємо всі метрики дня в єдину аналітичну таблицю
                query = """
                INSERT INTO processed_metrics (date_key, avg_duration, trip_count, popular_start_station, top_3_stations)
                VALUES ('{}', {}, {}, {}, ARRAY[{}])
                """.format(
                    date_key,
                    avg_duration,
                    total_trips,
                    most_popular_start if most_popular_start else 'NULL',
                    ",".join(map(str, top_3))
                )
                trino_cursor.execute(query)
            except Exception as e:
                # Помилки ігноруються, якщо таблиці в Trino ще не створені на етапі запуску
                pass

    except KeyboardInterrupt:
        print("Shutting down...", flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()