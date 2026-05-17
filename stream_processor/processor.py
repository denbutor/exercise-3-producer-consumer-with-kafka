#!/usr/bin/env python3
import json
import os
import sys
from collections import Counter
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError


def _env_str(name: str, default: str) -> str:
    v = os.environ.get(name)
    return v if v is not None and v != "" else default


def main():
    bootstrap = _env_str("BOOTSTRAP_SERVERS", "localhost:9092")
    input_topic = _env_str("INPUT_TOPIC", "Topic2")

    # Топіки для результатів обчислень
    topic_avg_duration = "topic-avg-duration"
    topic_trip_count = "topic-trip-count"
    topic_popular_start = "topic-popular-start-station"
    topic_top3_stations = "topic-top3-stations"

    servers = [s.strip() for s in bootstrap.split(",") if s.strip()]

    # Зчитуємо повідомлення з Topic2
    consumer = KafkaConsumer(
        input_topic,
        bootstrap_servers=servers,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="streams-processor-group"
    )

    # Продюсер для відправки результатів агрегації назад у Kafka
    producer = KafkaProducer(
        bootstrap_servers=servers,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8")
    )

    # Сховище для агрегації в пам'яті (групування за датою)
    metrics_state = {}

    print(f"Stream processor started. Listening to {input_topic}...", flush=True)

    try:
        for message in consumer:
            event = message.value
            start_time = event.get("start_time")
            if not start_time:
                continue

            # Отримуємо дату (YYYY-MM-DD) з рядка "YYYY-MM-DD HH:MM:SS"
            date_key = start_time.split(" ")[0]

            if date_key not in metrics_state:
                metrics_state[date_key] = {
                    "total_duration": 0.0,
                    "count": 0,
                    "start_stations": Counter(),
                    "all_stations": Counter()
                }

            day_data = metrics_state[date_key]

            # а. Середня тривалість поїздки та b. Кількість поїздок
            duration = event.get("tripduration")
            if duration is not None:
                day_data["total_duration"] += float(duration)
            day_data["count"] += 1

            # c. Популярні початкові станції
            from_station = event.get("from_station_id")
            if from_station is not None:
                day_data["start_stations"][from_station] += 1
                day_data["all_stations"][from_station] += 1

            # d. Трійка лідерів (початок + кінець поїздки)
            to_station = event.get("to_station_id")
            if to_station is not None:
                day_data["all_stations"][to_station] += 1

            # Обчислення метрик
            avg_duration = day_data["total_duration"] / day_data["count"]
            total_trips = day_data["count"]
            most_popular_start = day_data["start_stations"].most_common(1)[0][0] if day_data["start_stations"] else None
            top_3_leaders = [station for station, _ in day_data["all_stations"].most_common(3)]

            # Відправка результатів у відповідні топіки
            producer.send(topic_avg_duration, key=date_key, value={"date": date_key, "avg_duration": avg_duration})
            producer.send(topic_trip_count, key=date_key, value={"date": date_key, "trip_count": total_trips})
            producer.send(topic_popular_start, key=date_key,
                          value={"date": date_key, "most_popular_start_station_id": most_popular_start})
            producer.send(topic_top3_stations, key=date_key, value={"date": date_key, "top_3_stations": top_3_leaders})

            producer.flush()

    except KeyboardInterrupt:
        print("Shutting down stream processor...", flush=True)
    except KafkaError as e:
        print(f"Kafka error occurred: {e}", file=sys.stderr)
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()