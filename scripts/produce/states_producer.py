"""
Публикует снапшоты OpenSky в Kafka, создано для развязки операций накопления
и обработки данных. Снапшоты копятся весь день и Airflow в 00:00 UTC запускает
DAG, что не влияет на накопление данных для следующего Dag Run.
"""

import json
import os
import signal
import sys
import time
from datetime import UTC, datetime

import requests
from confluent_kafka import KafkaException, Producer

sys.path.append("/opt/scripts")

from extract.opensky import BBOX, fetch_snapshot, make_session


def get_bbox() -> dict:
    """Возвращает зону наблюдения из окружения или BBOX по умолчанию.

    Returns:
        dict: Границы области наблюдения в градусах.
    """
    raw = os.getenv("OPENSKY_BBOX")
    return json.loads(raw) if raw else BBOX


TOPIC = os.getenv("KAFKA_TOPIC", "flight.states.raw")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "artemw9-kafka:9092")
# Анонимный клиент OpenSky получает 400 кредитов в сутки, наш bbox стоит
# 1 кредит за запрос. Интервал по умолчанию растягивает бюджет на сутки.
DAILY_CREDITS = int(os.getenv("OPENSKY_DAILY_CREDITS", "400"))
DEFAULT_INTERVAL_SEC = 86400 // DAILY_CREDITS
INTERVAL_SEC = int(os.getenv("PRODUCER_INTERVAL_SEC", str(DEFAULT_INTERVAL_SEC)))

running = True


def stop(signum, frame):
    """Запрашивает остановку цикла; после выхода main досылает буфер в Kafka.

    Args:
        signum (int): Номер полученного сигнала.
        frame: Кадр выполнения в момент сигнала; не используется.
    """
    global running
    running = False
    print("Получен сигнал остановки, завершаем после текущей итерации.")


def build_producer() -> Producer:
    """
    Создаёт клиент для отправки сообщений в Kafka.

    acks=all — лидер ждёт подтверждения от всех синхронных реплик.
    enable.idempotence — брокер отбрасывает повторы, возникшие при ретраях,
    поэтому ретраи не плодят дубликаты внутри сессии продюсера.

    Returns:
        Producer: Настроенный клиент Kafka.
    """
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 50,
            "compression.type": "lz4",
            "client.id": "artemw9-states-producer",
        }
    )


def delivery_report(error, message):
    """Выводит ошибку доставки сообщения, если она возникла.

    Args:
        error: Ошибка Kafka или None при успешной доставке.
        message: Сообщение, для которого получен результат доставки.
    """
    if error is not None:
        print(f"Сообщение не доставлено: {error}", file=sys.stderr)


def publish(producer: Producer, rows: list) -> int:
    """
    Кладёт снапшот в топик, по сообщению на борт.

    Ключ icao24 направляет точки одного борта в одну партицию.

    Args:
        producer (Producer): Клиент Kafka.
        rows (list): Данные бортов из одного снимка OpenSky.

    Returns:
        int: Число сообщений, переданных в буфер отправки, без подтверждения доставки.
    """
    published = 0
    for row in rows:
        icao24 = row.get("icao24")
        if not icao24:
            continue
        producer.produce(
            TOPIC,
            key=icao24.encode(),
            value=json.dumps(row, ensure_ascii=False).encode(),
            on_delivery=delivery_report,
        )
        published += 1

    producer.poll(0)
    return published


def main():
    """Опрашивает OpenSky и отправляет новые снимки в Kafka до сигнала остановки.

    Учитывает суточный бюджет запросов и пропускает повторные снимки.
    """
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    producer = build_producer()
    session = make_session()
    bbox = get_bbox()

    credits_used = 0
    credits_day = datetime.now(UTC).date()
    last_snapshot_ts = None

    print(
        f"Продюсер запущен: топик {TOPIC}, брокер {BOOTSTRAP}, "
        f"шаг {INTERVAL_SEC} с, бюджет {DAILY_CREDITS} кредитов в сутки."
    )
    print(f"Зона наблюдения: {bbox}")

    while running:
        today = datetime.now(UTC).date()
        if today != credits_day:
            credits_day = today
            credits_used = 0
            print("Новые сутки, счётчик кредитов обнулён.")

        if credits_used >= DAILY_CREDITS:
            print("Суточный бюджет кредитов исчерпан, ждём следующих суток.")
            time.sleep(60)
            continue

        try:
            snapshot_ts, rows = fetch_snapshot(session, bbox)
            credits_used += 1
        except requests.HTTPError as error:
            status = error.response.status_code if error.response is not None else None
            if status == 429:
                print("OpenSky вернул 429, ждём следующих суток.")
                credits_used = DAILY_CREDITS
                continue
            print(f"OpenSky HTTP {status}, запрос пропущен.", file=sys.stderr)
            time.sleep(INTERVAL_SEC)
            continue
        except requests.RequestException as error:
            print(f"Сетевая ошибка ({error}), запрос пропущен.", file=sys.stderr)
            time.sleep(INTERVAL_SEC)
            continue


        if last_snapshot_ts is not None and snapshot_ts <= last_snapshot_ts:
            print(f"Повторный снапшот {snapshot_ts} пропущен.")
            time.sleep(INTERVAL_SEC)
            continue

        try:
            published = publish(producer, rows)
            last_snapshot_ts = snapshot_ts
        except KafkaException as error:
            print(f"Kafka недоступна ({error}), снапшот потерян.", file=sys.stderr)
            time.sleep(INTERVAL_SEC)
            continue

        print(
            f"Снапшот {snapshot_ts}: опубликовано {published} бортов, "
            f"кредитов потрачено {credits_used}/{DAILY_CREDITS}."
        )
        time.sleep(INTERVAL_SEC)

    # flush дожидается, пока буфер уйдёт брокеру: иначе последние снапшоты
    # исчезли бы вместе с процессом.
    remaining = producer.flush(timeout=30)
    if remaining:
        print(f"Не доставлено сообщений: {remaining}", file=sys.stderr)
    print("Продюсер остановлен.")


if __name__ == "__main__":
    main()
