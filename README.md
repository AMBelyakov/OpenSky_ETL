# Flight Tracking ETL

Инкрементальный ETL-пайплайн: собирает реальные ADS-B треки воздушных судов из
[OpenSky Network](https://opensky-network.org/), считает по ним телеметрию и
раскладывает в аналитическое хранилище.

## Дашборд

![Дашборд «Воздушный трафик»](docs/dashboard.png)

Витрина в Metabase поверх ClickHouse: KPI прогона, карта позиций бортов,
распределение фаз полёта, трафик по минутным окнам, разрезы по странам
приписки и наземным станциям. Отдельным блоком: контроль качества: борта,
у которых ADS-B отдал признак «на земле» при высоте в километры.

## Стек

- **Docker Compose**: инфраструктура
- **Airflow 2.10.5** (CeleryExecutor): оркестрация
- **Apache Kafka** (KRaft): транспорт снапшотов между сбором и обработкой
- **Apache Spark** (local\[\*\], через `SparkSubmitOperator`): трансформация и DQ
- **PostgreSQL**: метаданные Airflow + измерения DWH (SCD1 / SCD2)
- **ClickHouse**: таблица фактов, словари и витрины
- **MinIO**: S3-совместимое хранилище
- **Metabase**: визуализация
- **Redis**: брокер Celery

## Пайплайн `flight_pipeline`

```
states-producer ──> Kafka: flight.states.raw ──┐
                                               ▼
extract_stations ──> convert_to_parquet ──> spark_transform_data ──> upload_curated_to_s3 ──> telegram
```

Сбор вынесен из пайплайна: **`states-producer`**: отдельный сервис, который
опрашивает `/states/all` и кладёт каждый срез в Kafka. Airflow его не запускает
и не ждёт.

1. **`extract_stations`**: тянет `airports.csv` из OurAirports, оставляет крупные
   и средние аэропорты внутри bbox → `stations.csv`.
2. **`convert_to_parquet`**: CSV → Parquet в партицию `date={{ ds }}`.
3. **`spark_transform_data`**: читает весь свой интервал Airflow из топика, дальше Source DQ →
   очистка → расчёт телеметрии → поиск ближайшей станции → Target DQ → запись
   в Postgres, ClickHouse и Parquet.
4. **`upload_curated_to_s3`**: выгрузка в MinIO готового к анализу слоя
   (curated): очищенные и обогащённые данные, в отличие от сырых снапшотов.
5. **Telegram**: алерт об успехе или падении.

### Kafka

`states-producer` опрашивает OpenSky в течение суток и отправляет данные
каждого борта отдельным сообщением в топик `flight.states.raw`.
Kafka хранит сообщения семь дней. Сбор продолжается независимо от Airflow.

Airflow запускает обработку ежедневно в 00:00 UTC. Spark читает из Kafka
данные за предыдущие сутки.
Если producer не работал, данные за время простоя не попадут в Kafka.

Топик разделён на три партиции, которые можно читать параллельно.
Три выбраны как небольшое число для учебного стенда. Producer вычисляет хеш кода борта `icao24` и по нему
выбирает партицию. Пока число партиций не меняется, сообщения одного борта
попадают в одну партицию и сохраняют порядок записи.
Producer пропускает повторные снимки по `snapshot_ts`, а `enable.idempotence`
защищает от дубликатов при повторной отправке сообщений внутри сессии producer.

Сбор вынесен из DAG, поэтому прогон обрабатывает уже накопленные данные.

### Что считает трансформация

- **ECEF** (`x/y/z`) из geodetic по эллипсоиду WGS-84.
- **Число Маха**: через скорость звука по модели стандартной атмосферы (ISA).
- **Ближайшая станция**: broadcast-джойн точек со справочником станций и ранжирование
  по ECEF-расстоянию.
- **Фаза полёта**: `ground` / `climb` / `cruise` / `descent` по `on_ground` и
  `vertical_rate` (порог 2.5 м/с гасит шум ADS-B на эшелоне).

### Модель данных

**Postgres: измерения**

- `dim_flight`: борта, SCD1, ключ `icao24`
- `dim_station`: наземные станции, SCD2 с историей изменений

**ClickHouse: факты и витрины**

- `fact_flight_points`: точки треков, `ReplacingMergeTree`, TTL 1 год
- `flight_points_detailed`: OBT: факты, обогащённые словарями из Postgres
- `flights_agg`: агрегат по бортам за прогон
- `time_agg`: агрегат по минутным окнам и фазам полёта

### Настройка опроса

Зона наблюдения живёт в `.env`, потому что её обязаны видеть оба: продюсер
снапшотов и задача, собирающая справочник станций. Разойдутся: борта будут из
одной области неба, а ближайшие станции из другой.

- `OPENSKY_BBOX`: зона наблюдения, JSON с границами
- `PRODUCER_INTERVAL_SEC`: пауза между запросами продюсера, по умолчанию `216` секунд
- `OPENSKY_DAILY_CREDITS`: суточный бюджет запросов, по умолчанию `400`

**Про кредиты.** Анонимный клиент получает 400 запросов в сутки, наш bbox стоит
1 кредит за запрос. При шаге 216 секунд 400 запросов распределяются примерно
на сутки. Продюсер считает потраченное и прекращает запросы при исчерпании
бюджета, а на следующих сутках обнуляет счётчик.

## Запуск

1. Создать `.env` в корне по образцу [.env.example](.env.example), дописав
   `FERNET_KEY`, а также token и chat_id от BotFather.

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

2. Положить JDBC-драйверы в `./jars`:

```bash
mkdir -p jars && cd jars
curl -sLO https://jdbc.postgresql.org/download/postgresql-42.7.5.jar
curl -sLO https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.9.7/clickhouse-jdbc-0.9.7-all.jar
curl -sLO https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
curl -sLO https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
curl -sLO https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.4/spark-sql-kafka-0-10_2.12-3.5.4.jar
curl -sLO https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.4/spark-token-provider-kafka-0-10_2.12-3.5.4.jar
curl -sLO https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar
curl -sLO https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
```

3. Поднять стенд:

```bash
docker compose up -d --build
```

## Сервисы

- **Airflow**: http://localhost:8080, вход `admin` / `admin`
- **Metabase**: http://localhost:3001, учётка задаётся при первом входе
- **MinIO Console**: http://localhost:9006, креды из `.env`
- **Kafka UI**: http://localhost:8090, вход без пароля
- **ClickHouse**: http://localhost:8123, native-протокол на порту 9000
- **PostgreSQL**: порт 5432, креды из `.env`

## Структура

```
.
├── airflow_dockerfile/   # образ Airflow (+ JRE для spark-submit)
├── clickhouse/init/      # DDL: факты, словари, витрины
├── dags/                 # flight_pipeline
├── jars/                 # JDBC-драйверы и коннектор Kafka
├── plugins/              # плагины Airflow
├── producer_dockerfile/  # образ продюсера снапшотов
├── scripts/
│   ├── extract/          # OpenSky + OurAirports
│   ├── produce/          # продюсер снапшотов в Kafka
│   └── transform/        # Spark-трансформация и DQ
└── src/init_db/          # DDL Postgres: измерения
```


