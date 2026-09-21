# Flight Tracking ETL

Инкрементальный ETL-пайплайн: собирает реальные ADS-B треки воздушных судов из
[OpenSky Network](https://opensky-network.org/), считает по ним телеметрию и
раскладывает в аналитическое хранилище.

## Дашборд

![Дашборд «Воздушный трафик»](docs/dashboard.png)

Витрина в Metabase поверх ClickHouse: KPI прогона, карта позиций бортов,
распределение фаз полёта, трафик по минутным окнам, разрезы по странам
приписки и наземным станциям. Отдельным блоком — контроль качества: борта,
у которых ADS-B отдал признак «на земле» при высоте в километры.

## Стек

- **Docker Compose** — весь стенд поднимается одной командой
- **Airflow 2.10.5** (CeleryExecutor) — оркестрация
- **Apache Kafka** (KRaft) — транспорт снапшотов между сбором и обработкой
- **Apache Spark** (local\[\*\], через `SparkSubmitOperator`) — трансформация и DQ
- **PostgreSQL** — метаданные Airflow + измерения DWH (SCD1 / SCD2)
- **ClickHouse** — таблица фактов, словари и витрины
- **MinIO** — S3-совместимое хранилище
- **Metabase** — визуализация
- **Redis** — брокер Celery

## Пайплайн `flight_pipeline`

```
states-producer ──> Kafka: flight.states.raw ──┐
                                               ▼
extract_stations ──> convert_to_parquet ──> spark_transform_data ──> upload_curated_to_s3 ──> telegram
```

Сбор вынесен из пайплайна: **`states-producer`** — отдельный сервис, который
опрашивает `/states/all` и кладёт каждый срез в Kafka. Airflow его не запускает
и не ждёт.

1. **`extract_stations`** — тянет `airports.csv` из OurAirports, оставляет крупные
   и средние аэропорты внутри bbox → `stations.csv`.
2. **`convert_to_parquet`** — CSV → Parquet в партицию `date={{ ds }}`.
3. **`spark_transform_data`** — читает хвост топика за окно, дальше Source DQ →
   очистка → расчёт телеметрии → поиск ближайшей станции → Target DQ → запись
   в Postgres, ClickHouse и Parquet.
4. **`upload_curated_to_s3`** — выгрузка в MinIO готового к анализу слоя
   (curated): очищенные и обогащённые данные, в отличие от сырых снапшотов.
5. **Telegram** — алерт об успехе или падении.

### Зачем здесь Kafka

Для текущего объёма она избыточна, и это осознанный выбор, а не попытка выдать
её за необходимость.

Решает она одну настоящую проблему: **источник невосстановим.** У OpenSky нет
исторического эндпоинта, `/states/all` отдаёт только «сейчас». Пока сбор был
задачей Airflow, он держал получасовое окно в памяти и писал файл в самом конце —
падение воркера на 25-й минуте теряло эти данные навсегда. Теперь снапшот
попадает в топик сразу, а ретеншн в трое суток даёт окно на переигровку.

Побочный, но заметный эффект: прогон сократился с ~35 минут до ~3. Пайплайн
больше не стоит и не ждёт, пока накопится окно — точки уже лежат в топике.

Что стоит знать про устройство:

- **Ключ сообщения — `icao24`.** Kafka держит порядок внутри партиции, поэтому
  все точки одного борта приходят по порядку. Ключ по времени среза свалил бы
  его в одну партицию, ключ `null` потерял бы порядок.
- **Доставка at-least-once.** Exactly-once не нужен: приёмник уже идемпотентен —
  `ReplacingMergeTree` по ключу с `snapshot_ts` и upsert в измерениях.
- **Чтение батчевое, с фиксированными границами** по времени, а не стриминг.
  SCD2-слияние и размерная модель работают над снимком состояния. Обе границы
  вычисляются один раз: с `endingOffsets=latest` Spark разрешал бы верхнюю
  заново на каждое действие, и набор менялся бы посреди прогона.

### Что считает трансформация

- **ECEF** (`x/y/z`) из geodetic по эллипсоиду WGS-84.
- **Число Маха** — через скорость звука по модели стандартной атмосферы (ISA).
- **Ближайшая станция** — broadcast-джойн точек со справочником станций и ранжирование
  по ECEF-расстоянию.
- **Фаза полёта** — `ground` / `climb` / `cruise` / `descent` по `on_ground` и
  `vertical_rate` (порог 2.5 м/с гасит шум ADS-B на эшелоне).

### Модель данных

**Postgres — измерения**

- `dim_flight` — борта, SCD1, ключ `icao24`
- `dim_station` — наземные станции, SCD2 с историей изменений

**ClickHouse — факты и витрины**

- `fact_flight_points` — точки треков, `ReplacingMergeTree`, TTL 1 год
- `flight_points_detailed` — OBT: факты, обогащённые словарями из Postgres
- `flights_agg` — агрегат по бортам за прогон
- `time_agg` — агрегат по минутным окнам и фазам полёта

### Настройка опроса

Зона наблюдения живёт в `.env`, потому что её обязаны видеть оба: продюсер
снапшотов и задача, собирающая справочник станций. Разойдутся — борта будут из
одной области неба, а ближайшие станции из другой.

- `OPENSKY_BBOX` — зона наблюдения, JSON с границами
- `PRODUCER_INTERVAL_SEC` — пауза между запросами продюсера, по умолчанию `20`
- `OPENSKY_DAILY_CREDITS` — суточный бюджет запросов, по умолчанию `400`

Длина читаемого хвоста топика задаётся Airflow Variable `OPENSKY_WINDOW_SEC`
(по умолчанию `1800`) — это нужно только оркестратору, продюсера не касается.

Окно подобрано под время пересечения зоны: борт на крейсере проходит её примерно
за полчаса.

**Про кредиты.** Анонимный клиент получает 400 запросов в сутки, наш bbox стоит
1 кредит за запрос. Непрерывный опрос с шагом 20 с — это 4320 запросов, поэтому
продюсер считает потраченное и уходит в ожидание следующих суток, когда бюджет
исчерпан. Чтобы стрим был круглосуточным, нужен зарегистрированный аккаунт
OpenSky с более высоким лимитом.

## Запуск

1. Создать `.env` в корне по образцу [.env.example](.env.example), дописав
   `FERNET_KEY`, а также token и chat_id от BotFather.

`FERNET_KEY` — ключ, которым Airflow шифрует пароли и токены в своей БД. Менять
после первого запуска нельзя: сохранённые Connections перестанут расшифровываться.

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

Версии коннектора Kafka привязаны к Spark 3.5.4 на Scala 2.12 — при несовпадении
падает на `NoSuchMethodError`. `aws-java-sdk-bundle` весит 267 МБ: если закачка
оборвётся, `curl -O` оставит обрезанный файл, внешне неотличимый от целого.

3. Поднять стенд:

```bash
docker compose up -d --build
```

Схема БД создаётся только на пустых томах, так что после правок в
`src/init_db/` или `clickhouse/init/` её нужно пересоздать:

```bash
docker compose down -v
```

Ключ `-v` удаляет тома вместе с данными. Metabase держит дашборды и свои
настройки в Postgres, поэтому они пропадут вместе со схемой, и собирать их
придётся заново. Собранные треки тоже не восстановить — у OpenSky нет
исторического эндпоинта.

## Сервисы

- **Airflow** — http://localhost:8080, вход `admin` / `admin`
- **Metabase** — http://localhost:3001, учётка задаётся при первом входе
- **MinIO Console** — http://localhost:9006, креды из `.env`
- **Kafka UI** — http://localhost:8090, вход без пароля
- **ClickHouse** — http://localhost:8123, native-протокол на порту 9000
- **PostgreSQL** — порт 5432, креды из `.env`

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

