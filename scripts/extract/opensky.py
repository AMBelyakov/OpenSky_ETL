import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

STATES_URL = "https://opensky-network.org/api/states/all"

# Названия полей в том же порядке, что и значения в ответе OpenSky.
# Если последнего поля category нет, заполняем его значением None.
STATE_FIELDS = [
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "sensors",  # ID приёмников сигнала (NULL)
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
    "category",
]

# Бенилюкс и запад Германии: область 21 кв.°, один запрос — один кредит.

BBOX = {"lamin": 50.0, "lomin": 4.0, "lamax": 53.0, "lomax": 11.0}


def make_session(retries: int = 3, backoff: float = 1.0) -> requests.Session:
    """
    Создаёт HTTP-клиент с общими настройками для запросов к API.
    Настройки задаются один раз и действуют для всех запросов через сессию.

    При сетевых ошибках и ответах 500, 502, 503, 504 повторяет GET-запрос,
    увеличивая паузу между повторами. Учитывает Retry-After от сервера,
    в том числе при ответе 429.

    Args:
        retries (int): Максимальное число повторов запроса.
        backoff (float): Коэффициент увеличения паузы между повторами.

    Returns:
        requests.Session: HTTP-клиент с настроенными повторами и заголовками.
    """
    session = requests.Session()
    retry = Retry(
        total=retries,
        backoff_factor=backoff,
        status_forcelist=(500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = "artemw9-etl"
    return session


def fetch_snapshot(
    session: requests.Session, bbox: dict = BBOX, timeout: int = 30
) -> tuple:
    """
    Забирает один снапшот состояний воздушных судов из OpenSky.

    Args:
        session (requests.Session): Настроенный HTTP-клиент.
        bbox (dict): Границы области: lamin, lomin, lamax, lomax в градусах.
        timeout (int): Таймаут сетевых операций запроса в секундах.

    Returns:
        tuple: Время снимка в Unix-секундах и список данных бортов.
            Каждый борт представлен словарём с названиями полей и значениями.

    Raises:
        requests.HTTPError: Сервер вернул ошибку HTTP.
    """
    response = session.get(STATES_URL, params=bbox, timeout=timeout)
    response.raise_for_status()
    payload = response.json()

    snapshot_ts = payload["time"]
    states = payload.get("states") or []

    rows = []
    for vector in states:
        # Вектор дополняем до полной длины: анонимный ответ короче на category.
        padded = list(vector) + [None] * (len(STATE_FIELDS) - len(vector))
        state = dict(zip(STATE_FIELDS, padded))
        state.pop("sensors", None)
        state["snapshot_ts"] = snapshot_ts
        rows.append(state)

    return snapshot_ts, rows
