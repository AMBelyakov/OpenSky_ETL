FROM python:3.11-slim

WORKDIR /opt

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Код монтируется томом, как и в Airflow: правка продюсера не требует
# пересборки образа.
CMD ["python", "-u", "/opt/scripts/produce/states_producer.py"]
