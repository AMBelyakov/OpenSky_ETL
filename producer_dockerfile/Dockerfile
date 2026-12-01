FROM python:3.11-slim

WORKDIR /opt

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt


CMD ["python", "-u", "/opt/scripts/produce/states_producer.py"]
