FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /app

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY flows.py deploy.py /app/
COPY carteira.csv /app/carteira.csv

ENV PYTHONUNBUFFERED=1
