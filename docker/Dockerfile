FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN python -m pip install --no-cache-dir fs2elastic

CMD ["fs2elastic", "-c", "/config/fs2elastic.conf"]
