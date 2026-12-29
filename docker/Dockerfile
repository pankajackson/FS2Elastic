FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN pip install fs2elastic --break-system-packages

CMD ["fs2elastic", "-c", "/config/fs2elastic.conf"]
