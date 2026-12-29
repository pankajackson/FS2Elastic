FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml README.md LICENSE ./
COPY src ./src

# RUN python -m pip install --no-cache-dir .
RUN pip install \
    --index-url https://test.pypi.org/simple/ \
    --extra-index-url https://pypi.org/simple/ \
    fs2elastic==8.1.52514664127 \
    --break-system-packages

CMD ["fs2elastic", "-c", "/config/fs2elastic.conf"]
