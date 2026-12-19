FROM python:3.13-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && mkdir /data /inbox && chown 10001:10001 /data /inbox && chmod 700 /data /inbox
COPY keywords/*.py ./keywords/
COPY scenarios.example.json .

FROM base AS test
RUN pip install --no-cache-dir pytest==9.1.1
COPY configure.py .env.example .
COPY tests/*.py ./tests/
USER 10001:10001
RUN --network=none python -m pytest -p no:cacheprovider -q

FROM base AS service
USER 10001:10001
CMD ["uvicorn", "keywords.runtime:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--no-access-log"]
