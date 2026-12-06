FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install -r requirements.txt

RUN useradd --create-home --uid 10001 scheduler
COPY --chown=scheduler:scheduler app ./app
COPY --chown=scheduler:scheduler tests ./tests
COPY --chown=scheduler:scheduler scripts ./scripts
COPY --chown=scheduler:scheduler pytest.ini .

USER scheduler

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
