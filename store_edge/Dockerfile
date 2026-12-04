FROM python:3.12-slim

WORKDIR /srv
COPY store_edge/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY event_contract ./event_contract
COPY store_edge/app ./app
COPY store_edge/alembic.ini .
COPY store_edge/migrations ./migrations

EXPOSE 8000
CMD ["sh", "-c", "alembic upgrade head && exec uvicorn app.main:app --host 0.0.0.0 --port 8000 --no-access-log"]
