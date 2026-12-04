FROM python:3.12-slim

WORKDIR /srv
COPY central/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY event_contract ./event_contract
COPY central/app ./app
COPY central/alembic.ini .
COPY central/migrations ./migrations

EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
