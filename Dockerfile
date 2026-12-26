FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY nexus/ nexus/
COPY alembic.ini .
COPY alembic/ alembic/
EXPOSE 8080
CMD ["sh", "-c", "alembic upgrade head && exec uvicorn nexus.main:app --host 0.0.0.0 --port 8080 --workers ${NEXUS_WORKERS:-1} --no-access-log"]
