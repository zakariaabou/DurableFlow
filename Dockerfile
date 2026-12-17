FROM python:3.11-slim
WORKDIR /app
COPY pyproject.toml alembic.ini ./
COPY durableflow/ durableflow/
COPY migrations/ migrations/
RUN python -m pip install --no-cache-dir .
