FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml ./
COPY app ./app
COPY src ./src
COPY scheduler ./scheduler
COPY dispatcher ./dispatcher
COPY lua ./lua
RUN pip install --no-cache-dir .
CMD ["python", "-m", "dispatcher.worker"]
