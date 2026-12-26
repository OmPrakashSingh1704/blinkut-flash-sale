FROM python:3.13-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY blinkut ./blinkut
COPY tools ./tools
COPY db ./db
RUN useradd --create-home app
USER app
# Each service overrides the command in docker-compose.yml.
CMD ["uvicorn", "blinkut.gateway.app:app", "--host", "0.0.0.0", "--port", "3000"]
