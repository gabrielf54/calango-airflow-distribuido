# Imagem pequena só com o que o autoscaler usa: Docker SDK, Celery (para
# inspecionar e drenar workers), Redis e Postgres.
FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY autoscaler.py .

# -u: log sem buffer, aparece na hora no "docker logs -f"
CMD ["python", "-u", "autoscaler.py"]
