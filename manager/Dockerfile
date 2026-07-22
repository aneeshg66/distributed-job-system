FROM python:3.11-slim

WORKDIR /app

COPY manager/requirements.txt ./requirements.txt
COPY worker/requirements.txt ./worker-requirements.txt
RUN pip install --no-cache-dir -r requirements.txt && pip install --no-cache-dir -r worker-requirements.txt

COPY manager/ ./manager/
COPY worker/ ./worker/
COPY common/ ./common/

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

EXPOSE 8000

CMD ["uvicorn", "manager.main:app", "--host", "0.0.0.0", "--port", "8000"]
