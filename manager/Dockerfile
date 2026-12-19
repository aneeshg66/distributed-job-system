FROM python:3.11-slim

WORKDIR /app

COPY manager/requirements.txt ./requirements.txt
COPY worker/requirements.txt ./worker-requirements.txt
COPY triage/requirements.txt ./triage-requirements.txt
RUN pip install --no-cache-dir -r requirements.txt -r worker-requirements.txt -r triage-requirements.txt

COPY db.sql ./db.sql
COPY common/ ./common/
COPY handlers/ ./handlers/
COPY manager/ ./manager/
COPY worker/ ./worker/
COPY triage/ ./triage/

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

EXPOSE 8000

# The same image runs the manager (default), workers (python worker/worker.py)
# and the triage service (python -m triage.service).
CMD ["uvicorn", "manager.main:app", "--host", "0.0.0.0", "--port", "8000"]
