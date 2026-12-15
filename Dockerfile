FROM mcr.microsoft.com/playwright/python:v1.66.0-noble

ENV TZ=America/Los_Angeles \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
CMD ["python", "cloud_worker.py"]
