# MediFlow Analytics - Python ETL container

FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Install runtime dependencies only
COPY requirements.txt .

RUN python -m pip install --no-cache-dir -r requirements.txt \
    && python -m pip check

# Copy project files
COPY . .

# Run the ETL pipeline
CMD ["python", "run_pipeline.py"]