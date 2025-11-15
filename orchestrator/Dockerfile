FROM apache/spark:3.5.1

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    curl \
    unzip \
    && rm -rf /var/lib/apt/lists/*

RUN ln -s /usr/bin/python3 /usr/bin/python

WORKDIR /app

# Install Python packages
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 🔥 IMPORTANT: Copy ONLY Python orchestrator code.
# DO NOT copy data, logs, outputs, jobs from host.
COPY app/*.py /app/
COPY app/main.py /app/
COPY app/utils.py /app/
COPY app/jobs_db.py /app/

EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
