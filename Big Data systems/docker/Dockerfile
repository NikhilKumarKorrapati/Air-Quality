FROM eclipse-temurin:11-jdk

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 python3-pip procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/opt/java/openjdk \
    PATH=$JAVA_HOME/bin:$PATH

WORKDIR /app

# Copy requirements
COPY requirements.txt .

# Install Python dependencies
RUN pip3 install --no-cache-dir -r requirements.txt

# Copy application files
COPY producer.py .
COPY consumer.py .
COPY dashboard.py .
COPY config.py .

# Create non-root user
RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

CMD ["python3", "producer.py"]
