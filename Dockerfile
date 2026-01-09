FROM python:3.11-slim

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the script and .env file
COPY beam/dataflow_ingestion.py .

COPY .env .

# Create a directory for PDFs (we will mount this)
RUN mkdir ./docs
COPY docs docs

# Run the script using the DirectRunner
CMD ["python", "dataflow_ingestion.py"]