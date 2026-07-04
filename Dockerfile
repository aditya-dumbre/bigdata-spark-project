# Stable base image (IMPORTANT FIX)
FROM python:3.10-bookworm

# Install Java + dependencies
RUN apt-get update && apt-get install -y \
    openjdk-17-jdk \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Environment variables
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# Install Python libraries
RUN pip install pyspark pandas numpy nbconvert ipykernel

# Work directory
WORKDIR /app

# Copy project files
COPY . /app

# Default command
CMD ["python3"]
