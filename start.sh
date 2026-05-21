#!/bin/bash

echo "========================================"
echo "  Kafka Monitor - Quick Start Script"
echo "========================================"
echo ""

# Check if Maven is installed
if ! command -v mvn &> /dev/null; then
    echo "[ERROR] Maven is not installed or not in PATH"
    echo "Please install Maven from https://maven.apache.org/download.cgi"
    exit 1
fi

# Check if Java is installed
if ! command -v java &> /dev/null; then
    echo "[ERROR] Java is not installed or not in PATH"
    echo "Please install Java 17 or higher"
    exit 1
fi

echo "[INFO] Starting Kafka Monitor..."
echo ""

# Run the application using Maven
mvn spring-boot:run
