FROM python:3.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1

# Install Python deps
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the report script
COPY report_generator.py .

# Ensure output directory exists (script also creates it at runtime)
RUN mkdir -p data/reports

CMD ["python", "report_generator.py"]
