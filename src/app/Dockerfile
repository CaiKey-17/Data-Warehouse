# -------------------------------
# Dockerfile cho Flask app
# -------------------------------
    FROM python:3.10-slim

    # Set working directory
    WORKDIR /app
    
    # Copy dependencies và cài
    COPY requirements.txt .
    RUN pip install --no-cache-dir -r requirements.txt
    
    # Copy toàn bộ code vào container
    COPY . .
    
    # Expose port 5000
    EXPOSE 5000
    
    # CMD chạy trực tiếp bằng Python (ổn định trong Docker)
    CMD ["python", "app.py"]
    