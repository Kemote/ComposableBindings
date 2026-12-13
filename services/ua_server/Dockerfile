FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1
ENV LOG_DIR=/logs
WORKDIR /usr/src/app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
EXPOSE 4840
CMD ["python", "./app.py"]