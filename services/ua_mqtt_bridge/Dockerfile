FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /usr/src/app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
COPY ../mqtt_common ../mqtt_common
EXPOSE 80 1883
CMD ["python", "./app.py"]