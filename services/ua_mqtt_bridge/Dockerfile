FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /usr/src/app
COPY ua_mqtt_bridge/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY mqtt_common ./mqtt_common
COPY ua_mqtt_bridge ./ua_mqtt_bridge
EXPOSE 80 1883
CMD ["python", "ua_mqtt_bridge/app.py"]