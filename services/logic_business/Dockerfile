FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /usr/src/app
COPY logic_business/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY mqtt_common ./mqtt_common
COPY logic_business ./logic_business
EXPOSE 80 1883
CMD ["python", "logic_business/app.py"]