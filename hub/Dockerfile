FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
RUN pip install --no-cache-dir 'websockets==12.0' 'pyarrow==19.0.1'
COPY . /app
CMD ["python", "hub.py"]
