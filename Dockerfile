FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd -m relay
COPY backend backend
USER relay
ENV PYTHONUNBUFFERED=1 PORT=8000
EXPOSE 8000
CMD ["sh","-c","exec uvicorn backend.main:app --host 0.0.0.0 --port \"$PORT\" --workers 1 --ws-max-size 3000000 --no-access-log"]
