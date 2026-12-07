FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8000

COPY booking_service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY payment.proto .
COPY booking_service/main.py .

RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. payment.proto

EXPOSE 8000

CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT}"]
