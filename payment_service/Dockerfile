FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY payment_service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY payment.proto .
COPY payment_service/main.py .

RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. payment.proto

EXPOSE 50051

CMD ["python", "main.py"]
