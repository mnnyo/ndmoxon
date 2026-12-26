FROM python:3.12-alpine
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY app.py ./
CMD ["python3", "/app/app.py"]
