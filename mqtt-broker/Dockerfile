FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 DATA_DIR=/app/data
WORKDIR /app
COPY app.py .
COPY data/ data/
USER 10001
EXPOSE 1883
CMD ["python", "app.py"]
