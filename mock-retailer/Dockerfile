FROM python:3.12-slim
WORKDIR /app
COPY mock_retailer.py .
EXPOSE 8090
CMD ["python", "mock_retailer.py", "--port", "8090", "--tick-seconds", "120"]
