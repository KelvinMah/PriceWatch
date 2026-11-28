FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pricewatch_collector ./pricewatch_collector
RUN useradd --system --uid 1001 app && mkdir -p /data && chown app /data
USER app
ENV STATE_PATH=/data/collector_state.sqlite
CMD ["python", "-m", "pricewatch_collector"]
