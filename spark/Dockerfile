FROM apache/spark:3.5.1-python3
USER root
RUN mkdir -p /jobs /tmp/.ivy2 && chown -R spark /jobs /tmp/.ivy2
COPY price_analytics.py /jobs/
USER spark
# The MySQL JDBC driver is resolved via --packages on first run and cached in /tmp/.ivy2
# (mounted as a volume in docker-compose so later runs start instantly).
ENTRYPOINT ["/opt/spark/bin/spark-submit", \
            "--master", "local[*]", \
            "--driver-memory", "2g", \
            "--packages", "com.mysql:mysql-connector-j:8.4.0", \
            "--conf", "spark.jars.ivy=/tmp/.ivy2", \
            "/jobs/price_analytics.py"]
