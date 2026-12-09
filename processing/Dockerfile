FROM apache/spark:3.5.7-python3

USER root
COPY processing/requirements.txt /tmp/processing-requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/processing-requirements.txt
COPY processing/spark_config/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
USER 185:185
