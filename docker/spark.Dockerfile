FROM apache/spark:3.5.0
USER root
RUN pip install --no-cache-dir "numpy==1.24.4"
USER spark