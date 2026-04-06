FROM apache/spark-py:v3.5.1
USER root
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY jobs/ ./jobs/
COPY shared/ ./shared/
ENV PYTHONPATH=/app
ENTRYPOINT ["spark-submit","--master","local[*]"]
