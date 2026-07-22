FROM apache/spark:3.5.3-python3

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
        python3-pip \
        curl \
    && rm -rf /var/lib/apt/lists/*

RUN curl -fSL "https://repo1.maven.org/maven2/org/apache/doris/spark-doris-connector-spark-3.5/25.0.0/spark-doris-connector-spark-3.5-25.0.0.jar" \
    -o /opt/spark/jars/spark-doris-connector-spark-3.5-25.0.0.jar

RUN pip install --no-cache-dir pyspark==3.5.3

COPY main.py /opt/spark/work-dir/main.py

USER spark
WORKDIR /opt/spark/work-dir
