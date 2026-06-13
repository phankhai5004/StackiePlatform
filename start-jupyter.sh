#!/bin/bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_HOME=/opt/spark
export KAFKA_HOME=/opt/kafka
export DORIS=/opt/doris
export PATH=$PATH:$JAVA_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$KAFKA_HOME/bin
export HOME=/home/stackie
exec /home/stackie/DATN/.venv/bin/jupyter lab --ip=0.0.0.0 --no-browser
