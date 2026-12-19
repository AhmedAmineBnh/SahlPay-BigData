FROM apache/spark:3.5.3-python3

USER root

RUN pip3 install --no-cache-dir graphframes==0.6 networkx matplotlib    notebook==6.5.7 \
    pyspark==3.5.3 \
    minio \
    kafka-python

WORKDIR /workspace

ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3