# Jupyter + PySpark + Delta Lake, for exploring the lakehouse from notebooks.
# Spark runs in local mode inside this container (no cluster needed).
FROM apache/spark:3.5.3

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-pip \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --no-cache-dir pyspark==3.5.3 delta-spark==3.2.1 jupyterlab==4.3.4 pytest==8.3.5

ENV HOME=/home/spark
# .ivy2 must exist and be owned by spark so the named volume mounted there inherits that.
RUN mkdir -p /home/spark/.ivy2 /workspace && chown -R spark:spark /home/spark /workspace
USER spark
WORKDIR /workspace

EXPOSE 8888
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser"]
