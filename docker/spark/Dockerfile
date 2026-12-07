FROM apache/spark:3.5.0
USER root

# Match the Hadoop 3.3.4 jars bundled with Spark 3.5.0.
RUN curl -fsSL https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
    && curl -fsSL https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar

# Keep the container and host dependency sets identical. PySpark is already
# included in the upstream Spark image, so it is intentionally not reinstalled.
COPY requirements-runtime.txt requirements-ml.txt /tmp/project-requirements/
RUN PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_ROOT_USER_ACTION=ignore \
      python3 -m pip install --no-cache-dir --upgrade pip==24.3.1 \
    && PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_ROOT_USER_ACTION=ignore \
      python3 -m pip install --no-cache-dir \
      -r /tmp/project-requirements/requirements-runtime.txt \
      -r /tmp/project-requirements/requirements-ml.txt \
    && rm -rf /tmp/project-requirements \
    && install -d -m 1777 /tmp/matplotlib

ENV PYTHONPATH=/workspace:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV SPARK_PACKAGES=""
ENV MPLCONFIGDIR=/tmp/matplotlib
WORKDIR /workspace
USER spark
