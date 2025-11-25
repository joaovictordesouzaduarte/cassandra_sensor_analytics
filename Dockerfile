FROM python:3.10-bullseye as spark-base
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      sudo \
      curl \
      vim \
      unzip \
      rsync \
      openjdk-11-jdk \
      build-essential \
      software-properties-common \
      ssh && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*
  
ENV SPARK_HOME=/opt/spark
ENV HADOOP_HOME=/opt/hadoop
ENV SPARK_VERSION=3.5.1

# Criar diretórios necessários
RUN mkdir -p ${HADOOP_HOME} && mkdir -p ${SPARK_HOME}

# Baixar e instalar Spark
RUN curl -f -L --retry 3 --retry-delay 5 \
        https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz \
        -o /tmp/spark-${SPARK_VERSION}-bin-hadoop3.tgz \
    && tar xzf /tmp/spark-${SPARK_VERSION}-bin-hadoop3.tgz -C /opt/ \
    && mv /opt/spark-${SPARK_VERSION}-bin-hadoop3/* ${SPARK_HOME}/ \
    && rmdir /opt/spark-${SPARK_VERSION}-bin-hadoop3 2>/dev/null || true \
    && rm -f /tmp/spark-${SPARK_VERSION}-bin-hadoop3.tgz \
    && ls -la ${SPARK_HOME} \
    && test -f ${SPARK_HOME}/bin/spark-submit
RUN curl -f -L --retry 3 --retry-delay 5 \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    -o ${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar \
&& curl -f -L --retry 3 --retry-delay 5 \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    -o ${SPARK_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar \
&& ls -la ${SPARK_HOME}/jars/*aws* \
&& echo "✓ Bibliotecas Hadoop AWS instaladas"
WORKDIR ${SPARK_HOME}

COPY requirements.txt .
RUN pip3 install -r requirements.txt

ENV PATH="/opt/spark/sbin:/opt/spark/bin:${PATH}"
ENV SPARK_HOME="/opt/spark"
ENV SPARK_MASTER="spark://spark-master:7077"
ENV SPARK_MASTER_HOST spark-master
ENV SPARK_MASTER_PORT 7077
ENV PYSPARK_PYTHON python3

COPY conf/spark-defaults.conf "$SPARK_HOME/conf"

RUN chmod u+x /opt/spark/sbin/* && \
    chmod u+x /opt/spark/bin/*

ENV PYTHONPATH=$SPARK_HOME/python/:$PYTHONPATH

COPY spark-entrypoint.sh .
RUN chmod u+x /opt/spark/spark-entrypoint.sh

ENTRYPOINT ["./spark-entrypoint.sh"]
CMD [ "bash" ]