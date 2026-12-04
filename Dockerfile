FROM apache/spark:3.5.3-python3
USER root
RUN python3 -c "import urllib.request as w; base='https://repo.maven.apache.org/maven2/'; libs={'hadoop-aws-3.3.4.jar':base+'org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar','aws-java-sdk-bundle-1.12.262.jar':base+'com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar','graphframes-0.8.3.jar':'https://repos.spark-packages.org/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar'}; [w.urlretrieve(u,'/opt/spark/jars/'+n) for n,u in libs.items()]"
RUN python3 -m pip install --no-cache-dir --target /opt/fastfood-python 'jupyterlab==4.3.8' 'boto3==1.37.38'
RUN mkdir -p /opt/fastfood-state/events && chown -R 185:0 /opt/fastfood-state /opt/fastfood-python
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
ENV PYTHONPATH=/opt/fastfood-python:/opt/spark/jars/graphframes-0.8.3.jar:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
RUN python3 -m pip install --no-cache-dir --target /opt/fastfood-python numpy==1.24.4
USER 185
