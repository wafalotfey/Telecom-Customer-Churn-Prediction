# Person 3 - Machine Learning : Spark 3.5.3 + MLlib (entrainement et scoring churn)
FROM apache/spark:3.5.3-python3

USER root

RUN python3 -m pip install --no-cache-dir \
    numpy==1.24.4 \
    pandas==2.0.3 \
    pyarrow==15.0.2

USER 185
