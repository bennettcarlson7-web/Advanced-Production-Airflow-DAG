FROM apache/airflow:2.11.1-python3.12
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
COPY dags /opt/airflow/dags
COPY data /opt/airflow/data
