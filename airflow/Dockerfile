FROM apache/airflow:3.4.0

USER airflow
COPY airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

COPY airflow/dags/ /opt/airflow/dags/
COPY airflow/plugins/ /opt/airflow/plugins/
COPY airflow/entrypoint.sh /entrypoint.sh

RUN mkdir -p /opt/airflow/datalake \
    && echo '{"admin":"admin"}' > /opt/airflow/simple_auth_manager_passwords.json.generated

# dumb-init = entrypoint officiel Airflow (signaux / PID 1)
ENTRYPOINT ["/usr/bin/dumb-init", "--", "/bin/bash", "/entrypoint.sh"]
