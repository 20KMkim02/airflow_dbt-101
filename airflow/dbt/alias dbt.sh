alias dbtc='docker compose -f ~/all_project/demo_dbt_airflow/airflow/compose.yml \
  --env-file ~/all_project/demo_dbt_airflow/airflow/.env.dev \
  exec -w /opt/airflow/dbt/demo_project airflow-scheduler dbt'

# ใช้งาน
dbtc run
dbtc test --select stg_orders


# 1) generate ผ่าน container ได้ตามปกติ (หรือรันบน local ก็ได้)
dbtc docs generate

# 2) serve บน local ด้วยพอร์ตที่ว่าง
cd ~/all_project/demo_dbt_airflow/airflow/dbt/demo_project
export $(grep -E '^POSTGRES_(USER|PASSWORD|DB)=' ../../.env.dev | xargs)
dbt docs serve --port 8081

# รัน doc serve บน container ไปเลย
dbtc docs serve --host 0.0.0.0 --port 8081