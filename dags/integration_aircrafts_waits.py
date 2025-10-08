from airflow.decorators import dag, task
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime


@dag(
    dag_id="integration_aircrafts_waits",
    start_date=datetime(2025, 10, 7),
    schedule="@hourly",
    catchup=False,
    tags=["analytics", "aircrafts"],
)
def main():
    @task
    def extract(**context):

        pg_hook = PostgresHook(postgres_conn_id="analytics_postgres")
        pg_conn = pg_hook.get_conn()
        pg_cursor = pg_conn.cursor()

        sql = ("""with max_min as(
                    select 
                        max(timestamp) as maximo,
                        min(timestamp) as minimo,
                        icao24
                    from public.aircraft_on_ground
                    group by icao24
                    ),
                    results as(
                    select 
                        aog.icao24 as icao24,
                        aog.callsign as callsign,
                        aog.lat as lat,
                        aog.lon as lon,
                        mm.maximo - mm.minimo as time_on_ground,
                        mm.maximo as last_time,
                        NOW()::date as execution_date,
                        extract(hour from now()) as execution_hour,
                        ROW_NUMBER() OVER (PARTITION BY aog.icao24 ORDER BY aog.timestamp desc) r_n
                    from public.aircraft_on_ground aog
                    inner join max_min mm
                        on aog.icao24 = mm.icao24)
                    INSERT INTO public.aircrafts_on_ground_time
                    select 
                        icao24,
                        callsign,
                        lat,
                        lon,
                        time_on_ground,
                        last_time,
                        execution_date,
                        execution_hour
                    from results
                    where 
                        r_n = 1;"""
               )
        #PostgresHook(postgres_conn_id="postgres_db").run(sql, autocommit=True)

        pg_cursor.execute(sql)
        pg_conn.commit()
        pg_cursor.close()
        pg_conn.close()

        print("Inserted data into public.aircrafts_on_ground_time")

    extract()

main()