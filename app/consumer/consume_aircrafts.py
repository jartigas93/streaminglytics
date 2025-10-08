import os
from quixstreams import Application
from quixstreams.sinks.community.postgresql import PostgreSQLSink
import logging


def main():
    logging.info("Consuming aircrafts_states TOPIC")
    broker = os.getenv("KAFKA_BROKER")
    consumer_group = os.getenv("KAFKA_CONSUMER_GROUP")
    topic = os.getenv("KAFKA_TOPIC")

    app = Application(broker_address=broker,
                loglevel="DEBUG",
                consumer_group=consumer_group,
                auto_offset_reset="latest",
                )
    input_topic = app.topic(topic, value_deserializer='json')

    sdf = app.dataframe(input_topic)
    sdf = sdf.filter(lambda value: value['on_ground'])


# Initialize PostgreSQLSink
    postgres_sink = PostgreSQLSink(
        host=os.getenv("PG_HOST"),
        port=os.getenv("PG_PORT"),
        dbname=os.getenv("PG_DB"),
        user=os.getenv("PG_USER"),
        password=os.getenv("PG_PASS"),
        table_name=os.getenv("PG_STG_TABLE"),
        schema_name=os.getenv("PG_SCHEMA"),
        schema_auto_update=True
    )

    sdf.sink(postgres_sink)
    try:
        app.run()
    except Exception as ex:
        logging.error(f"Error en la aplicacion: {ex}")
        
if __name__ == "__main__":
    logging.basicConfig(level="DEBUG")
    main()

