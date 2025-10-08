# Streaminglytics ✈️📡
Pipeline de streaming de datos de telemetría en vivo de aeronaves a través del consumo de la **Rest API** de OpenSky. Se utiliza la libreria **Quix Streams**  para la producción y consumo de un tópico de **Kafka**, donde el consumidor persiste los datos en **PostgreSQL** para su posterior tratamiento. 
Como último paso, se ejecuta cada hora un Dag de **Airflow** para consumir la capa staging y cargar los datos transformados en una capa de integración en **PostgreSQL**.

---

## 🗂️ Árbol del repositorio (resumen)

```
streaminglytics/
├── app
│   ├── consumer
│   │   ├── consume_aircrafts.py
│   │   └── requirements.txt
│   └── producer
│       ├── requirements.txt
│       └── tracker.py
├── dags
│   └── integration_aircrafts_waits.py
├── logs
├── plugins
├── postgres-analytics
│   └── init
│       └── 001_init.sql
├── .env
├── .gitignore
└── docker-compose.yaml
```

## 🧩 Servicios del Compose
- `zookeeper`
- `kafka`
- `airflow-db`
- `analytics-db`
- `pgadmin`
- `airflow-init`
- `airflow-scheduler`
- `airflow-webserver`
- `producer`
- `consumer`


## 📦 Dependencias

- `app/consumer/requirements.txt`: quixstreams, quixstreams[postgresql]
- `app/producer/requirements.txt`: quixstreams


## 🧠 Componentes principales

### Producer — `app/producer/tracker.py`
- Se autentica en OpenSky vía OAuth2 (**client credentials**) contra:
  `https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token`
- Llama periódicamente a `GET https://opensky-network.org/api/states/all` con `Authorization: Bearer <token>`.
- Publica cada **state vector** como mensaje JSON en el tópico **`aircrafts_states`** usando **Quix Streams**.
- Variables de entorno utilizadas: CLIENT_ID_SKY, CLIENT_SECRET_SKY, KAFKA_BROKER, KAFKA_TOPIC.


**Ejemplo de payload producido:**
```json
{
  "icao24": "abcd12",
  "callsign": "IB1234",
  "lat": 40.4168,
  "lon": -3.7038,
  "alt_geo": 1234.5,
  "on_ground": false,
  "time": 1728302000
}
```

---

### Consumer — `app/consumer/consume_aircrafts.py`
- Crea un **StreamingDataFrame** con Quix Streams a partir del tópico `aircrafts_states`.
- **Filtra** solo mensajes con `on_ground == true`.
- Inserta en **PostgreSQL** vía `PostgreSQLSink`:
- Tabla: `public.stg_aircraft_on_ground` (en BD `analytics`).
- Variables de entorno utilizadas: KAFKA_BROKER, KAFKA_TOPIC, KAFKA_CONSUMER_GROUP, PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASS, PG_STG_TABLE, PG_SCHEMA.
- **DDL sugerida para `stg_aircraft_on_ground`:**
```sql
CREATE TABLE IF NOT EXISTS public.stg_aircraft_on_ground (
  icao24      TEXT,
  callsign    TEXT,
  lat         DOUBLE PRECISION,
  lon         DOUBLE PRECISION,
  alt_geo     DOUBLE PRECISION,
  on_ground   BOOLEAN,
  time        BIGINT
);
```
> **Nota**: En el codigo la tabla **stg_aircraft_on_ground** se genera automaticamente con esquema variable gracias al parametro `schema_auto_update=True` de SQLSink.

---

### Airflow DAG — `dags/integration_aircrafts_waits.py`
- DAG: `integration_aircrafts_waits` (`@hourly`, sin `catchup`).
- Usa `PostgresHook` (conn id `analytics_postgres`, ya inyectado por env) para **derivar** la tabla **`public.aircrafts_on_ground_time`** a partir de `stg_aircraft_on_ground`.
- Lógica: computa **primer/último timestamp por avión (icao24)** y genera una tabla con el **tiempo en tierra**, la **marca temporal** y metadatos como **fecha/hora de ejecución**.

> El SQL se inicializa con `postgres-analytics/init/001_init.sql` (crea `aircrafts_on_ground_time`).

## 🧾 Cómo obtener credenciales de OpenSky (OAuth2 Client Credentials)
1. **Crea/Inicia sesión** en tu cuenta de OpenSky.  
2. En tu **página de cuenta**, **crea un “API client”**.  
3. Copia tu `client_id` y `client_secret`.  
4. El producer canjeará esos datos por un **access token** en el endpoint de **token** (OpenID Connect / OAuth2).  
5. Las llamadas a `GET /api/states/all` se realizan con **`Authorization: Bearer <token>`**.

> OpenSky aplica **rate limits** a endpoints como `/states/all`, `/flights/*`, `/tracks/all`. Si necesitas más cuota/créditos, revisa las políticas y opciones para investigadores.  
> Referencias oficiales:
> - REST API (OAuth2 Client Credentials): https://openskynetwork.github.io/opensky-api/rest.html
> - FAQ (rate limits, creación del API client): https://opensky-network.org/about/faq
> - Documentación general del Live API: https://openskynetwork.github.io/opensky-api/


## ▶️ Puesta en marcha
1) Completa el `.env`, adicionando tu client_id y client_secret.
2) Puedes levantar el stack con el siguiente comando

```bash
docker compose up -d
```
3) Airflow UI: http://localhost:8080
   - Usuario: `admin` / Password: `admin`
   - DAG: `integration_aircrafts_waits`

4) Conectarse a PostgreSQL con **pgAdmin** (consultas sobre `analytics-db`)
  - Accede en el navegador a: **http://localhost:5080**
  - Inicia sesión con:
    * **Email**: `admin@admin.com`
    * **Password**: `admin`
  - En el panel izquierdo: **Click derecho → Register → Server…**
  - Completa los campos en **Connection**:
    * **Name**: `analytics-db`
    * **Host name/address**: `analytics-db`
    * **Port**: `5432`
    * **Maintenance DB**: `analytics`
    * **Username**: `${AN_DB_USER}`
    * **Password**: `${AN_DB_PASS}`
  - Guarda. Luego navega a **Databases → analytics → Schemas → public → Tables**.
> **Importante:** pgAdmin corre en un contenedor dentro de la **misma red de Docker**, por lo que el *Host* debe ser el **nombre del servicio** (`analytics-db`), no `localhost`.



## ✅ Verificación
- **Kafka**: revisa logs del producer para ver publicaciones.
- **DB**: verifica llegada a staging:
```sql
SELECT COUNT(*) FROM public.stg_aircraft_on_ground;
```
- **Airflow**: habilita y corre el DAG, revisa los logs.



## 🧰 Troubleshooting
- **401/403** de OpenSky: revisa token y rate limits.
- **Tabla faltante**: crea la DDL anterior o habilita `schema_auto_update=True`.



## 🧱 Decisiones técnicas clave

- **OAuth2 Client Credentials** con renovación automática (cuando expira el token, el producer lo renueva al vuelo).
- **Quix Streams** para simplificar pipeline streaming (DataFrame API + `PostgreSQLSink`).
- **Staging + derivada**: separación entre tabla cruda (`stg_aircraft_on_ground`) y tabla derivada (`aircrafts_on_ground_time`) calculada por Airflow.
- **Infra como contenedores**: reproducible y aislado para desarrollo.