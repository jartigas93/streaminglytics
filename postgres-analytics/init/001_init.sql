CREATE TABLE IF NOT EXISTS aircrafts_on_ground_time(
		icao24 TEXT,
		callsign TEXT,
		lat DOUBLE PRECISION,
		lon DOUBLE PRECISION,
		time_on_ground TEXT,
		lat_time TIMESTAMP,
		execution_date DATE,
		execution_hour NUMERIC
);