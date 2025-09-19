CREATE STREAM youtube_videos (
  video_id VARCHAR KEY,
  titulo VARCHAR,
  likes INTEGER,
  comentarios INTEGER,
  views INTEGER,
  favoritos INTEGER
) WITH (
  KAFKA_TOPIC = 'youtube_videos',
  PARTITIONS = 1,
  VALUE_FORMAT = 'json'
);


view

SELECT * FROM youtube_videos EMIT CHANGES;

docker exec -it ksqldb-server ksql http://localhost:8088