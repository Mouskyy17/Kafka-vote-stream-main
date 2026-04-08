-- Schéma CQL — elections (complet)

-- =============================================================================
-- TODO 1 : Keyspace
-- =============================================================================
CREATE KEYSPACE IF NOT EXISTS elections
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- =============================================================================
-- TODO 2 : USE
-- =============================================================================
USE elections;

-- =============================================================================
-- TODO 3 : votes_by_city_minute
-- Lecture : historique par commune, par minute, par candidat.
-- Partition = city_code ; clustering = minute_bucket DESC, candidate_id ASC.
-- =============================================================================
CREATE TABLE IF NOT EXISTS votes_by_city_minute (
  city_code     text,
  minute_bucket text,
  candidate_id  text,
  votes_count   bigint,
  PRIMARY KEY ((city_code), minute_bucket, candidate_id)
) WITH CLUSTERING ORDER BY (minute_bucket DESC, candidate_id ASC);

-- =============================================================================
-- TODO 4 : votes_by_candidate_city
-- Lecture : pour un candidat, répartition par ville et temps.
-- Partition = candidate_id ; clustering = city_code ASC, minute_bucket DESC.
-- =============================================================================
CREATE TABLE IF NOT EXISTS votes_by_candidate_city (
  candidate_id  text,
  city_code     text,
  minute_bucket text,
  votes_count   bigint,
  PRIMARY KEY ((candidate_id), city_code, minute_bucket)
) WITH CLUSTERING ORDER BY (city_code ASC, minute_bucket DESC);

-- =============================================================================
-- TODO 5 : votes_by_department_block
-- Lecture : carte / agrégat par département et bloc politique.
-- Partition = department_code ; clustering = block.
-- =============================================================================
CREATE TABLE IF NOT EXISTS votes_by_department_block (
  department_code text,
  block           text,
  votes_count     bigint,
  PRIMARY KEY ((department_code), block)
);

-- =============================================================================
-- TODO 6 : SELECT de test
-- =============================================================================
-- Historique d'une commune (Paris arrondissement central) :
-- SELECT * FROM elections.votes_by_city_minute WHERE city_code='75056' LIMIT 20;

-- Résultats d'un candidat sur toutes les villes :
-- SELECT * FROM elections.votes_by_candidate_city WHERE candidate_id='C01' LIMIT 20;

-- Répartition par bloc dans un département :
-- SELECT * FROM elections.votes_by_department_block WHERE department_code='75' LIMIT 20;
