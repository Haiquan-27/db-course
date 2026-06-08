// =============================================================================
// Neo4j Schema — db-course Crowd Packet System
// Constraints and Indexes
//
// Node types:
//   (:User {user_id, device_id, city, cuisine_prefs})
//   (:Restaurant {restaurant_id, name, cuisine_type, price_level, city})
//   (:Cuisine {name})
//   (:Taste {name})
//   (:Scene {name})
//
// Relationship types:
//   (:User)-[:VIEWED {count, last_time}]->(:Restaurant)
//   (:User)-[:ORDERED {count, total_spend, last_time}]->(:Restaurant)
//   (:User)-[:PREFERS {weight}]->(:Cuisine)
//   (:User)-[:LIKES {weight}]->(:Taste)
//   (:User)-[:CO_VISIT {common_restaurant, count}]->(:User)
//   (:User)-[:CO_TASTE {taste, similarity}]->(:User)
//   (:Restaurant)-[:BELONGS_TO]->(:Cuisine)
//   (:Restaurant)-[:HAS_TASTE]->(:Taste)
//
// Usage:
//   cat neo4j-constraints.cypher | cypher-shell -u neo4j -p password
//   -- or --
//   cypher-shell -u neo4j -p password -f neo4j-constraints.cypher
// =============================================================================

// ===========================================================================
// UNIQUE CONSTRAINTS
// Ensure entity uniqueness and auto-create index-backed lookup
// ===========================================================================

// User nodes — unique by user_id (business key)
CREATE CONSTRAINT constraint_user_user_id IF NOT EXISTS
FOR (u:User) REQUIRE u.user_id IS UNIQUE;

// Restaurant nodes — unique by restaurant_id (business key)
CREATE CONSTRAINT constraint_restaurant_restaurant_id IF NOT EXISTS
FOR (r:Restaurant) REQUIRE r.restaurant_id IS UNIQUE;

// Cuisine nodes — unique by name (natural key)
CREATE CONSTRAINT constraint_cuisine_name IF NOT EXISTS
FOR (c:Cuisine) REQUIRE c.name IS UNIQUE;

// Taste nodes — unique by name (natural key)
CREATE CONSTRAINT constraint_taste_name IF NOT EXISTS
FOR (t:Taste) REQUIRE t.name IS UNIQUE;

// Scene nodes — unique by name (natural key)
CREATE CONSTRAINT constraint_scene_name IF NOT EXISTS
FOR (s:Scene) REQUIRE s.name IS UNIQUE;

// ===========================================================================
// SECONDARY INDEXES
// Speed up property-based lookups that are not backed by constraints
// ===========================================================================

// User by city — used for geo-based crowd filtering
CREATE INDEX index_user_city IF NOT EXISTS
FOR (u:User) ON (u.city);

// Restaurant by cuisine_type — used for cuisine-based crowd expansion
CREATE INDEX index_restaurant_cuisine_type IF NOT EXISTS
FOR (r:Restaurant) ON (r.cuisine_type);

// Restaurant by city — used for city + cuisine cross-filtering
CREATE INDEX index_restaurant_city IF NOT EXISTS
FOR (r:Restaurant) ON (r.city);

// ===========================================================================
// Verification queries (run after creation)
// ===========================================================================

// List all constraints
SHOW CONSTRAINTS;

// List all indexes
SHOW INDEXES;
