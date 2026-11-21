package com.db.course.crowd.testcontainers;

import com.db.course.common.dto.ExpandRequest;
import com.db.course.crowd.service.GraphQueryService;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.Neo4jContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Real Neo4j integration test for {@link GraphQueryServiceNeo4jImpl}.
 * <p>
 * Seeds Users, Restaurants, VISITED relationships from {@code schema-neo4j.cypher},
 * then adds a Crowd node + IN_CROWD edges + CO_VISIT user-to-user edges so the
 * {@code expandCrowd} Cypher ({@code (seed:User)-[:IN_CROWD]->(:Crowd)})
 * can actually find the seed users and traverse.
 */
@Tag("testcontainers")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"neo4j", "test"})
class GraphQueryNeo4jTCTest {

    // Throwaway credentials for the disposable Testcontainer; auth is disabled anyway.
    private static final String TEST_NEO4J_USER = "neo4j";
    private static final String TEST_NEO4J_PASSWORD = "test-only";

    @Container
    static Neo4jContainer<?> neo4j = new Neo4jContainer<>(DockerImageName.parse("neo4j:5"))
            .withoutAuthentication()
            .withEnv("NEO4J_AUTH", TEST_NEO4J_USER + "/" + TEST_NEO4J_PASSWORD);

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        // Spring Neo6j client uses bolt:// URI
        r.add("spring.neo4j.uri", () -> "bolt://" + neo4j.getHost() + ":" + neo4j.getMappedPort(7687));
        r.add("spring.neo4j.authentication.username", () -> TEST_NEO4J_USER);
        r.add("spring.neo4j.authentication.password", () -> TEST_NEO4J_PASSWORD);
        // Impl uses database name from neo4j.database; default DB is 'neo4j' in community edition
        r.add("neo4j.database", () -> "neo4j");
    }

    @BeforeAll
    static void seedGraph() throws Exception {
        String cypher = Files.readString(Path.of("src/test/resources/schema-neo4j.cypher"));
        String boltUri = "bolt://" + neo4j.getHost() + ":" + neo4j.getMappedPort(7687);

        try (org.neo4j.driver.Driver driver = org.neo4j.driver.GraphDatabase.driver(
                boltUri, org.neo4j.driver.AuthTokens.basic(TEST_NEO4J_USER, TEST_NEO4J_PASSWORD))) {
            try (org.neo4j.driver.Session session = driver.session()) {
                // Constraints (idempotent)
                session.run("CREATE CONSTRAINT user_unique IF NOT EXISTS FOR (u:User) REQUIRE u.user_id IS UNIQUE");
                session.run("CREATE CONSTRAINT restaurant_unique IF NOT EXISTS FOR (r:Restaurant) REQUIRE r.restaurant_id IS UNIQUE");

                // Execute schema statements (split on ';'), tolerating mixed-in comments.
                for (String stmt : cypher.split(";")) {
                    String trimmed = stmt.trim();
                    if (trimmed.isEmpty() || trimmed.startsWith("//") || trimmed.startsWith("CREATE CONSTRAINT")) {
                        continue;
                    }
                    try {
                        session.run(trimmed);
                    } catch (Exception e) {
                        System.err.println("Cypher stmt failed (ignored): " + e.getMessage());
                    }
                }

                // Build a Crowd node + IN_CROWD links + CO_VISIT user-to-user edges so
                // GraphQueryServiceNeo4jImpl.expandCrowd's Cypher can find seed users.
                session.run("MERGE (c:Crowd {crowd_id: 'crowd_seed_test'})");
                session.run("MATCH (u:User), (c:Crowd {crowd_id: 'crowd_seed_test'}) " +
                        "WHERE u.user_id IN ['u_test_001', 'u_test_002'] " +
                        "MERGE (u)-[:IN_CROWD]->(c)");

                // Co-visit edge: u_test_001 <-> u_test_002 (both visited r_test_001)
                session.run("MATCH (a:User {user_id: 'u_test_001'}), (b:User {user_id: 'u_test_002'}) " +
                        "MERGE (a)-[:CO_VISIT]->(b) " +
                        "MERGE (b)-[:CO_VISIT]->(a)");
            }
        }
    }

    @Autowired
    private GraphQueryService graphQueryService;

    @Test
    void shouldExpandFromKnownCrowd() {
        // Seed crowd 'crowd_seed_test' has u_test_001 and u_test_002.
        // u_test_001 -[:CO_VISIT]- u_test_002, so a depth-2 expansion should not throw.
        ExpandRequest request = new ExpandRequest();
        request.setSeedCrowdId("crowd_seed_test");
        request.setExpandDepth(2);
        request.setExpandType("co_visit");
        request.setLimit(100);

        assertThatCode(() -> graphQueryService.expandCrowd(request))
                .doesNotThrowAnyException();
    }

    @Test
    void shouldReturnNonNullResponseForKnownCrowd() {
        ExpandRequest request = new ExpandRequest();
        request.setSeedCrowdId("crowd_seed_test");
        request.setExpandDepth(2);
        request.setExpandType("co_visit");
        request.setLimit(100);

        Object response = graphQueryService.expandCrowd(request);
        assertThat(response).isNotNull();
    }
}
