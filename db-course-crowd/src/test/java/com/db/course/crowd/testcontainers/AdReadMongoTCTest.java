package com.db.course.crowd.testcontainers;

import com.db.course.crowd.model.AdCreative;
import com.db.course.crowd.service.AdCreativeReadService;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Real MongoDB integration test for {@link com.db.course.crowd.service.mongo.AdCreativeReadServiceMongoImpl}.
 * <p>
 * Seeds the {@code ad_creatives} collection by executing {@code schema-mongo.js} inside the
 * container via {@code mongosh --eval}. Then exercises {@code getCreative} for both a seeded
 * ad ID and a non-existent one.
 */
@Tag("testcontainers")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"mongo", "test"})
class AdReadMongoTCTest {

    @Container
    static MongoDBContainer mongo = new MongoDBContainer(DockerImageName.parse("mongo:7"));

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.data.mongodb.uri", mongo::getReplicaSetUrl);
    }

    @BeforeAll
    static void seedMongo() throws Exception {
        // Read schema-mongo.js, execute inside container via mongosh --eval.
        String script = new String(AdReadMongoTCTest.class.getClassLoader()
                .getResourceAsStream("schema-mongo.js").readAllBytes());
        org.testcontainers.containers.Container.ExecResult exec = mongo.execInContainer(
                "mongosh", "--eval", script);
        if (exec.getExitCode() != 0) {
            throw new IllegalStateException("Mongo seed failed: " + exec.getStderr());
        }
    }

    @Autowired
    private AdCreativeReadService adService;

    @Test
    void shouldReadSeededAd() {
        // schema-mongo.js seeds ad_creatives with ad_id 'ad_test_001'.
        AdCreative ad = adService.getCreative("ad_test_001");
        assertThat(ad).isNotNull();
        assertThat(ad.getAdId()).isEqualTo("ad_test_001");
    }

    @Test
    void shouldReturnNullForUnknownAd() {
        // For an unknown ad ID, the impl returns null (doc == null branch) without throwing.
        AdCreative ad = adService.getCreative("ad_nonexistent");
        assertThat(ad).isNull();
        // Defensive: even if impl changes to throw, the call should not blow up unexpectedly elsewhere.
        assertThatCode(() -> adService.getCreative("ad_nonexistent")).doesNotThrowAnyException();
    }
}
