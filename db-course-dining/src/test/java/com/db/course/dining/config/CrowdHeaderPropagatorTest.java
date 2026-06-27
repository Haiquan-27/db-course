package com.db.course.dining.config;

import com.db.course.common.config.StorageContext;
import org.junit.jupiter.api.*;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.*;

class CrowdHeaderPropagatorTest {
    @AfterEach
    void clear() { StorageContext.clear(); }

    @Test
    void propagatesCrowdHeaders() throws Exception {
        StorageContext.setCrowdBackend("mysql");
        StorageContext.setGraphBackend("neo4j");
        StorageContext.setAdBackend("mongo");
        MockClientHttpRequest req = new MockClientHttpRequest();
        req.setURI(URI.create("http://crowd/api/rec/u1"));
        MockClientHttpResponse resp = new MockClientHttpResponse(new byte[0], HttpStatus.OK);
        new CrowdHeaderPropagator().intercept(req, new byte[0], (request, body) -> resp);
        assertEquals("mysql", req.getHeaders().getFirst("X-Crowd-Backend"));
        assertEquals("neo4j", req.getHeaders().getFirst("X-Graph-Backend"));
        assertEquals("mongo", req.getHeaders().getFirst("X-Ad-Backend"));
    }

    @Test
    void skipsHeadersWhenContextEmpty() throws Exception {
        MockClientHttpRequest req = new MockClientHttpRequest();
        req.setURI(URI.create("http://crowd/api/rec/u1"));
        MockClientHttpResponse resp = new MockClientHttpResponse(new byte[0], HttpStatus.OK);
        new CrowdHeaderPropagator().intercept(req, new byte[0], (request, body) -> resp);
        assertNull(req.getHeaders().getFirst("X-Crowd-Backend"));
        assertNull(req.getHeaders().getFirst("X-Graph-Backend"));
        assertNull(req.getHeaders().getFirst("X-Ad-Backend"));
    }
}
