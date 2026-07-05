package com.db.course.dining.config;

import com.db.course.common.config.StorageContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpResponse;

import java.net.URI;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class CrowdHeaderPropagatorTest {

    @AfterEach
    void cleanup() { StorageContext.clear(); }

    @Test
    void propagatesAllStorageHeaders_whenSet() throws Exception {
        StorageContext.setCrowdBackend("mysql");
        StorageContext.setGraphBackend("neo4j");
        StorageContext.setAdBackend("mongo");
        StorageContext.setStudentId("t01");
        HttpRequest req = stubRequest();
        new CrowdHeaderPropagator().intercept(req, new byte[0], (r, b) -> mock(ClientHttpResponse.class));
        assertThat(req.getHeaders().getFirst("X-Crowd-Backend")).isEqualTo("mysql");
        assertThat(req.getHeaders().getFirst("X-Graph-Backend")).isEqualTo("neo4j");
        assertThat(req.getHeaders().getFirst("X-Ad-Backend")).isEqualTo("mongo");
        assertThat(req.getHeaders().getFirst("X-Student-Id")).isEqualTo("t01");
    }

    @Test
    void doesNotSetAnyHeader_whenAllNull() throws Exception {
        HttpRequest req = stubRequest();
        new CrowdHeaderPropagator().intercept(req, new byte[0], (r, b) -> mock(ClientHttpResponse.class));
        assertThat(req.getHeaders().getFirst("X-Crowd-Backend")).isNull();
        assertThat(req.getHeaders().getFirst("X-Graph-Backend")).isNull();
        assertThat(req.getHeaders().getFirst("X-Ad-Backend")).isNull();
        assertThat(req.getHeaders().getFirst("X-Student-Id")).isNull();
    }

    private HttpRequest stubRequest() throws Exception {
        HttpRequest req = mock(HttpRequest.class);
        when(req.getURI()).thenReturn(new URI("http://mock"));
        when(req.getHeaders()).thenReturn(new HttpHeaders());
        return req;
    }
}
