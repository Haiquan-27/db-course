package com.db.course.dining.config;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import java.time.Duration;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
class DefaultBackendServiceTest {
    @Mock StringRedisTemplate redis;
    @Mock ValueOperations<String,String> ops;
    @InjectMocks DefaultBackendService svc;

    @BeforeEach void setup() { when(redis.opsForValue()).thenReturn(ops); }

    @Test void getPublic_returnsValue() {
        when(ops.get("storage:default:dining")).thenReturn("nocached");
        assertEquals("nocached", svc.getPublic("dining"));
    }
    @Test void getPublic_nullFallsBack() {
        when(ops.get("storage:default:dining")).thenReturn(null);
        assertEquals("cached", svc.getPublic("dining"));   // 默认 cached
    }
    @Test void setPublic_writes() {
        svc.setPublic("dining", "nocached");
        verify(ops).set(eq("storage:default:dining"), eq("nocached"), any(Duration.class));
    }
}
