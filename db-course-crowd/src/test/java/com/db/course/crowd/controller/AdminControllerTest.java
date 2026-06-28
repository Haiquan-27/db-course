package com.db.course.crowd.controller;

import com.db.course.crowd.config.DefaultBackendService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.web.servlet.MockMvc;
import java.util.Map;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(AdminController.class)
class AdminControllerTest {
    @Autowired MockMvc mvc;
    @MockBean DefaultBackendService defaults;
    final ObjectMapper json = new ObjectMapper();

    @Test void postWithSidWritesStudent() throws Exception {
        mvc.perform(post("/api/admin/storage-default")
                .header("X-Student-Id","stu1")
                .contentType("application/json")
                .content(json.writeValueAsString(Map.of("crowd","mysql"))))
            .andExpect(status().isOk());
        verify(defaults).setStudent("stu1","crowd","mysql");
    }
    @Test void postWithoutSidWritesPublic() throws Exception {
        mvc.perform(post("/api/admin/storage-default")
                .contentType("application/json")
                .content(json.writeValueAsString(Map.of("crowd","hbase"))))
            .andExpect(status().isOk());
        verify(defaults).setPublic("crowd","hbase");
    }
}
