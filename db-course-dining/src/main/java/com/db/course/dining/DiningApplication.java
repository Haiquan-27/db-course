package com.db.course.dining;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * System A: Dining Platform API — SpringBoot application entry point.
 *
 * Serves as the business-facing dining platform with restaurant browsing,
 * menu viewing, ordering, user management, and tracking endpoints.
 */
@SpringBootApplication
@MapperScan("com.db.course.dining.mapper")
@EnableScheduling
public class DiningApplication {

    public static void main(String[] args) {
        SpringApplication.run(DiningApplication.class, args);
    }
}
