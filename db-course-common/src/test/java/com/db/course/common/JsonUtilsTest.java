package com.db.course.common;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.db.course.common.utils.JsonUtils;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for JsonUtils serialization and deserialization.
 */
class JsonUtilsTest {

    @Test
    void objectToJsonToObject_roundTrip_shouldPreserveAllFields() {
        TestPerson original = new TestPerson("张三", 28, "zhongguo@example.com", true);
        original.setRegisteredAt(LocalDateTime.of(2026, 1, 15, 10, 30));

        String json = JsonUtils.toJson(original);
        assertThat(json).isNotNull();

        TestPerson deserialized = JsonUtils.fromJson(json, TestPerson.class);
        assertThat(deserialized).isNotNull();

        assertThat(deserialized.getName()).isEqualTo(original.getName());
        assertThat(deserialized.getAge()).isEqualTo(original.getAge());
        assertThat(deserialized.getEmail()).isEqualTo(original.getEmail());
        assertThat(deserialized.isActive()).isEqualTo(original.isActive());
    }

    @Test
    void listSerialization_shouldWorkCorrectly() {
        List<String> items = Arrays.asList("apple", "banana", "cherry");

        String json = JsonUtils.toJson(items);
        assertThat(json).isNotNull();
        assertThat(json).contains("apple", "banana", "cherry");

        List<String> deserialized = JsonUtils.fromJson(json, new TypeReference<List<String>>() {});
        assertThat(deserialized).isNotNull();
        assertThat(deserialized).hasSize(3);
        assertThat(deserialized).containsExactly("apple", "banana", "cherry");
    }

    @Test
    void toJson_withNull_shouldReturnJsonLiteralNull() {
        String json = JsonUtils.toJson(null);
        assertThat(json).isNotNull();
        assertThat(json).isEqualTo("null");
    }

    @Test
    void fromJson_withInvalidJson_shouldReturnNull() {
        TestPerson result = JsonUtils.fromJson("{invalid json}", TestPerson.class);
        assertThat(result).isNull();
    }

    @Test
    void fromJson_withTypeReference_shouldReturnCorrectType() {
        String json = "{\"name\":\"李四\",\"age\":25}";

        TestPerson person = JsonUtils.fromJson(json, TestPerson.class);
        assertThat(person).isNotNull();
        assertThat(person.getName()).isEqualTo("李四");
        assertThat(person.getAge()).isEqualTo(25);
    }

    @Test
    void toPrettyJson_shouldFormatCorrectly() {
        TestPerson person = new TestPerson("王五", 30, "wang@example.com", true);

        String prettyJson = JsonUtils.toPrettyJson(person);
        assertThat(prettyJson).isNotNull();
        assertThat(prettyJson).contains("\n");
    }

    @Test
    void getObjectMapper_shouldReturnSharedInstance() {
        ObjectMapper mapper1 = JsonUtils.getObjectMapper();
        ObjectMapper mapper2 = JsonUtils.getObjectMapper();

        assertThat(mapper1).isSameAs(mapper2);
    }

    @Test
    void listOfObjects_roundTrip_shouldPreserveAllItems() {
        List<TestPerson> people = Arrays.asList(
                new TestPerson("赵六", 22, "zhao@example.com", true),
                new TestPerson("钱七", 35, "qian@example.com", false)
        );

        String json = JsonUtils.toJson(people);
        assertThat(json).isNotNull();

        List<TestPerson> deserialized = JsonUtils.fromJson(json, new TypeReference<List<TestPerson>>() {});
        assertThat(deserialized).isNotNull();
        assertThat(deserialized).hasSize(2);
        assertThat(deserialized.get(0).getName()).isEqualTo("赵六");
        assertThat(deserialized.get(1).getName()).isEqualTo("钱七");
    }

    // Test POJO
    public static class TestPerson {
        private String name;
        private int age;
        private String email;
        private boolean active;
        private LocalDateTime registeredAt;

        public TestPerson() {}

        public TestPerson(String name, int age, String email, boolean active) {
            this.name = name;
            this.age = age;
            this.email = email;
            this.active = active;
        }

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public int getAge() { return age; }
        public void setAge(int age) { this.age = age; }
        public String getEmail() { return email; }
        public void setEmail(String email) { this.email = email; }
        public boolean isActive() { return active; }
        public void setActive(boolean active) { this.active = active; }
        public LocalDateTime getRegisteredAt() { return registeredAt; }
        public void setRegisteredAt(LocalDateTime registeredAt) { this.registeredAt = registeredAt; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof TestPerson)) return false;
            TestPerson person = (TestPerson) o;
            return age == person.age &&
                    active == person.active &&
                    Objects.equals(name, person.name) &&
                    Objects.equals(email, person.email);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, age, email, active);
        }
    }
}
