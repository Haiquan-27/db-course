package com.db.course.crowd.mapper.handler;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.ibatis.type.BaseTypeHandler;
import org.apache.ibatis.type.JdbcType;
import org.apache.ibatis.type.MappedJdbcTypes;
import org.apache.ibatis.type.MappedTypes;

import java.sql.CallableStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;

/**
 * MyBatis TypeHandler that maps a JSON-encoded array of strings
 * (e.g. a MySQL {@code JSON_EXTRACT(col, '$.crowd_ids')} result like
 * {@code ["crowd_a","crowd_b"]}) to a {@code List<String>}.
 * <p>
 * Used by {@code CrowdMetaMapper.xml} to populate the nested
 * {@code AdCreative.Targeting.crowdIds / cities / mealTimes} fields when reading
 * from the {@code mysql-json} profile.
 * <p>
 * Defensive parsing: empty/NULL columns or non-JSON values yield an empty list
 * rather than throwing, so a missing optional targeting field does not break
 * the read.
 */
@MappedTypes(List.class)
@MappedJdbcTypes({JdbcType.VARCHAR, JdbcType.CLOB, JdbcType.LONGVARCHAR})
public class StringListJsonTypeHandler extends BaseTypeHandler<List<String>> {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<List<String>> TYPE = new TypeReference<>() {};

    @Override
    public void setNonNullParameter(PreparedStatement ps, int i,
                                    List<String> parameter, JdbcType jdbcType) throws SQLException {
        try {
            ps.setString(i, MAPPER.writeValueAsString(parameter));
        } catch (Exception e) {
            throw new SQLException("Failed to serialize List<String> to JSON", e);
        }
    }

    @Override
    public List<String> getNullableResult(ResultSet rs, String columnName) throws SQLException {
        return parse(rs.getString(columnName));
    }

    @Override
    public List<String> getNullableResult(ResultSet rs, int columnIndex) throws SQLException {
        return parse(rs.getString(columnIndex));
    }

    @Override
    public List<String> getNullableResult(CallableStatement cs, int columnIndex) throws SQLException {
        return parse(cs.getString(columnIndex));
    }

    private List<String> parse(String json) {
        if (json == null || json.isEmpty() || "null".equals(json) || "[]".equals(json)) {
            return Collections.emptyList();
        }
        try {
            List<String> result = MAPPER.readValue(json, TYPE);
            return result != null ? result : Collections.emptyList();
        } catch (Exception e) {
            // MySQL JSON_EXTRACT on a column whose JSON path is absent yields a SQL NULL,
            // but be defensive against malformed JSON to keep the read resilient.
            return Collections.emptyList();
        }
    }
}
