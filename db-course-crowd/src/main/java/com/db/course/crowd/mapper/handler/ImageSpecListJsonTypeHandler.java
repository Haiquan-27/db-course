package com.db.course.crowd.mapper.handler;

import com.db.course.crowd.model.AdCreative;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.ibatis.type.BaseTypeHandler;
import org.apache.ibatis.type.JdbcType;
import org.apache.ibatis.type.MappedJdbcTypes;

import java.sql.CallableStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;

/**
 * MyBatis TypeHandler that maps a JSON-encoded array of image specs
 * (e.g. a MySQL {@code JSON_EXTRACT(content, '$.images')} result like
 * {@code [{"url":"/img/a.png","width":750,"height":400}]}) to a
 * {@code List<AdCreative.Content.ImageSpec>}.
 * <p>
 * Used by {@code CrowdMetaMapper.xml} to populate the nested
 * {@code AdCreative.Content.images} field when reading from the
 * {@code mysql-json} profile.
 * <p>
 * Defensive parsing: empty/NULL columns or non-JSON values yield an empty list.
 */
@MappedJdbcTypes({JdbcType.VARCHAR, JdbcType.CLOB, JdbcType.LONGVARCHAR})
public class ImageSpecListJsonTypeHandler extends BaseTypeHandler<List<AdCreative.Content.ImageSpec>> {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<List<AdCreative.Content.ImageSpec>> TYPE = new TypeReference<>() {};

    @Override
    public void setNonNullParameter(PreparedStatement ps, int i,
                                    List<AdCreative.Content.ImageSpec> parameter,
                                    JdbcType jdbcType) throws SQLException {
        try {
            ps.setString(i, MAPPER.writeValueAsString(parameter));
        } catch (Exception e) {
            throw new SQLException("Failed to serialize image list to JSON", e);
        }
    }

    @Override
    public List<AdCreative.Content.ImageSpec> getNullableResult(ResultSet rs,
                                                                String columnName) throws SQLException {
        return parse(rs.getString(columnName));
    }

    @Override
    public List<AdCreative.Content.ImageSpec> getNullableResult(ResultSet rs,
                                                                int columnIndex) throws SQLException {
        return parse(rs.getString(columnIndex));
    }

    @Override
    public List<AdCreative.Content.ImageSpec> getNullableResult(CallableStatement cs,
                                                                int columnIndex) throws SQLException {
        return parse(cs.getString(columnIndex));
    }

    private List<AdCreative.Content.ImageSpec> parse(String json) {
        if (json == null || json.isEmpty() || "null".equals(json) || "[]".equals(json)) {
            return Collections.emptyList();
        }
        try {
            List<AdCreative.Content.ImageSpec> result = MAPPER.readValue(json, TYPE);
            return result != null ? result : Collections.emptyList();
        } catch (Exception e) {
            return Collections.emptyList();
        }
    }
}
