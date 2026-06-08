package com.db.course.dining.mapper;

import com.db.course.common.entity.IdMapping;
import org.apache.ibatis.annotations.*;

/**
 * MyBatis mapper for t_id_mapping table.
 */
@Mapper
public interface IdMappingMapper {

    @Select("SELECT * FROM t_id_mapping WHERE device_id = #{deviceId}")
    IdMapping selectByDeviceId(@Param("deviceId") String deviceId);

    @Select("SELECT * FROM t_id_mapping WHERE user_id = #{userId}")
    IdMapping selectByUserId(@Param("userId") String userId);

    @Insert("INSERT INTO t_id_mapping (device_id, user_id, first_seen, first_login_time, last_active_time) "
            + "VALUES (#{deviceId}, #{userId}, #{firstSeen}, #{firstLoginTime}, #{lastActiveTime})")
    int insert(IdMapping idMapping);

    @Update("UPDATE t_id_mapping SET user_id = #{userId}, first_login_time = #{firstLoginTime}, "
            + "last_active_time = #{lastActiveTime} WHERE device_id = #{deviceId}")
    int updateByDeviceId(IdMapping idMapping);
}
