package com.db.course.dining.mapper;

import com.db.course.common.entity.User;
import org.apache.ibatis.annotations.*;

import java.util.Optional;

/**
 * MyBatis mapper for t_user table.
 */
@Mapper
public interface UserMapper {

    @Select("SELECT * FROM t_user WHERE user_id = #{userId}")
    Optional<User> selectById(@Param("userId") String userId);

    @Select("SELECT * FROM t_user WHERE phone = #{phone}")
    Optional<User> selectByPhone(@Param("phone") String phone);

    @Insert("INSERT INTO t_user (user_id, phone, nickname, avatar_url, city, district, register_time) "
            + "VALUES (#{userId}, #{phone}, #{nickname}, #{avatarUrl}, #{city}, #{district}, #{registerTime})")
    int insert(User user);

    @Update("<script>"
            + "UPDATE t_user SET "
            + "<if test='nickname != null'> nickname = #{nickname},</if>"
            + "<if test='avatarUrl != null'> avatar_url = #{avatarUrl},</if>"
            + "<if test='city != null'> city = #{city},</if>"
            + "<if test='district != null'> district = #{district}</if>"
            + "WHERE user_id = #{userId}"
            + "</script>")
    int updateSelective(User user);

    @Select("SELECT COUNT(*) FROM t_user WHERE phone = #{phone}")
    int countByPhone(@Param("phone") String phone);

    @Update("UPDATE t_user SET password_hash = #{passwordHash} WHERE user_id = #{userId}")
    int updatePassword(@Param("userId") String userId, @Param("passwordHash") String passwordHash);

    @Select("SELECT password_hash FROM t_user WHERE user_id = #{userId}")
    String selectPasswordByUserId(@Param("userId") String userId);

    @Update("UPDATE t_user SET preferences_json = #{preferencesJson} WHERE user_id = #{userId}")
    int updatePreferencesJson(@Param("userId") String userId, @Param("preferencesJson") String preferencesJson);
}
