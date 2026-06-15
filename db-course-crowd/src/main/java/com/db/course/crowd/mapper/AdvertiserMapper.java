package com.db.course.crowd.mapper;

import com.db.course.common.entity.Advertiser;
import org.apache.ibatis.annotations.Mapper;

import java.util.List;

@Mapper
public interface AdvertiserMapper {

    List<Advertiser> selectAll();
}
