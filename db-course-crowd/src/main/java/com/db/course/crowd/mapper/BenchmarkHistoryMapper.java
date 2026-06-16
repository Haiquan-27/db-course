package com.db.course.crowd.mapper;

import com.db.course.common.entity.BenchmarkHistory;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

@Mapper
public interface BenchmarkHistoryMapper {

    void insertBatch(@Param("list") List<BenchmarkHistory> list);

    void insert(BenchmarkHistory history);

    List<BenchmarkHistory> selectRecent(@Param("limit") int limit);
}
