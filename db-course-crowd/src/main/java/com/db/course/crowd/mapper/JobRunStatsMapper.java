package com.db.course.crowd.mapper;

import com.db.course.common.entity.JobRunStats;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * MyBatis mapper for {@code t_job_run_stats}. Reads are used by the "my data
 * volume" dashboard. Writes happen from Spark jobs via raw JDBC (not through
 * this mapper), but {@link #insert(JobRunStats)} is provided for symmetry /
 * potential API-side writes.
 */
@Mapper
public interface JobRunStatsMapper {

    void insert(JobRunStats stats);

    /**
     * Recent runs across all job names, newest first.
     */
    List<JobRunStats> selectAllRecent(@Param("limit") int limit);

    /**
     * Recent runs filtered by partition date {@code dt}, newest first.
     */
    List<JobRunStats> selectRecentByDt(@Param("dt") String dt, @Param("limit") int limit);
}
