package com.db.course.crowd.service.impl;

import com.db.course.common.entity.Advertiser;
import com.db.course.crowd.mapper.AdvertiserMapper;
import com.db.course.crowd.service.AdvertiserService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class AdvertiserServiceImpl implements AdvertiserService {

    private final AdvertiserMapper advertiserMapper;

    @Override
    public List<Advertiser> listAll() {
        return advertiserMapper.selectAll();
    }
}
