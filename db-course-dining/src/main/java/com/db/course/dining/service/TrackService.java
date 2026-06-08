package com.db.course.dining.service;

import com.db.course.common.dto.TrackEventRequest;

import java.util.List;

/**
 * Service interface for tracking event operations.
 */
public interface TrackService {

    /**
     * Receive and process a single track event.
     *
     * @param request the track event request
     * @return generated event ID
     */
    String receiveEvent(TrackEventRequest request);

    /**
     * Receive and process a batch of track events.
     *
     * @param requests list of track event requests
     * @return list of generated event IDs
     */
    List<String> receiveBatch(List<TrackEventRequest> requests);

    /**
     * Get or create a device ID.
     *
     * @return the device ID
     */
    String getOrCreateDeviceId();
}
