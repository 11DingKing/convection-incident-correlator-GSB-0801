-- Default rule version. 30 minute window, 50 km threshold.
INSERT INTO rules (version, time_window_seconds, distance_threshold_m, description, active, created_at)
VALUES ('1.0.0', 1800, 50000.0,
        'A report may auto-correlate with an incident if it is within 1800s AND 50000m of any report already in that incident. Boundaries are inclusive.',
        1, '2026-08-01T00:00:00Z');

-- Mudanjiang area reports (longitude, latitude = WGS84 eastings/northings).
-- Tree fall at 23:50 local (15:50 UTC), fire department source.
INSERT INTO reports (id, code, source, incident_time, longitude, latitude, report_type, description, created_at)
VALUES ('00000000-0000-0000-0000-000000000001', 'RPT-MDJ-0001',
        'mudanjiang-fire-119',
        '2026-08-01T15:50:00Z',
        129.6300, 44.5800,
        'tree_fall',
        'Trees down across road near Mudanjiang, wind damage suspected.',
        '2026-08-01T15:51:00Z');

-- Power line fault at 00:20 local next day (16:20 UTC) = exactly 30 minutes later.
INSERT INTO reports (id, code, source, incident_time, longitude, latitude, report_type, description, created_at)
VALUES ('00000000-0000-0000-0000-000000000002', 'RPT-MDJ-0002',
        'heilongjiang-power-grid',
        '2026-08-01T16:20:00Z',
        129.6400, 44.5900,
        'line_fault',
        'Distribution line fault, breaker tripped, suspected wind/lightning.',
        '2026-08-01T16:22:00Z');

-- Hail report at 00:21 local next day (16:21 UTC) = 1 minute after line fault,
-- 31 minutes after the tree fall (outside window vs tree fall, inside vs line fault).
INSERT INTO reports (id, code, source, incident_time, longitude, latitude, report_type, description, created_at)
VALUES ('00000000-0000-0000-0000-000000000003', 'RPT-MDJ-0003',
        'mudanjiang-public-hotline-12345',
        '2026-08-01T16:21:00Z',
        129.6350, 44.5850,
        'hail',
        'Hailstones reported, crop and vehicle damage in Mudanjiang suburb.',
        '2026-08-01T16:25:00Z');

-- Yanbian roof damage at 00:05 local next day (16:05 UTC). 15 minutes after the
-- tree fall but ~188 km away: time is inside the window, distance is outside.
INSERT INTO reports (id, code, source, incident_time, longitude, latitude, report_type, description, created_at)
VALUES ('00000000-0000-0000-0000-000000000004', 'RPT-YB-0001',
        'yanbian-fire-119',
        '2026-08-01T16:05:00Z',
        129.5100, 42.8900,
        'roof_damage',
        'Roof damaged by wind in Yanbian, separate convection cell.',
        '2026-08-01T16:07:00Z');

-- Yanbian second report at exactly 1800 seconds and exactly 5000 metres from
-- RPT-YB-0001. The latitude offset is 5000*180/(EARTH_RADIUS_M*pi) degrees
-- which yields a great-circle distance of exactly 5000 m along the same
-- longitude (haversine with delta_lon = 0 reduces to d = R*delta_lat_rad).
INSERT INTO reports (id, code, source, incident_time, longitude, latitude, report_type, description, created_at)
VALUES ('00000000-0000-0000-0000-000000000005', 'RPT-YB-0002',
        'yanbian-power-grid',
        '2026-08-01T16:35:00Z',
        129.5100, 42.934966016,
        'line_fault',
        'Power line fault in Yanbian exactly 30 min and 5 km from roof damage report.',
        '2026-08-01T16:37:00Z');
