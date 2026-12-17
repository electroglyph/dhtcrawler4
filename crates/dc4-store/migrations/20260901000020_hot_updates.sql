-- Reserve space on newly filled pages for in-page sightings updates.
-- Do not rewrite the existing catalog or discard any sightings.
ALTER TABLE torrents SET (fillfactor = 90);
