-- Preserve action order within a single firing without serializing unrelated rules.
ALTER TABLE delivery_jobs ADD COLUMN follows TEXT;
