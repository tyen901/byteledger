CREATE INDEX IF NOT EXISTS idx_files_root_checksum
  ON files(root_id, checksum);
