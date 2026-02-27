CREATE INDEX IF NOT EXISTS idx_segments_sig
ON segments(root_id, sig_scheme, sig_value_hex, sig_size_bytes);
