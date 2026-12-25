-- Large workflow outputs are offloaded to object storage; output_ref holds the
-- object reference while output_json stays null.
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS output_ref JSONB;
