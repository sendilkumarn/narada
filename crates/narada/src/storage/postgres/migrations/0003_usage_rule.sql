-- The applied routing rule of routed usage events (Milestone 12): the
-- zero-based index of the alias rule that selected the deployment. Earlier
-- rows and unrouted or rule-less attempts keep NULL. Additive, so nodes
-- without this column keep inserting during a rolling upgrade.
ALTER TABLE usage_events ADD COLUMN rule INTEGER CHECK (rule >= 0);
