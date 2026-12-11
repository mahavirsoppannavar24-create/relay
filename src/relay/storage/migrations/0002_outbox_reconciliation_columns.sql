-- Outbox reconciliation state as columns instead of conventions.
--
-- unknown_since: when the row entered 'unknown'. The reconciliation window is measured from
-- it. It was previously inferred from updated_at, which any writer touching the row (for
-- example a status callback recording a second provider message) silently reset.
--
-- duplicate_risk: the row was resent after the provider could not confirm whether an
-- earlier attempt was accepted, so the recipient may have the message twice. Operators and
-- the console read it directly; it was previously a marker prefixed to last_error.

ALTER TABLE outbox
    ADD COLUMN unknown_since timestamptz,
    ADD COLUMN duplicate_risk boolean NOT NULL DEFAULT false;

UPDATE outbox SET unknown_since = updated_at WHERE status = 'unknown';
UPDATE outbox SET duplicate_risk = true WHERE last_error LIKE '[duplicate-risk]%';

ALTER TABLE outbox
    ADD CONSTRAINT outbox_unknown_has_since CHECK (status <> 'unknown' OR unknown_since IS NOT NULL);
