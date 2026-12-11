-- 1. Append-only records.
--
-- Row triggers do not fire on TRUNCATE, and the human-decision record had no protection at
-- all. Every decision (approval, emergency acknowledgement, cancellation ...) is written
-- once by the workflow's record_decision activity (INSERT ... ON CONFLICT DO NOTHING) and
-- never changed. The triggers stop the application role, and mistakes made through it,
-- from rewriting history; they cannot stop a table owner who disables them, which is why
-- the application connects with a role that owns nothing (``relay migrate
-- --runtime-role``).

CREATE TRIGGER decisions_append_only
    BEFORE UPDATE OR DELETE ON decisions
    FOR EACH ROW EXECUTE FUNCTION relay_reject_mutation();

CREATE TRIGGER conversation_events_no_truncate
    BEFORE TRUNCATE ON conversation_events
    FOR EACH STATEMENT EXECUTE FUNCTION relay_reject_mutation();

CREATE TRIGGER audit_log_no_truncate
    BEFORE TRUNCATE ON audit_log
    FOR EACH STATEMENT EXECUTE FUNCTION relay_reject_mutation();

CREATE TRIGGER decisions_no_truncate
    BEFORE TRUNCATE ON decisions
    FOR EACH STATEMENT EXECUTE FUNCTION relay_reject_mutation();

-- 2. Staff handoffs across conversations.
--
-- The owed-safety-report retry and the operator handoff queue both scan handoff events of
-- every conversation by time; without this index that scan grows with the whole event log.
-- The per-conversation lookups keep using conversation_events_kind.

CREATE INDEX conversation_events_handoffs
    ON conversation_events (occurred_at)
    WHERE kind = 'handoff.requested';

-- 3. Inbound e-mail sender authentication.
--
-- The From header of an e-mail is chosen by the sender. The webhook records whether the
-- receiving provider authenticated it (aligned SPF or DKIM) and the verdict it based that
-- on; the inbox router does not resolve an unverified sender to a resident or vendor. The
-- default keeps existing rows and SMS (whose From number comes from the carrier) as they
-- were.

ALTER TABLE inbound_messages
    ADD COLUMN sender_verified boolean NOT NULL DEFAULT true,
    ADD COLUMN sender_auth text;
