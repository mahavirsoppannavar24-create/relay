-- Replay detection for prompt answers: the inbox router asks whether an inbound message has
-- already resolved one of the party's prompts (a re-delivery after a crash). Resolved
-- prompts accumulate without bound, so the lookup gets an index of its own.

CREATE INDEX pending_prompts_resolved_by_inbound
    ON pending_prompts (party_id, (resolution->>'by_inbound_id'));
