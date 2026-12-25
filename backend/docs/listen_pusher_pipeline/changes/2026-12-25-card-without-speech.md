# Open a Finish that recorded no speech, and keep a reduced card's state

[Card visibility](../audio-custody-and-playback.md) accepts an empty transcript on a continuously
authorized card. Previously the "No speech detected" row a silent Finish leaves on Home answered
404 on detail and shared reads, although nothing in it was removed. Gaps, deletion cuts and
unavailable sources still hide such a card: it has no line left to show.

A reduced card now also carries `tile_state`, `home_step` and `v3_derived`. The recordings of about one
live card in twenty claim it from a moment after its start, so it is served reduced. Without its state
the app took a recording that was still going for a finished one and stopped refreshing it.

No flag or data rewrite is needed.
See `tests/unit/test_card_interval_projection.py` for route regressions.
