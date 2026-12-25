# Open a Finish that recorded no speech

[Card visibility](../audio-custody-and-playback.md) accepts an empty transcript on a continuously
authorized card. Previously the "No speech detected" row a silent Finish leaves on Home answered
404 on detail and shared reads, although nothing in it was removed. Gaps, deletion cuts and
unavailable sources still hide such a card: it has no line left to show.
No flag or data rewrite is needed.
See `tests/unit/test_card_interval_projection.py` for route regressions.
