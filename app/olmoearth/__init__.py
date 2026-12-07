"""OlmoEarth code shared by every monitor, whatever produces its detections.

Today one connector runs tasked (sub-monthly) monitors. A global (monthly and
coarser) monitor will read OlmoEarth's global change map instead, and the two may
later become separate connectors. Both turn detections into the same EarthRanger
events, so everything that shapes an event, or talks to OlmoEarth or Gundi, lives
here; ``app.actions`` keeps only what one kind of monitor needs.

Modules here must not import from ``app.actions``.
"""
