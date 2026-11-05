# ha-historian

Long-term history for Home Assistant without touching Home Assistant.

A small collector **pulls** state history and long-term statistics from Home Assistant's API into PostgreSQL. Home
Assistant keeps its own recorder and purge settings; nothing is installed in it, and it never depends on the
database being up. When the collector has been offline, its next run fills the gap from Home Assistant's own history,
as long as the outage is shorter than the recorder's purge window.

Status: early development.
