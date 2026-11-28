# TODO

## Refresh voter roll CSVs on the lake (needs a fast connection, ~12 GB)

On 2026-11-05 every `voter_rolls/*.parquet` on the lake was refreshed from the 2026-11-02 public rolls in `PATH_VR`, but the CSVs were not. Until this is done, each roll's CSV (except `nsn_se16_2026.csv`) is the older 2026-09-11 version, so the CSV and parquet differ slightly (a few thousand voters' sex/ethnicity).

- Run `api_catalogue_voter_rolls.py`. It rewrites every CSV from the local parquets, uploads them, writes the manifest, and regenerates the catalogue.

## Replace the projected Sarawak SE-13 roll with the election-time roll

`PATH_VR/swk_se13_2026.parquet` is not a real roll. `vr_project_roll.py` built it by projecting the June 2026 DPI onto SPR's SE-13 seat totals (2,058,781 voters), copying or dropping a few voters per DUN so each seat's demographic shares stay the same. It feeds the Sarawak DUN pyramids and heatmaps in `api_seats_current.py`, and the SE-13 rows in `seat_info/demographics*.parquet`. It has no polling-day allocation, so `lake_seat_info.py` leaves the SE-13 voter-type columns blank.

- Never copy it into `lake.electiondata.my/voter_rolls/` or the catalogue.
- Once SPR releases the election-time roll, compile it in paper-meco-voterroll to the same filename, then re-run `api_seats_current.py` and `lake_seat_info.py`.
