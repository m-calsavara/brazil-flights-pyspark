# Test data (fictional)

These CSV files are **synthetic**, created only for the automated tests.
Airlines (AAA, BBB, CCC) and flights are made up. They mimic the format of the
real ANAC VRA files, including their quirks (headers stay in Portuguese, like the source):

- `VRA_2026_09.csv`: new format, with BOM, an "Atualizado em" line, new column names,
  ISO timestamps with fractional seconds, one cancellation and one duplicated row.
- `VRA_2025_1.csv`: old format, old column names, `dd/MM/yyyy` dates, month without a
  leading zero in the file name and one row without an airline (invalid).
- `VRA_2025_03.csv`: the format of the real 2025 files: header on line 1, no BOM, 21 columns
  (including the airline NAME and ANAC's own delay categories). One regular flight 20 min late
  (on time for ANAC, delayed for our 15-min rule), one extra flight (DI 4) with no scheduled time,
  and one row with the airline name but no ICAO code (invalid: the name must never be used as the
  airline code).
