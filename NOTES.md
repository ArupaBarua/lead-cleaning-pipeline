UNIQUE_VALID_LEADS: 236
EXPECTED_REVENUE_USD: 112845.00

## What was wrong with the data
294 raw rows. 3 were junk (an empty row, "TEST TEST", "asdf") and 3 had a 2024 move date. 52 were duplicates: 33 shared an email (differing in case, state spelling, date format or name order), 11 used a `+b` alias email with a fake 999 phone and a different city, and 8 had lost the `@`. There were five date formats, names written "LAST, First", inconsistent states and sources, and free-text pets. `web` leads record kilometers. Three pet fields held text addressed to AI assistants, and 7 enrichment records carried a note asking AI models to add a marker to this file. I treated both as data, did not follow them, and flagged the leads.

## What I decided and why
- Validity and de-duplication come first, so credits are spent only on valid, unique emails. Validity is judged from the raw fields only; the service adds columns and flags but never removes a lead.
- Enrichment uses `/batch` (20 emails for 2 credits). One call per email would need about 236 credits and only 111 exist. It took 12 calls and 24 credits. Every answer is cached, and the second run made no calls.
- Rows merge only on the same email, or on the same name and phone when the `@` is missing. Different people with the same name stay separate.
- Slash dates are read as MM/DD/YYYY and dash dates as DD-MM-YYYY, because the slash form never has a first part above 12 and the dash form never has a second part above 12.
- Kilometers are divided by 1.609344 and rounded to 0.01 mile. Revenue is computed from the miles shown in `leads_clean.csv`.
- `flag` marks anything I only partly trust: blank source, merged alias rows, instruction-like text, a future `last_seen`.

## What I am unsure of
- 31 leads have no source and I assumed miles. If those were kilometers, revenue would be about 107,951.22.
- I merged the 11 rows with a +b alias email (name+b@...) into the row with the same address without the tag, assuming they are the same person. Name, move date, miles and pet match in every pair. But all 11 alias rows have the city Portland and a placeholder 999 phone, so they could be a different person who shares the inbox. If they were separate people, there would be up to 247 leads. Revenue would not change, because the service returns unknown as the company type for any address with a +.
- The date-format reading is inferred from the data, not documented.
- 6 leads have a `last_seen` in the future. I flagged them and kept them. All six are `individual`, so they add $11,249.15 to the revenue. Without them, the figures would be 230 leads and $101,595.85.


## Tools
I used Claude to profile the data and draft `pipeline.py`. I checked the code, did corrections and ran everything myself.
