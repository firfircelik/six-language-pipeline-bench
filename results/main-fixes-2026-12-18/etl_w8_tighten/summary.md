| cell | n | first run s | steady median s (IQR) | CPU s | peak RSS sum MB (sampled) | max steal | valid |
|---|---|---|---|---|---|---|---|
| dotnet|etl|w8 | 6 | 14.33 | 13.85 (13.33-14.26) | 72.5 | 8412 | 0.000 | yes |
| go|etl|w8 | 6 | 19.19 | 19.45 (19.00-19.59) | 100.4 | 6289 | 0.000 | yes |
| java|etl|w8 | 6 | 15.13 | 15.29 (15.02-15.93) | 84.3 | 3923 | 0.000 | yes |
| julia|etl|w8 | 6 | 71.57 | 72.00 (70.70-74.59) | 262.3 | 7751 | 0.000 | yes |
| python-A|etl|w8 | 6 | 16.85 | 17.93 (17.23-18.32) | 99.9 | 9309 | 0.000 | yes |
| python-B|etl|w8 | 6 | 17.30 | 18.58 (17.75-18.76) | 100.8 | 9544 | 0.000 | yes |
| python-native|etl|w8 | 6 | 35.36 | 35.06 (34.72-35.34) | 156.8 | 9276 | 0.000 | yes |
| rust|etl|w8 | 6 | 10.64 | 11.27 (10.85-11.48) | 58.3 | 3406 | 0.000 | yes |

ratios (num/den; bootstrap 95% CI; A/A noise floor):
- go/python-A|etl|w8: 1.085 CI [1.050, 1.155] floor 0.09265701005636418 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- rust/python-A|etl|w8: 0.623 CI [0.597, 0.670] floor 0.09265701005636418 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- python-native/python-A|etl|w8: 1.976 CI [1.920, 2.096] floor 0.09265701005636418 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- java/python-A|etl|w8: 0.855 CI [0.830, 0.922] floor 0.09265701005636418 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- dotnet/python-A|etl|w8: 0.783 CI [0.745, 0.838] floor 0.09265701005636418 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- julia/python-A|etl|w8: 4.034 CI [3.919, 4.328] floor 0.09265701005636418 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)

A/A gate: {"etl|w8": {"floor": 0.0927, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}}
