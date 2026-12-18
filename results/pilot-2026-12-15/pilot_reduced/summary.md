| cell | n | first run s | steady median s (IQR) | CPU s | peak RSS sum MB (sampled) | max steal | valid |
|---|---|---|---|---|---|---|---|
| go|ds|w1 | 5 | 0.50 | 0.41 (0.41-0.43) | 0.4 | 190 | 0.000 | yes |
| go|ds|w8 | 5 | 0.43 | 0.43 (0.39-0.49) | 0.5 | 174 | 0.003 | yes |
| go|etl|w1 | 5 | 101.18 | 105.01 (102.63-107.26) | 103.7 | 1228 | 0.000 | yes |
| go|etl|w8 | 5 | 22.27 | 28.82 (22.88-126.97) | 117.5 | 6284 | 0.000 | yes |
| go|table|w1 | 5 | 0.33 | 0.26 (0.24-1.41) | 0.3 | 101 | 0.006 | yes |
| go|table|w8 | 5 | 0.48 | 0.21 (0.20-0.22) | 0.3 | 100 | 0.000 | yes |
| python-A|ds|w1 | 5 | 1.33 | 1.29 (1.28-1.31) | 1.3 | 261 | 0.001 | yes |
| python-A|ds|w8 | 5 | 2.20 | 1.89 (1.57-2.05) | 5.8 | 270 | 0.001 | yes |
| python-A|etl|w1 | 5 | 108.84 | 99.97 (97.33-104.11) | 100.7 | 1533 | 0.000 | yes |
| python-A|etl|w8 | 5 | 33.33 | 34.16 (23.25-94.68) | 184.0 | 8728 | 0.001 | yes |
| python-A|table|w1 | 5 | 0.93 | 0.97 (0.93-1.04) | 1.0 | 210 | 0.001 | yes |
| python-A|table|w8 | 5 | 1.13 | 0.94 (0.93-0.97) | 1.7 | 251 | 0.000 | yes |
| python-B|ds|w1 | 5 | 1.95 | 1.35 (1.34-1.49) | 1.4 | 261 | 0.002 | yes |
| python-B|ds|w8 | 5 | 2.31 | 1.73 (1.49-1.98) | 6.1 | 270 | 0.001 | yes |
| python-B|etl|w1 | 5 | 103.09 | 112.03 (103.79-116.02) | 105.0 | 1542 | 0.000 | yes |
| python-B|etl|w8 | 5 | 20.55 | 37.54 (21.33-149.60) | 117.4 | 9033 | 0.000 | yes |
| python-B|table|w1 | 5 | 1.37 | 0.96 (0.93-2.41) | 1.0 | 210 | 0.001 | yes |
| python-B|table|w8 | 5 | 0.88 | 0.92 (0.90-1.02) | 1.7 | 263 | 0.000 | yes |
| python-native|ds|w1 | 5 | 7.89 | 7.83 (7.70-8.00) | 7.8 | 375 | 0.000 | yes |
| python-native|ds|w8 | 5 | 8.37 | 8.35 (7.56-9.62) | 9.2 | 414 | 0.001 | yes |
| python-native|etl|w1 | 5 | 168.75 | 181.97 (168.60-383.12) | 179.2 | 1506 | 0.000 | yes |
| python-native|etl|w8 | 5 | 51.98 | 50.58 (45.70-54.04) | 210.3 | 9232 | 0.000 | yes |
| python-native|table|w1 | 5 | 1.14 | 0.99 (0.96-1.36) | 1.0 | 210 | 0.001 | yes |
| python-native|table|w8 | 5 | 1.90 | 0.94 (0.89-0.97) | 1.8 | 258 | 0.000 | yes |
| rust|ds|w1 | 5 | 0.29 | 0.27 (0.25-0.28) | 0.3 | 178 | 0.000 | yes |
| rust|ds|w8 | 5 | 0.28 | 0.30 (0.25-0.34) | 0.3 | 184 | 0.000 | yes |
| rust|etl|w1 | 5 | 54.03 | 58.74 (54.10-62.94) | 53.8 | 671 | 0.000 | yes |
| rust|etl|w8 | 5 | 11.15 | 16.28 (11.47-36.91) | 59.8 | 3162 | 0.001 | yes |
| rust|table|w1 | 5 | 0.13 | 0.10 (0.10-0.19) | 0.1 | 48 | 0.000 | yes |
| rust|table|w8 | 5 | 0.15 | 0.10 (0.10-0.12) | 0.1 | 47 | 0.000 | yes |

ratios (num/den; bootstrap 95% CI; A/A noise floor):
- go/python-A|etl|w1: 1.034 CI [0.959, 1.089] floor 0.14819195667966267 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- rust/python-A|etl|w1: 0.546 CI [0.506, 0.638] floor 0.14819195667966267 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- python-native/python-A|etl|w1: 1.794 CI [1.564, 4.456] floor 0.14819195667966267 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- go/python-A|etl|w8: 0.729 CI [0.217, 4.746] floor 4.059141728994605 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- rust/python-A|etl|w8: 0.370 CI [0.110, 1.274] floor 4.059141728994605 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- python-native/python-A|etl|w8: 1.559 CI [0.464, 2.306] floor 4.059141728994605 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- go/python-A|ds|w1: 0.320 CI [0.310, 0.387] floor 0.338272255075162 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- rust/python-A|ds|w1: 0.214 CI [0.188, 0.224] floor 0.338272255075162 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- python-native/python-A|ds|w1: 6.106 CI [5.858, 6.210] floor 0.338272255075162 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- go/python-A|ds|w8: 0.222 CI [0.186, 0.291] floor 0.414995181814368 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- rust/python-A|ds|w8: 0.148 CI [0.123, 0.194] floor 0.414995181814368 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- python-native/python-A|ds|w8: 4.282 CI [3.623, 5.620] floor 0.414995181814368 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- go/python-A|table|w1: 0.285 CI [0.241, 1.874] floor 0.6694974242664241 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- rust/python-A|table|w1: 0.110 CI [0.097, 0.222] floor 0.6694974242664241 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- python-native/python-A|table|w1: 1.055 CI [0.953, 1.555] floor 0.6694974242664241 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- go/python-A|table|w8: 0.224 CI [0.189, 0.503] floor 0.24646210685048153 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- rust/python-A|table|w8: 0.112 CI [0.094, 0.156] floor 0.24646210685048153 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- python-native/python-A|table|w8: 1.010 CI [0.852, 1.993] floor 0.24646210685048153 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)

A/A gate: {"etl|w1": {"floor": 0.1482, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}, "etl|w8": {"floor": 4.0591, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}, "ds|w1": {"floor": 0.3383, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}, "ds|w8": {"floor": 0.415, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}, "table|w1": {"floor": 0.6695, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}, "table|w8": {"floor": 0.2465, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}}
