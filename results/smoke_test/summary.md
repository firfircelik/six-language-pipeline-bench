| cell | n | first run s | steady median s (IQR) | CPU s | peak RSS sum MB (sampled) | max steal | valid |
|---|---|---|---|---|---|---|---|
| go|etl|w1 | 2 | 18.97 | 19.01 (18.95-19.07) | 18.9 | 1188 | 0.000 | yes |
| go|etl|w8 | 2 | 9.84 | 9.88 (9.83-9.94) | 19.1 | 1705 | 0.000 | yes |
| python-A|etl|w1 | 2 | 15.64 | 15.80 (15.56-16.04) | 15.7 | 1447 | 0.000 | yes |
| python-A|etl|w8 | 2 | 8.57 | 8.57 (8.56-8.58) | 17.0 | 2982 | 0.000 | yes |
| python-B|etl|w1 | 2 | 22.10 | 18.96 (14.26-23.66) | 15.8 | 1445 | 0.000 | yes |
| python-B|etl|w8 | 2 | 8.27 | 8.48 (8.17-8.79) | 16.8 | 2985 | 0.000 | yes |

ratios (num/den; bootstrap 95% CI; A/A noise floor):
- go/python-A|etl|w1: 1.203 CI [1.189, 1.218] floor 0.2921027426662651 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- go/python-A|etl|w8: 1.153 CI [1.147, 1.158] floor 0.03754806606265526 -> difference

A/A gate: {"etl|w1": {"floor": 0.2921, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}, "etl|w8": {"floor": 0.0375, "gate": "PASS"}}
