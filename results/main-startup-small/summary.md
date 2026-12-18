| cell | n | first run s | steady median s (IQR) | CPU s | peak RSS sum MB (sampled) | max steal | valid |
|---|---|---|---|---|---|---|---|
| dotnet|etl|w1 | 10 | 1.34 | 1.37 (1.35-1.67) | 1.4 | 509 | 0.000 | INVALID |
| dotnet|etl|w8 | 10 | 1.41 | 1.32 (1.32-1.44) | 1.5 | 407 | 0.001 | INVALID |
| go|etl|w1 | 10 | 1.43 | 1.42 (1.41-1.47) | 1.4 | 427 | 0.001 | INVALID |
| go|etl|w8 | 10 | 1.48 | 1.39 (1.39-1.42) | 1.5 | 419 | 0.001 | INVALID |
| java|etl|w1 | 10 | 4.69 | 4.73 (4.59-5.40) | 4.7 | 422 | 0.003 | INVALID |
| java|etl|w8 | 10 | 2.35 | 1.98 (1.95-2.07) | 5.2 | 449 | 0.001 | INVALID |
| julia|etl|w1 | 10 | 28.96 | 28.21 (28.14-28.62) | 28.2 | 1042 | 0.000 | INVALID |
| julia|etl|w8 | 10 | 28.36 | 27.04 (26.82-27.48) | 30.8 | 997 | 0.000 | INVALID |
| python-A|etl|w1 | 10 | 1.58 | 1.47 (1.44-1.65) | 1.5 | 519 | 0.001 | INVALID |
| python-A|etl|w8 | 10 | 1.79 | 1.56 (1.55-1.69) | 2.4 | 859 | 0.000 | INVALID |
| python-B|etl|w1 | 10 | 1.68 | 1.54 (1.48-1.93) | 1.6 | 523 | 0.001 | INVALID |
| python-B|etl|w8 | 10 | 1.81 | 1.63 (1.60-1.63) | 2.4 | 858 | 0.001 | INVALID |
| python-native|etl|w1 | 10 | 2.17 | 2.13 (2.09-2.38) | 2.1 | 471 | 0.002 | INVALID |
| python-native|etl|w8 | 10 | 2.49 | 2.23 (2.15-2.29) | 2.7 | 702 | 0.001 | INVALID |
| rust|etl|w1 | 10 | 1.01 | 0.95 (0.89-1.06) | 0.9 | 315 | 0.000 | INVALID |
| rust|etl|w8 | 10 | 0.97 | 0.95 (0.93-1.11) | 0.9 | 327 | 0.000 | INVALID |

ratios (num/den; bootstrap 95% CI; A/A noise floor):

A/A gate: {"etl|w1": {"floor": 0.2152, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}, "etl|w8": {"floor": 0.0774, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}}
