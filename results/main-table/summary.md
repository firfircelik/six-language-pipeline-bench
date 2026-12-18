| cell | n | first run s | steady median s (IQR) | CPU s | peak RSS sum MB (sampled) | max steal | valid |
|---|---|---|---|---|---|---|---|
| dotnet|table|w1 | 10 | 0.45 | 0.39 (0.37-0.41) | 0.4 | 107 | 0.000 | yes |
| dotnet|table|w8 | 10 | 0.42 | 0.39 (0.38-0.40) | 0.4 | 99 | 0.000 | yes |
| go|table|w1 | 10 | 0.42 | 0.22 (0.22-0.24) | 0.2 | 106 | 0.003 | yes |
| go|table|w8 | 10 | 0.19 | 0.18 (0.18-0.19) | 0.3 | 75 | 0.000 | yes |
| java|table|w1 | 10 | 4.69 | 4.43 (4.31-4.81) | 4.4 | 277 | 0.000 | yes |
| java|table|w8 | 10 | 1.82 | 1.86 (1.84-1.93) | 5.3 | 303 | 0.001 | yes |
| python-A|table|w1 | 10 | 1.14 | 0.86 (0.84-0.88) | 0.9 | 212 | 0.001 | yes |
| python-A|table|w8 | 10 | 0.90 | 0.89 (0.87-0.91) | 1.7 | 250 | 0.000 | yes |
| python-B|table|w1 | 10 | 0.87 | 0.85 (0.84-0.90) | 0.9 | 209 | 0.000 | yes |
| python-B|table|w8 | 10 | 0.87 | 0.85 (0.85-0.90) | 1.7 | 250 | 0.000 | yes |
| python-native|table|w1 | 10 | 0.84 | 0.84 (0.82-0.88) | 0.8 | 209 | 0.000 | yes |
| python-native|table|w8 | 10 | 0.87 | 0.88 (0.86-0.90) | 1.7 | 246 | 0.001 | yes |
| rust|table|w1 | 10 | 0.14 | 0.09 (0.09-0.10) | 0.1 | 46 | 0.000 | yes |
| rust|table|w8 | 10 | 0.10 | 0.10 (0.09-0.10) | 0.1 | 51 | 0.000 | yes |

ratios (num/den; bootstrap 95% CI; A/A noise floor):

A/A gate: {"table|w1": {"floor": 0.0468, "gate": "PASS"}, "table|w8": {"floor": 0.0605, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}}
