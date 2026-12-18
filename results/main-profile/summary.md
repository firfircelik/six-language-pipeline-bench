| cell | n | first run s | steady median s (IQR) | CPU s | peak RSS sum MB (sampled) | max steal | valid |
|---|---|---|---|---|---|---|---|
| dotnet|ds|w8 | 10 | 0.90 | 0.74 (0.71-0.75) | 0.8 | 228 | 0.000 | yes |
| dotnet|etl|w8 | 10 | 14.61 | 13.24 (12.95-14.96) | 73.4 | 8734 | 0.000 | yes |
| dotnet-default|ds|w8 | 10 | 0.69 | 0.64 (0.64-0.66) | 0.6 | 226 | 0.002 | yes |
| dotnet-default|etl|w8 | 10 | 23.94 | 24.80 (23.62-25.20) | 75.5 | 8202 | 0.000 | yes |
| go|ds|w8 | 10 | 0.36 | 0.34 (0.34-0.35) | 0.4 | 172 | 0.000 | yes |
| go|etl|w8 | 10 | 20.00 | 19.60 (19.26-20.12) | 101.8 | 6497 | 0.000 | yes |
| go-default|ds|w8 | 10 | 0.44 | 0.34 (0.34-0.36) | 0.4 | 172 | 0.000 | yes |
| go-default|etl|w8 | 10 | 20.45 | 19.88 (19.42-20.13) | 101.5 | 6775 | 0.000 | yes |
| java|ds|w8 | 10 | 2.44 | 1.82 (1.70-2.21) | 4.6 | 528 | 0.001 | yes |
| java|etl|w8 | 10 | 16.43 | 15.45 (15.34-16.67) | 85.3 | 3936 | 0.000 | yes |
| java-default|ds|w8 | 10 | 1.84 | 1.79 (1.74-2.12) | 4.5 | 560 | 0.001 | yes |
| java-default|etl|w8 | 10 | 16.03 | 16.27 (16.00-16.34) | 88.8 | 2414 | 0.000 | yes |
| julia|ds|w8 | 10 | 20.31 | 19.36 (19.13-19.50) | 24.0 | 721 | 0.000 | yes |
| julia|etl|w8 | 10 | 69.40 | 75.20 (73.08-77.35) | 267.5 | 7345 | 0.000 | yes |
| julia-default|ds|w8 | 10 | 19.32 | 19.07 (18.95-19.22) | 23.8 | 726 | 0.000 | yes |
| julia-default|etl|w8 | 10 | 71.44 | 72.86 (71.31-75.78) | 265.4 | 7937 | 0.000 | yes |
| python-A|ds|w8 | 10 | 1.46 | 1.35 (1.31-1.38) | 4.4 | 269 | 0.000 | yes |
| python-A|etl|w8 | 10 | 17.89 | 18.84 (18.14-19.35) | 103.4 | 9173 | 0.000 | yes |
| python-B|ds|w8 | 10 | 1.51 | 1.45 (1.39-1.55) | 4.7 | 269 | 0.000 | yes |
| python-B|etl|w8 | 10 | 17.91 | 17.89 (17.84-19.24) | 102.7 | 9250 | 0.000 | yes |
| python-default|ds|w8 | 10 | 1.74 | 1.37 (1.34-1.47) | 4.5 | 269 | 0.000 | yes |
| python-default|etl|w8 | 10 | 17.81 | 18.16 (17.51-19.61) | 102.4 | 9268 | 0.000 | yes |
| python-native|ds|w8 | 10 | 8.42 | 7.38 (7.25-7.43) | 8.2 | 417 | 0.000 | yes |
| python-native|etl|w8 | 10 | 35.97 | 35.77 (35.34-36.38) | 159.8 | 9383 | 0.000 | yes |
| python-native-default|ds|w8 | 10 | 6.51 | 6.83 (6.78-6.99) | 7.6 | 415 | 0.000 | yes |
| python-native-default|etl|w8 | 10 | 35.91 | 36.61 (35.36-38.09) | 160.1 | 9444 | 0.000 | yes |
| rust|ds|w8 | 10 | 0.27 | 0.25 (0.23-0.26) | 0.2 | 184 | 0.000 | yes |
| rust|etl|w8 | 10 | 11.52 | 12.36 (11.52-12.85) | 62.7 | 3272 | 0.000 | yes |
| rust-default|ds|w8 | 10 | 0.23 | 0.22 (0.22-0.23) | 0.2 | 123 | 0.000 | yes |
| rust-default|etl|w8 | 10 | 11.67 | 11.79 (11.48-12.07) | 59.4 | 2153 | 0.000 | yes |

ratios (num/den; bootstrap 95% CI; A/A noise floor):
- go/python-A|etl|w8: 1.056 CI [1.015, 1.103] floor 0.07493519908972046 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- rust/python-A|etl|w8: 0.658 CI [0.610, 0.696] floor 0.07493519908972046 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- python-native/python-A|etl|w8: 1.933 CI [1.859, 1.996] floor 0.07493519908972046 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- java/python-A|etl|w8: 0.854 CI [0.804, 0.908] floor 0.07493519908972046 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- dotnet/python-A|etl|w8: 0.743 CI [0.686, 0.812] floor 0.07493519908972046 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- julia/python-A|etl|w8: 4.010 CI [3.822, 4.178] floor 0.07493519908972046 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- go/python-A|ds|w8: 0.251 CI [0.244, 0.264] floor 0.12404273505341101 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- rust/python-A|ds|w8: 0.184 CI [0.169, 0.197] floor 0.12404273505341101 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- python-native/python-A|ds|w8: 5.433 CI [5.248, 5.627] floor 0.12404273505341101 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- java/python-A|ds|w8: 1.366 CI [1.248, 1.705] floor 0.12404273505341101 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- dotnet/python-A|ds|w8: 0.546 CI [0.519, 0.569] floor 0.12404273505341101 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)
- julia/python-A|ds|w8: 14.244 CI [13.768, 14.774] floor 0.12404273505341101 -> NOT RANKED: A/A gate NOISY (no ranking; rerun with more reps or on a quieter box)

A/A gate: {"etl|w8": {"floor": 0.0749, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}, "ds|w8": {"floor": 0.124, "gate": "NOISY (no ranking; rerun with more reps or on a quieter box)"}}
