# Generate a Synthea subset (< 5GB) for streaming

This project avoids downloading the full SyntheticMass bulk archive. Instead, it generates a local Synthea CSV subset sized to stay under 5GB.

## 1) Build and run Synthea locally
```bash
git clone https://github.com/synthetichealth/synthea.git
cd synthea
./gradlew build
```

## 2) Generate N patients (start with 30,000)
```bash
./run_synthea -p 30000 Massachusetts
du -sh output/
```

If you are still well below 5GB, you can increase:
```bash
./run_synthea -p 50000 Massachusetts
du -sh output/
```

## 3) Copy only the CSV files you need
Create target folder:
```bash
mkdir -p ../synthea-flink-healthcare-streaming/data/synthea_csv
```

Copy the CSVs used by the producer + Flink jobs:
```bash
cp output/csv/*.csv ../synthea-flink-healthcare-streaming/data/synthea_csv/
```

> If you want to further reduce size, you may selectively copy only:
> - patients.csv
> - encounters.csv
> - conditions.csv
> - observations.csv
> - medications.csv
> - procedures.csv
> - allergies.csv
> - careplans.csv
> - immunizations.csv
> - claims.csv

## 4) Sanity check
```bash
ls -lh data/synthea_csv
du -sh data/synthea_csv
