# Dataset access

Provider: OpenSanctions / ICIJ Offshore Leaks. Snapshot: `20261129130024-ivv`.

Download: https://data.opensanctions.org/artifacts/icij_offshoreleaks/20261129130024-ivv/entities.ftm.json

Save as `data/raw/entities.ftm.json` under the project directory. Expected size: 1855395405 bytes. SHA-256: `d7ac2252b350b3c43b9ad8275c7ec2057ff77eec40fb957fcb66efd38e461f59`.

Example (Linux/Colab shell):
```sh
mkdir -p data/raw
curl -L --fail --retry 3 'https://data.opensanctions.org/artifacts/icij_offshoreleaks/20261129130024-ivv/entities.ftm.json' -o data/raw/entities.ftm.json
sha256sum data/raw/entities.ftm.json
```

If the archived snapshot is unavailable, do not silently substitute a newer snapshot. Record any changed snapshot and rerun the experiments. The download URL was taken from the saved metadata and has not been checked live. Review provider terms before redistribution.
