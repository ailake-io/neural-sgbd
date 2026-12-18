# Datasets de teste (reais, públicos)

## EEG Motor Movement/Imagery — PhysioNet `eegmmidb` v1.0.0, sujeito S001

- Fonte: https://physionet.org/content/eegmmidb/1.0.0/ (arquivos via
  `https://physionet.org/files/eegmmidb/1.0.0/S001/S001Rxx.edf`)
- 64 canais EDF+, 160 Hz. R01 = baseline olhos abertos (1 min);
  R03/R05/R06 = motor imagery tarefas 1 (2 min cada).
- Citação: Schalk et al., *BCI2000: a general-purpose brain-computer interface
  (BCI) system*, IEEE TBME 2004; Goldberger et al., Circulation 2000.
- Rebaixe com `./download.sh`.

| Arquivo | Bytes | SHA-256 |
|---|---|---|
| S001R01.edf | 1.3 MB | `4743b736131a7e147c150e8b37711029b6cda5e356c4b3e8261a03cdcaaf8b0c` |
| S001R03.edf | 2.5 MB | `3427c8d01bff1380bc9ab9f27a35ece2af5dfadf3e291bbc05eb66e4dadbfe2e` |
| S001R05.edf | 2.5 MB | `8828f4b97931100af136cebf27838248b82f69cf359f7e6c3146a1970a8fb8d9` |
| S001R06.edf | 2.5 MB | `5369364f2c4e81ca141679d6dd2ba6ece61c7eb53d7fae31241b308876e1b6b3` |

Validação: `python3 scripts/validate_edf.py <db> sess-s001-r03 datasets/eegmmidb-S001/S001R03.edf`
compara o RMS da 1ª janela (nsdb) com parser EDF independente em Python.
