# ADR-0005 — CRC32 por registro WAL e por bloco de segmento

**Decisão.** CRC-32 IEEE (`crc32fast`) em cada registro WAL e no payload descomprimido
de cada bloco. Recovery descarta só a cauda inválida.
**Motivo.** Falha de energia no meio de um append é o modo de falha dominante do hot
path; checksum por arquivo detectaria tarde demais para recuperar a sessão.
CRC32 (não criptográfico) é suficiente: o adversário é bit-flip de disco, não invasor.
