# 8A-SCALE-1G: souhrn výstupu pg_waldump podle (rmgr, relace, operace): bajty (rec+FPI), počet záznamů.
# Vstup 1: "relfilenode relname" (pg_class), vstup 2 (-): pg_waldump bez --stats. Výstup: "bajty počet rmgr relace operace".
NR == FNR { name[$1] = $2; next }
{
  t = $0; sub(/.*len \(rec\/tot\): *[0-9]+\/ */, "", t); t += 0
  rel = "-"
  if (match($0, /rel [0-9]+\/[0-9]+\/[0-9]+/)) {
    split(substr($0, RSTART + 4, RLENGTH - 4), p, "/")
    rel = (p[3] in name) ? name[p[3]] : p[3]
  }
  d = $0; sub(/.*desc: /, "", d); split(d, w, " ")
  k = $2 " " rel " " w[1]; bytes[k] += t; n[k]++; total += t; records++
}
END {
  printf "%d %d CELKEM záznamů_bajtů -\n", total, records
  for (k in bytes) printf "%d %d %s\n", bytes[k], n[k], k
}
